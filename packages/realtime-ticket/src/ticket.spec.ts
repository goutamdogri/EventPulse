import { createHmac, randomBytes } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { AUD_SESSION } from './claims.js';
import { parseKeyRing } from './keyring.js';
import { MAX_TOKEN_LENGTH, keyHashPrefix, signTicket, verifyTicket } from './ticket.js';

const s = () => randomBytes(32).toString('base64');
const ring = parseKeyRing(`k2:${s()},k1:${s()}`);
const KH = 'a1b2c3d4e5f60718';
const NOW = 1_800_000_000;

const sign = (o: Partial<Parameters<typeof signTicket>[1]> = {}) => signTicket(ring, { tenant: 'acme', kh: KH, ttlS: 30, now: NOW, ...o });
const parts = (t: string) => t.split('.');
const reEncode = (t: string, mutate: (c: any) => void) => {
  const [p, b, sig] = parts(t);
  const c = JSON.parse(Buffer.from(b, 'base64url').toString());
  mutate(c);
  return `${p}.${Buffer.from(JSON.stringify(c)).toString('base64url')}.${sig}`;
};

describe('signTicket / verifyTicket', () => {
  it('round trip: claims back, signed with the current kid', () => {
    const { token, claims } = sign();
    expect(token.startsWith('rt1.')).toBe(true);
    expect(claims).toMatchObject({ v: 1, tid: 'acme', kh: KH, iat: NOW, exp: NOW + 30, aud: 'realtime', kid: 'k2' });
    expect(verifyTicket(ring, token, { now: NOW + 1 })).toEqual({ ok: true, claims });
  });

  it('every ticket has a fresh jti', () => {
    expect(sign().claims.jti).not.toBe(sign().claims.jti);
  });

  it('expiry is exclusive at exp', () => {
    const { token } = sign();
    expect(verifyTicket(ring, token, { now: NOW + 29 }).ok).toBe(true);
    expect(verifyTicket(ring, token, { now: NOW + 30 })).toEqual({ ok: false, reason: 'expired' });
  });

  it('iat in the future beyond the skew is not yet valid; within it is fine', () => {
    const { token } = sign({ now: NOW + 10 });
    expect(verifyTicket(ring, token, { now: NOW, skewS: 5 })).toEqual({ ok: false, reason: 'not_yet_valid' });
    expect(verifyTicket(ring, token, { now: NOW + 6, skewS: 5 }).ok).toBe(true);
  });

  it('a tampered payload (other tenant) fails the signature', () => {
    const forged = reEncode(sign().token, (c) => (c.tid = 'globex'));
    expect(verifyTicket(ring, forged, { now: NOW })).toEqual({ ok: false, reason: 'bad_signature' });
  });

  it('a tampered or truncated signature fails', () => {
    const [p, b, sig] = parts(sign().token);
    const flipped = (sig[0] === 'A' ? 'B' : 'A') + sig.slice(1);
    expect(verifyTicket(ring, `${p}.${b}.${flipped}`, { now: NOW })).toEqual({ ok: false, reason: 'bad_signature' });
    expect(verifyTicket(ring, `${p}.${b}.${sig.slice(0, 10)}`, { now: NOW })).toEqual({ ok: false, reason: 'bad_signature' });
  });

  it('a ticket signed by a key outside the ring: unknown kid, or bad signature under a known kid', () => {
    const other = parseKeyRing(`k9:${s()}`);
    expect(verifyTicket(ring, signTicket(other, { tenant: 'acme', kh: KH, ttlS: 30, now: NOW }).token, { now: NOW })).toEqual({ ok: false, reason: 'unknown_kid' });
    const sameKid = parseKeyRing(`k2:${s()}`);
    expect(verifyTicket(ring, signTicket(sameKid, { tenant: 'acme', kh: KH, ttlS: 30, now: NOW }).token, { now: NOW })).toEqual({ ok: false, reason: 'bad_signature' });
  });

  it('rotation: a ticket signed by the previous key still verifies after the new key is added in front', () => {
    const old = parseKeyRing(`k1:${Buffer.from(ring.keys.get('k1')!).toString('base64')}`);
    const t = signTicket(old, { tenant: 'acme', kh: KH, ttlS: 30, now: NOW }).token;
    expect(verifyTicket(ring, t, { now: NOW }).ok).toBe(true);
  });

  it('audience: a session token is not a ticket, and the reverse', () => {
    const session = sign({ aud: AUD_SESSION }).token;
    expect(verifyTicket(ring, session, { now: NOW })).toEqual({ ok: false, reason: 'wrong_audience' });
    expect(verifyTicket(ring, session, { now: NOW, aud: AUD_SESSION }).ok).toBe(true);
    expect(verifyTicket(ring, sign().token, { now: NOW, aud: AUD_SESSION })).toEqual({ ok: false, reason: 'wrong_audience' });
  });

  it.each([
    ['empty', ''],
    ['not a string', 42],
    ['oversize', 'rt1.' + 'a'.repeat(MAX_TOKEN_LENGTH)],
    ['two parts', 'rt1.abc'],
    ['wrong prefix', 'rt2.abc.def'],
    ['bad base64 chars', 'rt1.ab+c.def'],
    ['payload not JSON', `rt1.${Buffer.from('nope').toString('base64url')}.abc`],
    ['payload an array', `rt1.${Buffer.from('[]').toString('base64url')}.abc`],
  ])('malformed: %s', (_n, t) => {
    expect(verifyTicket(ring, t, { now: NOW })).toEqual({ ok: false, reason: 'malformed' });
  });

  it('claims with wrong shapes are malformed even when correctly signed', () => {
    const bad = (mutate: (c: any) => void) => {
      const c: any = { v: 1, tid: 'acme', jti: 'abcdefgh-1234', kh: KH, iat: NOW, exp: NOW + 30, aud: 'realtime', kid: 'k2' };
      mutate(c);
      const body = `rt1.${Buffer.from(JSON.stringify(c)).toString('base64url')}`;
      return `${body}.${createHmac('sha256', ring.keys.get('k2')!).update(body).digest('base64url')}`;
    };
    expect(verifyTicket(ring, bad(() => {}), { now: NOW }).ok).toBe(true); // control
    for (const m of [(c: any) => (c.v = 2), (c: any) => (c.tid = ''), (c: any) => (c.kh = 'XYZ'), (c: any) => (c.exp = c.iat), (c: any) => (c.iat = 1.5), (c: any) => delete c.jti]) {
      expect(verifyTicket(ring, bad(m), { now: NOW })).toEqual({ ok: false, reason: 'malformed' });
    }
  });

  it('compares signatures with timingSafeEqual, never ===', () => {
    // ESM named imports cannot be spied on; the source is the check (a regression would show here).
    const src = readFileSync(new URL('./ticket.ts', import.meta.url), 'utf8');
    expect(src).toMatch(/timingSafeEqual\(given, expected\)/);
    expect(src).not.toMatch(/given\s*===|===\s*expected/);
  });

  it('refuses to sign bad input', () => {
    expect(() => sign({ kh: 'short' })).toThrow(/kh/);
    expect(() => sign({ tenant: 'has space' })).toThrow(/tenant/);
    expect(() => sign({ ttlS: 0 })).toThrow(/ttlS/);
  });

  it('keyHashPrefix takes the first 16 hex chars', () => {
    expect(keyHashPrefix('0123456789abcdef' + 'f'.repeat(48))).toBe('0123456789abcdef');
  });
});
