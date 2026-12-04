import { randomBytes } from 'node:crypto';
import { BadMasterKeyError, SecretDecryptError, decryptSecret, encryptSecret, generateSecret, parseMasterKey } from './secrets.js';

const raw = randomBytes(32);
const mk = parseMasterKey(raw.toString('base64'));

describe('master key', () => {
  it('base64, base64url and hex forms give the same key', () => {
    expect(parseMasterKey(raw.toString('base64url')).key).toEqual(raw);
    expect(parseMasterKey(raw.toString('hex')).key).toEqual(raw);
    expect(mk).toEqual({ id: 1, key: raw });
  });

  it.each([undefined, '', 'short', randomBytes(16).toString('base64'), randomBytes(31).toString('hex')])('rejects %s without echoing it', (bad) => {
    expect(() => parseMasterKey(bad)).toThrow(BadMasterKeyError);
    try {
      parseMasterKey(bad);
    } catch (e) {
      if (bad) expect((e as Error).message).not.toContain(bad);
    }
  });
});

describe('secrets', () => {
  it('generated secrets are prefixed, 32 random bytes, unique', () => {
    const s = generateSecret();
    expect(s).toMatch(/^whsec_[A-Za-z0-9_-]{43}$/);
    expect(new Set(Array.from({ length: 200 }, generateSecret)).size).toBe(200);
  });

  it('round trip; a fresh IV every time', () => {
    const s = generateSecret();
    const a = encryptSecret(s, mk);
    const b = encryptSecret(s, mk);
    expect(a.equals(b)).toBe(false);
    expect(a[0]).toBe(1);
    expect(a[1]).toBe(1);
    expect(a.includes(Buffer.from(s))).toBe(false);
    expect(decryptSecret(a, mk)).toBe(s);
    expect(decryptSecret(b, [parseMasterKey(randomBytes(32).toString('hex'), 2), mk])).toBe(s);
  });

  it('wrong key, tampering, unknown key id and garbage fail loudly', () => {
    const blob = encryptSecret('whsec_x', mk);
    expect(() => decryptSecret(blob, parseMasterKey(randomBytes(32).toString('hex')))).toThrow(SecretDecryptError);
    const t = Buffer.from(blob);
    t[t.length - 1] ^= 1;
    expect(() => decryptSecret(t, mk)).toThrow(/tampered/);
    expect(() => decryptSecret(blob, { ...mk, id: 2 })).toThrow(/no master key with id 1/);
    expect(() => decryptSecret(Buffer.from('nope'), mk)).toThrow(/format/);
  });
});
