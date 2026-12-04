import { computeSignature, parseSignatureHeader, signatureHeaders, signingSecrets, verify } from './sign.js';

// Known answers computed independently: printf '%s' "1733313600.<body>" | openssl dgst -sha256 -hmac <secret>
const BODY = '{"type":"alert.firing","action_id":"a_1"}';
const TS = 1733313600;
const NOW = TS * 1000 + 500;
const S1 = 'whsec_test_secret_one';
const S2 = 'whsec_test_secret_two';
const V1 = '3e1f236d5d0bcc8d21cf439f5641164bad6a4f71e7baff2fdbf2b0205e3a44e5';
const V2 = 'af38549641d1eb70f28e6f96b3bc85e8f1240a8a073797ae19e733143f57faf3';

describe('signing (known answers)', () => {
  it('HMAC-SHA256(secret, ts + "." + body), hex', () => {
    expect(computeSignature(S1, TS, BODY)).toBe(V1);
    expect(computeSignature(S2, TS, BODY)).toBe(V2);
    expect(computeSignature(S1, TS, Buffer.from(BODY))).toBe(V1); // bytes or string: the same bytes
    expect(computeSignature(S1, TS, '')).toBe('6705f2145619ec530fe2d1b4afa2da3dc4e74fbaeb47e786a307a385b0a0ac91');
  });

  it('headers: timestamp in seconds, one v1= per secret', () => {
    expect(signatureHeaders([S1], BODY, NOW)).toEqual({ 'x-eventpulse-timestamp': String(TS), 'x-eventpulse-signature': `t=${TS},v1=${V1}` });
    expect(signatureHeaders([S1, S2], BODY, NOW)['x-eventpulse-signature']).toBe(`t=${TS},v1=${V1},v1=${V2}`);
    expect(() => signatureHeaders([], BODY)).toThrow();
  });

  it('parses the header; unknown schemes are ignored', () => {
    expect(parseSignatureHeader(`t=${TS},v1=${V1},v0=abc,v1=${V2}`)).toEqual({ t: TS, v1: [V1, V2] });
    expect(parseSignatureHeader('v1=abc')).toBeNull();
    expect(parseSignatureHeader('t=12x,v1=abc')).toBeNull();
    expect(parseSignatureHeader('garbage')).toBeNull();
  });
});

describe('verify', () => {
  const header = `t=${TS},v1=${V1}`;
  it('accepts the right secret within the tolerance', () => {
    expect(verify(BODY, header, S1, 300, NOW)).toEqual({ ok: true, timestamp: TS, secretIndex: 0 });
    expect(verify(Buffer.from(BODY), header, [S2, S1], 300, NOW)).toEqual({ ok: true, timestamp: TS, secretIndex: 1 });
  });
  it.each([
    ['tampered body', BODY.replace('a_1', 'a_2'), header, S1, NOW, 'mismatch'],
    ['wrong secret', BODY, header, S2, NOW, 'mismatch'],
    ['old timestamp (replay)', BODY, header, S1, (TS + 301) * 1000, 'timestamp_out_of_tolerance'],
    ['future timestamp', BODY, header, S1, (TS - 301) * 1000, 'timestamp_out_of_tolerance'],
    ['missing header', BODY, undefined, S1, NOW, 'missing'],
    ['malformed header', BODY, 'nonsense', S1, NOW, 'malformed'],
    ['no v1', BODY, `t=${TS},v2=${V1}`, S1, NOW, 'no_signature'],
    ['signature not hex', BODY, `t=${TS},v1=zz`, S1, NOW, 'mismatch'],
    ['signature with a changed timestamp', BODY, `t=${TS + 1},v1=${V1}`, S1, NOW, 'mismatch'],
  ])('rejects: %s', (_n, body, h, secrets, now, reason) => {
    expect(verify(body as string, h as string | undefined, secrets as string, 300, now as number)).toEqual({ ok: false, reason });
  });
});

describe('rotation', () => {
  const until = NOW + 86_400_000;
  it('during the overlap both secrets sign, and a receiver holding either one verifies', () => {
    const s = signingSecrets(S1, S2, until, NOW);
    expect(s).toEqual({ secrets: [S1, S2], promote: false });
    const h = signatureHeaders(s.secrets, BODY, NOW)['x-eventpulse-signature'];
    expect(verify(BODY, h, S1, 300, NOW).ok).toBe(true);
    expect(verify(BODY, h, S2, 300, NOW).ok).toBe(true);
    expect(verify(BODY, h, 'whsec_other', 300, NOW).ok).toBe(false);
  });
  it('after the overlap only the new secret signs (and the row is promoted)', () => {
    const s = signingSecrets(S1, S2, until, until);
    expect(s).toEqual({ secrets: [S2], promote: true });
    const h = signatureHeaders(s.secrets, BODY, until)['x-eventpulse-signature'];
    expect(verify(BODY, h, S1, 300, until).ok).toBe(false);
    expect(verify(BODY, h, S2, 300, until).ok).toBe(true);
  });
  it('no rotation: the current secret only', () => {
    expect(signingSecrets(S1, null, null, NOW)).toEqual({ secrets: [S1], promote: false });
  });
});
