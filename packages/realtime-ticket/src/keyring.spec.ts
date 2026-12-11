import { randomBytes } from 'node:crypto';
import { KeyRingError, parseKeyRing } from './keyring.js';

const secret = (n = 32) => randomBytes(n).toString('base64');

describe('parseKeyRing', () => {
  it('first key signs, every key verifies', () => {
    const ring = parseKeyRing(`k2:${secret()},k1:${secret(48)}`);
    expect(ring.current).toBe('k2');
    expect([...ring.keys.keys()]).toEqual(['k2', 'k1']);
    expect(ring.keys.get('k1')!.length).toBe(48);
  });

  it('accepts base64url secrets', () => {
    const s = randomBytes(32).toString('base64url');
    expect(parseKeyRing(`k:${s}`).keys.get('k')!.length).toBe(32);
  });

  it.each([
    ['', /required/],
    [`:${secret()}`, /no valid kid/],
    [`bad kid:${secret()}`, /no valid kid/],
    [`k:${secret()},k:${secret()}`, /duplicate kid "k"/],
    ['k:not*base64', /not base64/],
    [`k:${secret(16)}`, /16 bytes, needs >= 32/],
  ])('rejects %j', (spec, msg) => {
    expect(() => parseKeyRing(spec)).toThrow(KeyRingError);
    expect(() => parseKeyRing(spec)).toThrow(msg);
  });

  it('never puts the secret in the error', () => {
    const s = randomBytes(8).toString('base64');
    try {
      parseKeyRing(`k:${s}`);
      expect.unreachable();
    } catch (e) {
      expect((e as Error).message).not.toContain(s);
    }
  });
});
