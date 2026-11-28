import fc from 'fast-check';
import { keyString, parseKeyString } from './key.js';

describe('keyString', () => {
  it('tenant|type|window|start|partition', () => {
    expect(keyString({ tenantId: 'acme', type: 'page.view', window: '1m', windowStart: 1764324420000 }, 3)).toBe('acme|page.view|1m|1764324420000|3');
  });

  it('escapes | and \\ so different keys never collide', () => {
    const a = keyString({ tenantId: 'a|b', type: 'c', window: '1m', windowStart: 0 }, 0);
    const b = keyString({ tenantId: 'a', type: 'b|c', window: '1m', windowStart: 0 }, 0);
    expect(a).not.toBe(b);
    expect(parseKeyString(a)).toEqual({ tenantId: 'a|b', type: 'c', window: '1m', windowStart: 0, srcPartition: 0 });
  });

  it('property: parse(keyString(k)) = k for any tenant and type text', () => {
    fc.assert(
      fc.property(fc.string(), fc.string(), fc.constantFrom('1m', '1h', '5m_s1m'), fc.integer({ min: -1e13, max: 1e13 }), fc.nat(64), (tenantId, type, window, windowStart, p) => {
        expect(parseKeyString(keyString({ tenantId, type, window, windowStart }, p))).toEqual({ tenantId, type, window, windowStart, srcPartition: p });
      }),
    );
  });

  it('rejects malformed keys', () => {
    expect(() => parseKeyString('a|b|c')).toThrow();
    expect(() => parseKeyString('a|b|1m|x|0')).toThrow();
    expect(() => parseKeyString('a|b|1m|0|0\\')).toThrow();
  });
});
