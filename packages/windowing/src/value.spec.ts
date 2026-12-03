import { extractValue, parseValuePath } from './value.js';

describe('extractValue', () => {
  it.each([
    [{ value: 12.5 }, 'value', { value: 12.5, hasValue: true }],
    [{ value: 0 }, 'value', { value: 0, hasValue: true }],
    [{ value: -3 }, 'value', { value: -3, hasValue: true }],
    [{ metrics: { latency_ms: 40 } }, 'metrics.latency_ms', { value: 40, hasValue: true }],
  ])('finite number %j at %s', (payload, path, expected) => {
    expect(extractValue(payload, path)).toEqual(expected);
  });

  it.each([
    ['string number', { value: '12' }],
    ['boolean', { value: true }],
    ['null', { value: null }],
    ['missing', { other: 1 }],
    ['NaN', { value: NaN }],
    ['Infinity', { value: Infinity }],
    ['-Infinity', { value: -Infinity }],
    ['object', { value: { n: 1 } }],
    ['array', { value: [1] }],
  ])('%s gives no value (counted, but not in sum/min/max)', (_name, payload) => {
    expect(extractValue(payload, 'value')).toEqual({ value: 0, hasValue: false });
  });

  it('a nested path through a non-object or an array gives no value', () => {
    expect(extractValue({ metrics: 5 }, 'metrics.latency_ms').hasValue).toBe(false);
    expect(extractValue({ metrics: [{ latency_ms: 1 }] }, 'metrics.latency_ms').hasValue).toBe(false);
    expect(extractValue(null, 'value').hasValue).toBe(false);
  });

  it('does not read inherited properties', () => {
    expect(extractValue({}, 'constructor').hasValue).toBe(false);
  });

  it('accepts a pre-parsed path', () => {
    expect(extractValue({ a: { b: 2 } }, parseValuePath('a.b'))).toEqual({ value: 2, hasValue: true });
  });

  it('rejects an empty path or an empty segment at config time', () => {
    expect(() => parseValuePath('')).toThrow();
    expect(() => parseValuePath('a..b')).toThrow();
    expect(() => parseValuePath('.a')).toThrow();
  });
});
