import { KeyedBuckets, TokenBucket } from './buckets.js';

describe('TokenBucket', () => {
  it('burst, then refill at the rate', () => {
    let t = 0;
    const b = new TokenBucket({ ratePerS: 2, burst: 3 }, () => t);
    expect([b.take(), b.take(), b.take(), b.take()]).toEqual([true, true, true, false]);
    expect(b.retryAfterMs()).toBe(500);
    t = 499;
    expect(b.take()).toBe(false);
    t = 500;
    expect(b.take()).toBe(true);
    t = 10_000;
    expect(b.full()).toBe(true); // never above burst
    expect([b.take(), b.take(), b.take(), b.take()]).toEqual([true, true, true, false]);
  });

  it('a clock going backwards does not mint tokens', () => {
    let t = 1000;
    const b = new TokenBucket({ ratePerS: 1, burst: 1 }, () => t);
    expect(b.take()).toBe(true);
    t = 0;
    expect(b.take()).toBe(false);
  });
});

describe('KeyedBuckets', () => {
  it('one bucket per key', () => {
    const k = new KeyedBuckets({ ratePerS: 1, burst: 1 }, 10, () => 0);
    expect(k.take('a').ok).toBe(true);
    expect(k.take('a')).toEqual({ ok: false, retryAfterMs: 1000 });
    expect(k.take('b').ok).toBe(true);
  });

  it('memory is bounded: past maxKeys idle keys go first, then the oldest', () => {
    let t = 0;
    const k = new KeyedBuckets({ ratePerS: 1, burst: 1 }, 3, () => t);
    for (const key of ['a', 'b', 'c']) k.take(key);
    expect(k.size).toBe(3);
    k.take('d'); // nothing idle yet: the oldest ("a") is dropped
    expect(k.size).toBe(3);
    expect(k.take('a').ok).toBe(true); // a new bucket for "a": its history was forgotten
    t = 5_000; // all refilled = idle
    k.take('e');
    expect(k.size).toBeLessThanOrEqual(3);
    // A flood of distinct keys never grows past the bound.
    for (let i = 0; i < 1000; i++) k.take(`ip-${i}`);
    expect(k.size).toBeLessThanOrEqual(3);
  });
});
