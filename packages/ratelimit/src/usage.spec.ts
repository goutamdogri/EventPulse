import { UsageRangeError, UsageRecorder, usageDay, usageKey, usageRange } from './usage.js';

const D = (s: string) => Date.parse(`${s}T00:00:00Z`);

describe('usage keys and ranges (S5-F3)', () => {
  it('UTC day and key', () => {
    expect(usageDay(Date.parse('2026-12-03T23:59:59.999Z'))).toBe('20261203');
    expect(usageDay(Date.parse('2026-12-04T00:00:00Z'))).toBe('20261204');
    expect(usageKey('acme', '20261203')).toBe('usage:{acme}:20261203');
  });

  it('range: default 7 days up to today; explicit; at most 35 days; bad input', () => {
    const now = Date.parse('2026-12-03T15:00:00Z');
    expect(usageRange(undefined, undefined, now)).toEqual({ from: D('2026-11-27'), to: D('2026-12-03') });
    expect(usageRange('2026-12-01', '2026-12-02', now)).toEqual({ from: D('2026-12-01'), to: D('2026-12-02') });
    expect(usageRange('2026-11-01', '2026-12-05', now).from).toBe(D('2026-11-01')); // 35 days
    expect(() => usageRange('2026-10-31', '2026-12-05', now)).toThrow(UsageRangeError);
    expect(() => usageRange('2026-12-03', '2026-12-01', now)).toThrow(UsageRangeError);
    expect(() => usageRange('2026-02-30', undefined, now)).toThrow(UsageRangeError);
    expect(() => usageRange('yesterday', undefined, now)).toThrow(UsageRangeError);
  });
});

describe('UsageRecorder', () => {
  const fakeRedis = (fail = false) => {
    const calls: unknown[][] = [];
    const redis: any = {
      pipeline: () => {
        const ops: unknown[][] = [];
        const p: any = {
          hincrby: (...a: unknown[]) => (ops.push(['hincrby', ...a]), p),
          expire: (...a: unknown[]) => (ops.push(['expire', ...a]), p),
          exec: async () => {
            if (fail) throw new Error('down');
            calls.push(...ops);
            return ops.map(() => [null, 1]);
          },
        };
        return p;
      },
    };
    return { redis, calls };
  };

  it('aggregates per tenant-day and writes one pipeline (HINCRBY per non-zero field + EXPIRE)', async () => {
    const { redis, calls } = fakeRedis();
    const r = new UsageRecorder(redis, { clock: () => Date.parse('2026-12-03T10:00:00Z') });
    for (let i = 0; i < 5; i++) r.record('a', 'allowed');
    r.record('a', 'denied', 3);
    r.record('b', 'payload');
    await r.flush();
    expect(calls).toEqual([
      ['hincrby', 'usage:{a}:20261203', 'allowed', 5],
      ['hincrby', 'usage:{a}:20261203', 'denied', 3],
      ['expire', 'usage:{a}:20261203', 35 * 86_400],
      ['hincrby', 'usage:{b}:20261203', 'payload', 1],
      ['expire', 'usage:{b}:20261203', 35 * 86_400],
    ]);
    expect(r.stats).toMatchObject({ flushes: 1, written: 9, dropped: 0 });
    await r.flush(); // nothing pending: no call
    expect(r.stats.flushes).toBe(1);
  });

  it('a failed flush drops its counts (reported), never throws; a full pending map drops new tenants', async () => {
    const { redis } = fakeRedis(true);
    const errors: number[] = [];
    const r = new UsageRecorder(redis, { maxPending: 1, onFlushError: (_e, n) => errors.push(n) });
    r.record('a', 'allowed', 2);
    r.record('b', 'allowed'); // pending full
    await expect(r.flush()).resolves.toBeUndefined();
    expect(errors).toEqual([2]);
    expect(r.stats).toMatchObject({ flushErrors: 1, dropped: 3, written: 0 });
  });
});
