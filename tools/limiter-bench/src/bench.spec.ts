import { parseArgs, parseDuration, describeTarget } from './cli.ts';
import { PATTERNS, schedule } from './patterns.ts';
import { delta, parseCommandStats, parseCpu } from './redis-stats.ts';
import { accuracy, maxInWindow, percentile } from './stats.ts';

const base = { tenants: 4, durationMs: 4_000, ratePerS: 10, factor: 2, seed: 1 };

describe('patterns', () => {
  it('are deterministic and sorted, inside the run', () => {
    for (const pattern of PATTERNS) {
      const a = schedule({ ...base, pattern });
      expect(schedule({ ...base, pattern })).toEqual(a);
      expect(a.every((x, i) => x.at >= 0 && x.at < base.durationMs && (i === 0 || a[i - 1].at <= x.at))).toBe(true);
    }
  });

  it('offer about factor x rate on average (steady, bursty, zipf); boundary bursts 2 x rate around each edge', () => {
    const expected = base.tenants * base.ratePerS * base.factor * (base.durationMs / 1_000); // 320
    for (const pattern of ['steady', 'bursty', 'zipf'] as const) {
      const n = schedule({ ...base, pattern }).length;
      expect(n).toBeGreaterThan(expected * 0.8);
      expect(n).toBeLessThan(expected * 1.2);
    }
    const b = schedule({ ...base, pattern: 'boundary' });
    expect(b.filter((x) => x.at === 999 && x.tenant === 0)).toHaveLength(10);
    expect(b.filter((x) => x.at === 1_001 && x.tenant === 0)).toHaveLength(10);
  });

  it('zipf: the first tenant is the hottest', () => {
    const z = schedule({ ...base, tenants: 20, pattern: 'zipf' });
    const count = (t: number) => z.filter((x) => x.tenant === t).length;
    expect(count(0)).toBeGreaterThan(count(19) * 5);
  });
});

describe('stats', () => {
  it('percentile (nearest rank)', () => {
    expect(percentile([1, 2, 3, 4, 5, 6, 7, 8, 9, 10], 50)).toBe(5);
    expect(percentile([1, 2, 3, 4, 5, 6, 7, 8, 9, 10], 99)).toBe(10);
    expect(percentile([], 99)).toBe(0);
  });

  it('max admitted by one tenant in any 1 s', () => {
    const sent = [0, 100, 999, 1_000, 1_500].map((at) => ({ tenant: 0, at, allowed: true }));
    expect(maxInWindow(sent)).toBe(3); // e.g. [999, 1999) holds 999, 1000, 1500; 0 and 1000 are 1 s apart
    expect(maxInWindow([...sent, { tenant: 0, at: 1_200, allowed: true }])).toBe(4);
    expect(maxInWindow([...sent, { tenant: 1, at: 1_200, allowed: true }])).toBe(3); // per tenant
  });

  it('accuracy vs the exact oracles: the fixed-window 2x shows up as over-admission', () => {
    // 20 at 999 and 20 at 1001, all admitted (what a fixed window does with limit 20)
    const sent = [...Array.from({ length: 20 }, () => ({ tenant: 0, at: 999, allowed: true })), ...Array.from({ length: 20 }, () => ({ tenant: 0, at: 1_001, allowed: true }))];
    const a = accuracy(sent, { ratePerS: 20, burst: 20 });
    expect(a).toMatchObject({ admitted: 40, idealSlidingLog: 20, idealTokenBucket: 20, errorVsSlidingLog: 1, maxIn1s: 40, maxOverAdmission1s: 20 });
  });
});

describe('redis stats', () => {
  it('parses INFO commandstats / cpu and leaves the bench\'s own commands out', () => {
    const a = parseCommandStats('# Commandstats\r\ncmdstat_evalsha:calls=10,usec=5\r\ncmdstat_hset:calls=10,usec=1\r\ncmdstat_info:calls=3,usec=1\r\n');
    const b = parseCommandStats('cmdstat_evalsha:calls=110,usec=5\r\ncmdstat_hset:calls=110,usec=1\r\ncmdstat_hmget:calls=100,usec=1\r\ncmdstat_info:calls=5,usec=1\r\n');
    expect(delta({ calls: a, cpuSeconds: 1 }, { calls: b, cpuSeconds: 1.5 })).toEqual({ scripts: 100, commands: 300, byCommand: { evalsha: 100, hset: 100, hmget: 100 }, cpuSeconds: 0.5 });
    expect(parseCpu('used_cpu_sys:1.25\r\nused_cpu_user:2.5\r\n')).toBe(3.75);
  });
});

describe('cli', () => {
  it('durations and arguments', () => {
    expect(parseDuration('500ms')).toBe(500);
    expect(parseDuration('30s')).toBe(30_000);
    expect(parseDuration('2m')).toBe(120_000);
    expect(() => parseDuration('soon')).toThrow();
    const o = parseArgs(['--algorithms', 'token,lease', '--pattern', 'zipf', '--duration', '5s', '--rate', '20']);
    expect(o).toMatchObject({ algorithms: ['token', 'lease'], pattern: 'zipf', durationMs: 5_000, ratePerS: 20, burst: 20, tenants: 100, concurrency: 64, nodes: 3, leaseSize: 10 });
    expect(() => parseArgs(['--algorithms', 'gcra'])).toThrow(/unknown algorithm/);
    expect(() => parseArgs(['--pattern', 'sine'])).toThrow(/unknown pattern/);
  });

  it('never prints credentials of the Redis URL', () => {
    expect(describeTarget('redis://user:secret@redis.local:6390/15')).toBe('redis.local:6390/15');
  });
});
