// S6-F7 (step 7a): the hot detector's decisions (threshold, HOT_DETECT_FOR, hysteresis, manual untouched) and its
// rate sources.
import { HotDecider, PrometheusRateSource, RedisUsageRateSource } from './hot-detector.js';
import { hotDetectConfigFromEnv } from './config.js';

const cfg = { share: 0.25, partitionCapacityEps: 2_000, eventsPerS: 0, detectFor: 3, unsaltFor: 4 };
const rates = (o: Record<string, number>) => new Map(Object.entries(o));
const none = new Map();

describe('HotDecider', () => {
  it('threshold = the lower enabled limit (share x capacity, absolute rate); both off = never hot', () => {
    expect(new HotDecider(cfg).threshold()).toBe(500);
    expect(new HotDecider({ ...cfg, eventsPerS: 300 }).threshold()).toBe(300);
    expect(new HotDecider({ ...cfg, share: 0, eventsPerS: 800 }).threshold()).toBe(800);
    expect(new HotDecider({ ...cfg, share: 0, eventsPerS: 0 }).threshold()).toBe(Infinity);
  });

  it('salts a tenant above the threshold for HOT_DETECT_FOR consecutive intervals, not before', () => {
    const d = new HotDecider(cfg);
    expect(d.step(rates({ flood: 900, calm: 10 }), none)).toEqual([]);
    expect(d.step(rates({ flood: 900, calm: 10 }), none)).toEqual([]);
    const out = d.step(rates({ flood: 900, calm: 10 }), none);
    expect(out).toEqual([{ tenantId: 'flood', action: 'salt', rate: 900, threshold: 500, intervals: 3 }]);
  });

  it('a dip below the threshold restarts the streak', () => {
    const d = new HotDecider(cfg);
    d.step(rates({ flood: 900 }), none);
    d.step(rates({ flood: 900 }), none);
    d.step(rates({ flood: 400 }), none); // dip
    expect(d.step(rates({ flood: 900 }), none)).toEqual([]);
    expect(d.step(rates({ flood: 900 }), none)).toEqual([]);
    expect(d.step(rates({ flood: 900 }), none)).toHaveLength(1);
  });

  it('hysteresis: an auto entry is unsalted only after HOT_UNSALT_FOR intervals below HALF the threshold', () => {
    const d = new HotDecider(cfg);
    const hot = new Map([['flood', { buckets: 8, source: 'auto' as const }]]);
    // between half and the threshold: stays salted forever
    for (let i = 0; i < 10; i++) expect(d.step(rates({ flood: 300 }), hot)).toEqual([]);
    for (let i = 0; i < 3; i++) expect(d.step(rates({ flood: 100 }), hot)).toEqual([]);
    expect(d.step(rates({ flood: 100 }), hot)).toEqual([{ tenantId: 'flood', action: 'unsalt', rate: 100, threshold: 500, intervals: 4 }]);
  });

  it('a hot tenant that stops sending entirely (missing from the rates) counts as 0 and is unsalted', () => {
    const d = new HotDecider(cfg);
    const hot = new Map([['gone', { buckets: 8, source: 'auto' as const }]]);
    for (let i = 0; i < 3; i++) d.step(new Map(), hot);
    expect(d.step(new Map(), hot)[0]).toMatchObject({ tenantId: 'gone', action: 'unsalt' });
  });

  it('a manual entry is never salted again nor removed, whatever its rate', () => {
    const d = new HotDecider(cfg);
    const hot = new Map([['vip', { buckets: 16, source: 'manual' as const }]]);
    for (let i = 0; i < 20; i++) expect(d.step(rates({ vip: i % 2 ? 0 : 5_000 }), hot)).toEqual([]);
  });

  it('reset forgets the streaks (a new leader waits HOT_DETECT_FOR intervals again)', () => {
    const d = new HotDecider(cfg);
    d.step(rates({ flood: 900 }), none);
    d.step(rates({ flood: 900 }), none);
    d.reset();
    expect(d.step(rates({ flood: 900 }), none)).toEqual([]);
  });
});

describe('rate sources', () => {
  it('prometheus: a vector by tenant; __other__ and non-numbers are skipped', async () => {
    let asked = '';
    const fetchFn = (async (u: URL) => {
      asked = u.searchParams.get('query')!;
      return new Response(JSON.stringify({ status: 'success', data: { resultType: 'vector', result: [
        { metric: { tenant: 'a' }, value: [0, '12.5'] },
        { metric: { tenant: '__other__' }, value: [0, '99'] },
        { metric: { tenant: 'b' }, value: [0, 'NaN'] },
      ] } }));
    }) as any;
    const r = await new PrometheusRateSource('http://prom:9090', 'q{x="y"}', fetchFn).rates();
    expect(asked).toBe('q{x="y"}');
    expect([...r]).toEqual([['a', 12.5]]);
  });

  it('redis usage counters: the difference over the elapsed time; the first read gives no rates; a new day restarts', async () => {
    let now = Date.parse('2026-12-05T23:59:50Z');
    const data: Record<string, number> = { 'usage:{a}:20261205': 100, 'usage:{b}:20261205': 0 };
    const redis = {
      async scan(_c: string, _m: string, pattern: string) {
        const day = pattern.slice(-8);
        return ['0', Object.keys(data).filter((k) => k.endsWith(day))] as [string, string[]];
      },
      async hget(k: string) {
        return String(data[k]);
      },
    };
    const s = new RedisUsageRateSource(redis, () => now);
    expect(await s.rates()).toBeNull();
    now += 5_000;
    data['usage:{a}:20261205'] = 1_100;
    data['usage:{b}:20261205'] = 50;
    expect(Object.fromEntries((await s.rates())!)).toEqual({ a: 200, b: 10 });
    now += 10_000; // past midnight: a new key
    data['usage:{a}:20261206'] = 500;
    expect(Object.fromEntries((await s.rates())!)).toEqual({ a: 50 });
  });
});

describe('config', () => {
  it('defaults and validation', () => {
    const c = hotDetectConfigFromEnv({});
    expect(c).toMatchObject({ enabled: true, intervalMs: 10_000, share: 0.25, partitionCapacityEps: 2_000, eventsPerS: 0, detectFor: 3, unsaltFor: 12, defaultBuckets: 8, rateSource: 'prometheus', leaseMs: 30_000 });
    expect(() => hotDetectConfigFromEnv({ HOT_DEFAULT_BUCKETS: '6' })).toThrow(/HOT_DEFAULT_BUCKETS/);
    expect(() => hotDetectConfigFromEnv({ HOT_TENANT_SHARE: '1.5' })).toThrow(/HOT_TENANT_SHARE/);
    expect(() => hotDetectConfigFromEnv({ HOT_RATE_SOURCE: 'kafka' })).toThrow(/HOT_RATE_SOURCE/);
    expect(hotDetectConfigFromEnv({ HOT_DETECT: 'off' }).enabled).toBe(false);
  });
});
