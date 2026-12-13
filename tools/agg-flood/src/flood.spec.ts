import { Generator, SYNTHETIC_PREFIX, parseDuration, parseRate, rateAt, recordKey } from './flood.ts';
import { fit, parseCsv, trend } from './trend.ts';

const M = 60_000;
const NOW = 1_800_000_030_000;

describe('generator', () => {
  it('visits every cell round-robin, synthetic tenants only, every record a real change', () => {
    const g = new Generator({ tenants: 3, types: 2, windows: 2 }, 100);
    const recs = Array.from({ length: 24 }, () => g.next(NOW));
    expect(new Set(recs.slice(0, 12).map(recordKey)).size).toBe(12);
    expect(recs.every((r) => r.tenant_id.startsWith(SYNTHETIC_PREFIX))).toBe(true);
    // per key, versions strictly grow and the count moves
    const byKey = new Map<string, number[]>();
    for (const r of recs) byKey.set(recordKey(r), [...(byKey.get(recordKey(r)) ?? []), r.version]);
    for (const vs of byKey.values()) expect(vs[1]).toBeGreaterThan(vs[0]);
    expect(recs[12].cnt).toBe(recs[0].cnt + 1);
    // windows: the current minute and the one before
    expect(new Set(recs.map((r) => r.window_start))).toEqual(new Set([NOW - (NOW % M), NOW - (NOW % M) - M]));
    expect(recs.every((r) => r.window_end - r.window_start === M)).toBe(true);
  });

  it('rate schedule with a spike', () => {
    const o = { rate: 100, tenants: 1, types: 1, windows: 1, spikeAtS: 30, spikeX: 100, spikeForS: 60 };
    expect([0, 29.9, 30, 89.9, 90].map((t) => rateAt(o, t))).toEqual([100, 100, 10_000, 10_000, 100]);
    expect(rateAt({ ...o, spikeAtS: undefined }, 40)).toBe(100);
  });

  it('parses rates and durations', () => {
    expect(['50000/s', '50000', '5k/s', '1.5k'].map(parseRate)).toEqual([50_000, 50_000, 5_000, 1_500]);
    expect(() => parseRate('fast')).toThrow(/--rate/);
    expect(['60s', '60', '2m', '1h', '500ms'].map((s) => parseDuration(s, 'x'))).toEqual([60, 60, 120, 3600, 0.5]);
    expect(() => parseDuration('soon', '--spike-for')).toThrow(/--spike-for/);
  });
});

describe('trend report', () => {
  it('least squares', () => {
    const f = fit([0, 1, 2, 3], [1, 3, 5, 7]);
    expect(f.slope).toBeCloseTo(2);
    expect(f.intercept).toBeCloseTo(1);
    expect(f.r2).toBeCloseTo(1);
  });

  it('slope per 10 minutes over the last N minutes, warm-up left out', () => {
    // 60 min at 10 s: 10 min of growth (warm-up), then flat with noise
    const rows = ['ts,elapsed_s,rss_mb,heap_mb,loop_p99_ms,cpu_pct,fds'];
    for (let s = 0; s <= 3600; s += 10) rows.push(`${s},${s},${s < 600 ? 100 + s / 6 : 200 + ((s / 10) % 3) - 1},80,${s % 7},20,300`);
    const r = trend(parseCsv(rows.join('\n')), 50);
    expect(r.window_min).toBe(50);
    expect(Math.abs(r.rss_mb.slope_mb_per_10min)).toBeLessThan(0.1);
    expect(r.budget.pass).toBe(true);
    const leaking = trend(parseCsv(rows.map((l, i) => (i === 0 ? l : l.replace(/^(\d+),(\d+),[^,]+/, (_m, a, b) => `${a},${b},${200 + Number(b) / 300}`))).join('\n')), 50);
    expect(leaking.rss_mb.slope_mb_per_10min).toBeCloseTo(2, 1);
    expect(leaking.budget.pass).toBe(false);
  });
});

describe('backfill', () => {
  it('every cell of the N newest minutes once, versions above the live ones before it', () => {
    const g = new Generator({ tenants: 2, types: 3, windows: 1 }, 10);
    const recs = [...g.backfill(NOW, 4)];
    expect(recs).toHaveLength(2 * 3 * 4);
    expect(new Set(recs.map(recordKey)).size).toBe(24);
    expect(Math.min(...recs.map((r) => r.window_start))).toBe(NOW - (NOW % M) - 3 * M);
    expect(g.next(NOW).version).toBeGreaterThan(Math.max(...recs.map((r) => r.version)));
  });
});
