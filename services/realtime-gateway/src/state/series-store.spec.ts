import type { AggregateIn, CellChange } from './series-store.js';
import { SeriesStore, cellKey, project } from './series-store.js';

const M = 60_000;
const T0 = 1_800_000_000_000 - (1_800_000_000_000 % M);
const SPECS = [
  { name: '1m', slideMs: M, retain: 3 },
  { name: '1h', slideMs: 60 * M, retain: 24 },
];

const rec = (o: Partial<AggregateIn> = {}): AggregateIn => ({
  tenant_id: 'acme',
  type: 'order.created',
  window: '1m',
  window_start: T0,
  window_end: T0 + M,
  src_partition: 0,
  cnt: 1,
  value_cnt: 0,
  sum_value: 0,
  min_value: null,
  max_value: null,
  version: 2,
  is_final: false,
  watermark_ms: null,
  emitted_at: T0 + 1000,
  ...o,
});

function setup(maxTypes = 200) {
  const s = new SeriesStore(SPECS, maxTypes, () => 42);
  const changes: CellChange[] = [];
  s.onChange((c) => changes.push(c));
  return { s, changes };
}

describe('SeriesStore apply rule', () => {
  it('a higher version replaces the partial; lower and equal are ignored (duplicates, replays)', () => {
    const { s, changes } = setup();
    expect(s.apply(rec({ cnt: 3, version: 6 }))).toBe('applied');
    expect(s.apply(rec({ cnt: 2, version: 4 }))).toBe('stale');
    expect(s.apply(rec({ cnt: 3, version: 6 }))).toBe('stale');
    expect(s.cellsOf('acme', '1m', 'order.created')[0].merged.cnt).toBe(3);
    expect(s.apply(rec({ cnt: 5, version: 11, is_final: true }))).toBe('applied');
    const c = s.cellsOf('acme', '1m', 'order.created')[0];
    expect(c).toMatchObject({ merged: { cnt: 5 }, version: 11, final: true, updatedAt: 42 });
    expect(changes).toHaveLength(2);
  });

  it('partials of different source partitions are merged with combine (count, sum, min, max)', () => {
    const { s } = setup();
    s.apply(rec({ src_partition: 0, cnt: 2, value_cnt: 2, sum_value: 10, min_value: 3, max_value: 7, version: 4 }));
    s.apply(rec({ src_partition: 1, cnt: 3, value_cnt: 1, sum_value: 5, min_value: 5, max_value: 5, version: 6, emitted_at: T0 + 5000 }));
    const c = s.cellsOf('acme', '1m', 'order.created')[0];
    expect(c.merged).toEqual({ cnt: 5, value_cnt: 3, sum: 15, min: 3, max: 7 });
    expect(c.version).toBe(10);
    expect(c.dataTs).toBe(T0 + 5000);
    expect(c.final).toBe(false);
    s.apply(rec({ src_partition: 0, cnt: 2, value_cnt: 2, sum_value: 10, min_value: 3, max_value: 7, version: 5, is_final: true }));
    expect(s.cellsOf('acme', '1m', 'order.created')[0].final).toBe(false); // partition 1 not final yet
    s.apply(rec({ src_partition: 1, cnt: 3, value_cnt: 1, sum_value: 5, min_value: 5, max_value: 5, version: 7, is_final: true }));
    expect(s.cellsOf('acme', '1m', 'order.created')[0].final).toBe(true);
  });

  it('property: any partition split and arrival order (with duplicates and stale versions) gives the same merged cell', () => {
    let seed = 7;
    const rnd = () => ((seed = (seed * 1103515245 + 12345) % 2 ** 31) / 2 ** 31);
    for (let round = 0; round < 200; round++) {
      const values = Array.from({ length: 1 + Math.floor(rnd() * 40) }, () => Math.round(rnd() * 1000) - 500);
      const parts = 1 + Math.floor(rnd() * 6);
      // Events split over partitions; each partition emits a growing prefix (early versions), then its final.
      const byPart = new Map<number, number[]>();
      for (const v of values) {
        const p = Math.floor(rnd() * parts);
        byPart.set(p, [...(byPart.get(p) ?? []), v]);
      }
      const records: AggregateIn[] = [];
      for (const [p, vs] of byPart) {
        for (let n = 1; n <= vs.length; n++) {
          const pre = vs.slice(0, n);
          const fin = n === vs.length;
          records.push(rec({ src_partition: p, cnt: n, value_cnt: n, sum_value: pre.reduce((a, b) => a + b, 0), min_value: Math.min(...pre), max_value: Math.max(...pre), version: 2 * n + (fin ? 1 : 0), is_final: fin }));
        }
      }
      const dupes = records.filter(() => rnd() < 0.3);
      const shuffled = [...records, ...dupes].sort(() => rnd() - 0.5);
      const { s } = setup();
      for (const r of shuffled) s.apply(r);
      const c = s.cellsOf('acme', '1m', 'order.created')[0];
      expect(c.merged).toEqual({ cnt: values.length, value_cnt: values.length, sum: values.reduce((a, b) => a + b, 0), min: Math.min(...values), max: Math.max(...values) });
      expect(c.final).toBe(true);
    }
  });

  it('salted tenant: K bucket partials of one window merge to the totals of the unsalted window', () => {
    const { s } = setup();
    const K = 4;
    for (let b = 0; b < K; b++) s.apply(rec({ src_partition: 10 + b, cnt: 25, value_cnt: 25, sum_value: 250, min_value: b, max_value: 100 + b, version: 51, is_final: true }));
    expect(s.cellsOf('acme', '1m', 'order.created')[0].merged).toEqual({ cnt: 100, value_cnt: 100, sum: 1000, min: 0, max: 103 });
  });
});

describe('SeriesStore retention', () => {
  it('keeps RETAIN windows; a newer window evicts and reports the evicted starts', () => {
    const { s, changes } = setup();
    for (let i = 0; i < 3; i++) s.apply(rec({ window_start: T0 + i * M, window_end: T0 + (i + 1) * M }));
    expect(s.cells).toBe(3);
    s.apply(rec({ window_start: T0 + 4 * M, window_end: T0 + 5 * M })); // evicts T0 and T0+1m (keeps 2m, 3m slot, 4m)
    expect(s.cellsOf('acme', '1m', 'order.created').map((c) => (c.start - T0) / M)).toEqual([2, 4]);
    expect(changes.at(-1)!.removed).toEqual([T0, T0 + M]);
    expect(s.cells).toBe(2);
  });

  it('a record older than the oldest retained window is dropped and never resurrects it', () => {
    const { s, changes } = setup();
    s.apply(rec({ window_start: T0 + 10 * M }));
    expect(s.apply(rec({ window_start: T0 + 7 * M, version: 99 }))).toBe('beyond_retention');
    expect(s.apply(rec({ window_start: T0 + 8 * M }))).toBe('applied'); // newest - 2 slides: still kept
    expect(changes).toHaveLength(2);
  });

  it('retention is per spec: 1h keeps 24 windows', () => {
    const { s } = setup();
    for (let h = 0; h < 30; h++) s.apply(rec({ window: '1h', window_start: T0 + h * 60 * M, window_end: T0 + (h + 1) * 60 * M }));
    expect(s.cellsOf('acme', '1h', 'order.created')).toHaveLength(24);
  });

  it('unknown window spec is refused', () => {
    expect(setup().s.apply(rec({ window: '10s' }))).toBe('unknown_window');
  });
});

describe('SeriesStore cardinality', () => {
  it('types beyond the cap per (tenant, spec) are dropped; the tenant is marked truncated; others unaffected', () => {
    const { s } = setup(2);
    expect(s.apply(rec({ type: 'a' }))).toBe('applied');
    expect(s.apply(rec({ type: 'b' }))).toBe('applied');
    expect(s.apply(rec({ type: 'c' }))).toBe('type_cap');
    expect(s.apply(rec({ type: 'a', version: 9 }))).toBe('applied'); // known types keep updating
    expect(s.truncated('acme', '1m')).toBe(true);
    expect(s.truncated('acme', '1h')).toBe(false);
    expect(s.apply(rec({ tenant_id: 'globex', type: 'c' }))).toBe('applied');
    expect(s.typesOf('acme', '1m')).toEqual(['a', 'b']);
    expect(s.tenantCount).toBe(2);
    expect(s.approxBytes()).toBeGreaterThan(0);
  });
});

describe('project()', () => {
  const m = { cnt: 4, value_cnt: 2, sum: 10, min: 1, max: 9 };
  it.each([
    ['count', 4],
    ['value_count', 2],
    ['sum', 10],
    ['min', 1],
    ['max', 9],
    ['avg', 5],
  ] as const)('%s', (metric, v) => expect(project(m, metric)).toBe(v));

  it('avg / min / max of a window without values are null', () => {
    const empty = { cnt: 3, value_cnt: 0, sum: 0, min: null, max: null };
    expect(project(empty, 'avg')).toBeNull();
    expect(project(empty, 'min')).toBeNull();
    expect(project(empty, 'max')).toBeNull();
    expect(project(empty, 'count')).toBe(3);
  });

  it('cell key: type|start, the start after the last "|" even when the type has one', () => {
    const k = cellKey('a|b', T0);
    expect(k).toBe(`a|b|${T0}`);
    expect(Number(k.slice(k.lastIndexOf('|') + 1))).toBe(T0);
  });
});
