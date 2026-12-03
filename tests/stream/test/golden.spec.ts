// S4-F2 golden test, in process (no infrastructure): the recorded log through the windowing engine, exactly as the
// processor runs it, compared with a naive implementation. Exact equality (values are multiples of 0.25).
import { createHash } from 'node:crypto';
import { WindowEngine, mergeAcrossPartitions, parseWindowSpecs } from '@eventpulse/windowing';
import type { EngineEvent } from '@eventpulse/windowing';
import { mulberry32 } from '../src/fixtures.js';
import { loadGolden, naiveAggregate } from '../src/golden.js';
import type { GoldenEvent } from '../src/golden.js';

const specs = parseWindowSpecs();
const events = loadGolden();
const partitions = 6;
const h = (s: string) => createHash('md5').update(s).digest().readUInt32BE(0);

const toEngine = (e: GoldenEvent): EngineEvent => {
  const v = e.payload.value;
  const has = typeof v === 'number' && Number.isFinite(v);
  return { tenantId: e.tenant_id, eventId: e.event_id, type: e.type, occurredAtMs: Date.parse(e.occurred_at), receivedAtMs: Date.parse(e.received_at), value: has ? (v as number) : 0, hasValue: has };
};

function run(order: GoldenEvent[], partitionOf: (e: GoldenEvent) => number) {
  const engines = Array.from({ length: partitions }, (_, p) => new WindowEngine(p, specs));
  for (const e of order) engines[partitionOf(e)].onEvent(toEngine(e));
  return mergeAcrossPartitions(engines.flatMap((x) => x.snapshot()));
}

const key = (r: { tenantId: string; type: string; window: string; windowStart: number }) => `${r.tenantId}|${r.type}|${r.window}|${r.windowStart}`;
const comparable = (rows: { tenantId: string; type: string; window: string; windowStart: number; cnt: number; valueCnt: number; sum: number; min: number | null; max: number | null }[]) =>
  Object.fromEntries(rows.map((r) => [key(r), [r.cnt, r.valueCnt, r.sum, r.min, r.max]]));

describe('golden log through the engine', () => {
  const expected = comparable(naiveAggregate(events, specs));

  it('the fixture is what the test expects: 1800 events, 3 tenants, across UTC midnight', () => {
    expect(events).toHaveLength(1800);
    expect(new Set(events.map((e) => e.tenant_id)).size).toBe(3);
    expect(new Set(events.map((e) => e.occurred_at.slice(0, 10)))).toEqual(new Set(['2026-11-27', '2026-11-28']));
  });

  it('[G11.golden-engine] keyed by tenant (KAFKA_KEY_MODE=tenant): equal to the naive aggregation, every window, exactly', () => {
    expect(comparable(run(events, (e) => h(e.tenant_id) % partitions))).toEqual(expected);
  });

  it('[G11.partition-merge] keyed by event id (one tenant over every partition): the per-partition sub-aggregates still merge to the same result', () => {
    expect(comparable(run(events, (e) => h(e.event_id) % partitions))).toEqual(expected);
  });

  it('[G11.arrival-order] any arrival order gives the same result (event time, not processing time)', () => {
    for (const seed of [1, 2, 3]) {
      const rand = mulberry32(seed);
      const shuffled = [...events].sort(() => rand() - 0.5);
      expect(comparable(run(shuffled, (e) => h(e.event_id) % partitions)), `seed ${seed}`).toEqual(expected);
    }
  });

  it('state size: one event lands in 1 + 1 + 5 windows; the entry count matches the distinct windows', () => {
    const engines = Array.from({ length: partitions }, (_, p) => new WindowEngine(p, specs));
    for (const e of events) engines[h(e.tenant_id) % partitions].onEvent(toEngine(e));
    expect(engines.reduce((s, x) => s + x.assignments, 0)).toBe(events.length * 7);
    expect(engines.reduce((s, x) => s + x.state.size, 0)).toBe(Object.keys(expected).length);
  });
});
