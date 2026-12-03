// S4-F5: an engine restored from a snapshot continues exactly like the one that never stopped.
import fc from 'fast-check';
import { WindowEngine } from './engine.js';
import type { AggregateRecord } from './emitter.js';
import { WatermarkTracker } from './watermark.js';
import { parseWindowSpecs } from './windows.js';

const MIN = 60_000;
const T = Date.parse('2026-11-28T00:00:00Z');
const L = 2 * MIN;
const specs = parseWindowSpecs();
const opts = { allowedLatenessMs: L, dedup: true };

type Step = { op: 'event'; id: number; dt: number; v: number; hasValue: boolean } | { op: 'wm'; dt: number } | { op: 'collect'; early: boolean } | { op: 'ack' };
const step: fc.Arbitrary<Step> = fc.oneof(
  { weight: 6, arbitrary: fc.record({ op: fc.constant('event' as const), id: fc.integer({ min: 0, max: 60 }), dt: fc.integer({ min: 0, max: 80 * MIN }), v: fc.integer({ min: -20, max: 40 }).map((n) => n / 4), hasValue: fc.boolean() }) },
  { weight: 2, arbitrary: fc.record({ op: fc.constant('wm' as const), dt: fc.integer({ min: 0, max: 10 * MIN }) }) },
  { weight: 2, arbitrary: fc.record({ op: fc.constant('collect' as const), early: fc.boolean() }) },
  { weight: 1, arbitrary: fc.record({ op: fc.constant('ack' as const) }) },
);

/** Runs steps; returns the records acked. The watermark only grows (like the global one). */
function run(e: WindowEngine, steps: Step[], wm0: number) {
  let wm = wm0;
  const acked: AggregateRecord[] = [];
  for (const s of steps) {
    if (s.op === 'event') e.onEvent({ tenantId: 't|x', eventId: `e${s.id}`, type: s.id % 3 ? 'a' : 'b', occurredAtMs: T + s.dt, receivedAtMs: T + s.dt + 5, value: s.hasValue ? s.v : 0, hasValue: s.hasValue }, wm);
    else if (s.op === 'wm') wm += s.dt;
    else if (s.op === 'collect') {
      e.advance(wm);
      e.collect(wm, { early: s.early });
    } else {
      const r = e.pending.list();
      e.pending.ack(r);
      acked.push(...r);
    }
  }
  return { wm, acked };
}

describe('engine snapshot / restore', () => {
  it('property: snapshot at any point, restore, continue = never stopped (state, pending, dedup, counters, records)', () => {
    fc.assert(
      fc.property(fc.array(step, { minLength: 1, maxLength: 120, size: 'max' }), fc.nat(), (steps, cutAt) => {
        const cut = cutAt % (steps.length + 1);
        const a = new WindowEngine(3, specs, opts);
        const first = run(a, steps.slice(0, cut), T - MIN);
        const snap = structuredClone(a.toSnapshot()); // what a checkpoint carries (deep copy)
        const b = WindowEngine.fromSnapshot(snap, specs, opts);
        expect(b.toSnapshot()).toEqual(a.toSnapshot());
        const ra = run(a, steps.slice(cut), first.wm);
        const rb = run(b, steps.slice(cut), first.wm);
        expect(rb.acked).toEqual(ra.acked);
        expect(b.toSnapshot()).toEqual(a.toSnapshot());
        expect(b.stats()).toEqual(a.stats());
        expect(b.snapshot()).toEqual(a.snapshot());
      }),
      { numRuns: 300 },
    );
  });

  it('the snapshot is a copy: later events do not change it', () => {
    const e = new WindowEngine(0, specs, opts);
    e.onEvent({ tenantId: 't', eventId: 'a', type: 'x', occurredAtMs: T, receivedAtMs: T, value: 1, hasValue: true }, T - MIN);
    const s = e.toSnapshot();
    const before = JSON.stringify(s);
    e.onEvent({ tenantId: 't', eventId: 'b', type: 'x', occurredAtMs: T, receivedAtMs: T, value: 1, hasValue: true }, T - MIN);
    e.collect(T - MIN, { early: true });
    expect(JSON.stringify(s)).toBe(before);
  });

  it('a restore keeps windows beyond a lowered key bound; the bound still applies to new keys', () => {
    const e = new WindowEngine(0, parseWindowSpecs('1m:60000:60000'), { allowedLatenessMs: L });
    for (let i = 0; i < 3; i++) e.onEvent({ tenantId: 't', eventId: `${i}`, type: `k${i}`, occurredAtMs: T, receivedAtMs: T, value: 1, hasValue: true }, T - MIN);
    const r = WindowEngine.fromSnapshot(e.toSnapshot(), parseWindowSpecs('1m:60000:60000'), { allowedLatenessMs: L, maxKeys: 2 });
    expect(r.state.size).toBe(3);
    expect(r.onEvent({ tenantId: 't', eventId: 'n', type: 'new', occurredAtMs: T, receivedAtMs: T, value: 1, hasValue: true }, T - MIN).stateLimitWindows).toEqual(['1m']);
  });

  it('after a restore with a LOWER watermark, an event of an evicted window is still beyond (the engine floor), not a new window', () => {
    const e = new WindowEngine(0, parseWindowSpecs('1m:60000:60000'), { allowedLatenessMs: L });
    e.onEvent({ tenantId: 't', eventId: 'a', type: 'x', occurredAtMs: T + 1_000, receivedAtMs: T, value: 1, hasValue: true }, T - MIN);
    e.advance(T + 10 * MIN); // fired and evicted
    const r = WindowEngine.fromSnapshot(e.toSnapshot(), parseWindowSpecs('1m:60000:60000'), { allowedLatenessMs: L });
    const res = r.onEvent({ tenantId: 't', eventId: 'b', type: 'x', occurredAtMs: T + 2_000, receivedAtMs: T, value: 1, hasValue: true }, Number.NEGATIVE_INFINITY);
    expect(res.beyondWindows).toEqual(['1m']);
    expect(r.state.size).toBe(0);
  });

  it('rejects an unknown snapshot version', () => {
    expect(() => WindowEngine.fromSnapshot({ ...new WindowEngine(0, specs).toSnapshot(), v: 2 as 1 }, specs)).toThrow(/version 2/);
  });
});

describe('watermark: restored and remote partitions (S4-F5)', () => {
  const o = { outOfOrdernessMs: 10_000, idleTimeoutMs: 30_000, idleDetection: true, idleAdvance: 'off' as const };

  it('a restored partition starts at its checkpointed max event time', () => {
    const w = new WatermarkTracker(o);
    w.add(0, 0, T + MIN);
    expect(w.compute(0)).toBe(T + MIN - 10_000);
  });

  it('remote partitions enter the minimum; unknown (-Infinity) holds it; idle remote ones are left out', () => {
    const w = new WatermarkTracker(o);
    w.add(0, 0);
    w.observe(0, T + 5 * MIN, 0);
    w.setRemote(1, Number.NEGATIVE_INFINITY, false);
    expect(w.compute(1)).toBe(Number.NEGATIVE_INFINITY); // the other instance has not checkpointed yet
    w.setRemote(1, T + MIN, false);
    expect(w.compute(2)).toBe(T + MIN);
    w.setRemote(1, T + MIN, true); // its owner says it is idle
    expect(w.compute(3)).toBe(T + 5 * MIN - 10_000);
    w.setRemote(1, T, false); // back, but lower: the global watermark never goes back
    expect(w.compute(4)).toBe(T + 5 * MIN - 10_000);
    expect(w.snapshot().remote).toEqual([{ partition: 1, watermark: T, idle: false }]);
  });

  it('an owned partition overrides a remote entry for it', () => {
    const w = new WatermarkTracker(o);
    w.setRemote(2, T, false);
    w.add(2, 0, T + MIN);
    w.setRemote(2, T, false); // ignored: owned here now
    expect(w.compute(0)).toBe(T + MIN - 10_000);
    expect(w.snapshot().remote).toEqual([]);
  });
});
