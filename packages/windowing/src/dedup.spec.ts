// Event dedup (S4-F6): skipped inside the horizon, side output after it, the index bounded by the horizon.
import fc from 'fast-check';
import { DedupIndex } from './dedup.js';
import { WindowEngine } from './engine.js';
import type { EngineEvent } from './engine.js';
import { parseWindowSpecs } from './windows.js';

const MIN = 60_000;
const H = 60 * MIN;
const T = Date.parse('2026-11-28T00:00:00Z');
const L = 2 * MIN;
const specs = parseWindowSpecs(); // 1m, 1h, 5m_s1m: horizon = 1h + L
const ev = (id: string, ts: number, value = 1, tenantId = 't'): EngineEvent => ({ tenantId, eventId: id, type: 'x', occurredAtMs: ts, receivedAtMs: ts, value, hasValue: true });
const engine = (dedup = true) => new WindowEngine(0, specs, { allowedLatenessMs: L, dedup });
const cnt = (e: WindowEngine, window: string) => e.snapshot({ window }).reduce((a, r) => a + r.cnt, 0);

describe('dedup index', () => {
  it('forgets an id exactly when occurred_at + horizon <= watermark', () => {
    const d = new DedupIndex(H + L);
    d.add('t', 'a', T, T);
    d.add('t', 'b', T + 1, T);
    expect(d.purge(T + H + L - 1)).toBe(0);
    expect(d.purge(T + H + L)).toBe(1);
    expect([d.has('t', 'a'), d.has('t', 'b'), d.size]).toEqual([false, true, 1]);
    d.add('t', 'c', T, T + H + L); // already beyond: never kept
    expect(d.has('t', 'c')).toBe(false);
  });

  it('the same event id in two tenants is two events', () => {
    const d = new DedupIndex(H);
    d.add('t1', 'a', T, T);
    expect([d.has('t1', 'a'), d.has('t2', 'a')]).toEqual([true, false]);
  });
});

describe('engine with dedup', () => {
  it('a duplicate inside the horizon is skipped: no contribution, no version change, counted', () => {
    const e = engine();
    e.onEvent(ev('a', T + 1_000, 5), T - MIN);
    e.collect(T - MIN, { early: true });
    const v1 = e.pending.list()[0].version;
    e.pending.ack(e.pending.list());
    const r = e.onEvent(ev('a', T + 1_000, 5), T - MIN);
    expect(r).toMatchObject({ duplicate: true, assigned: 0, beyondWindows: [] });
    expect(e.collect(T - MIN, { early: true })).toBe(0); // nothing changed: no new record
    expect([cnt(e, '1m'), e.dedup!.duplicates, e.events]).toEqual([1, 1, 1]);
    expect(v1).toBe(2);
  });

  it('a late duplicate (window fired, still within the lateness) is skipped too: no late update', () => {
    const e = engine();
    e.onEvent(ev('a', T + 1_000), T - MIN);
    e.advance(T + MIN);
    e.collect(T + MIN, { early: false });
    e.pending.ack(e.pending.list());
    expect(e.onEvent(ev('a', T + 1_000), T + MIN + 30_000).duplicate).toBe(true);
    e.collect(T + MIN + 30_000, { early: false });
    expect(e.pending.list()).toEqual([]);
  });

  it('a shortened horizon (Stage 7 step 6b): the index keeps 10 min; an event further behind is refused from every window, even the open 1h one, never counted twice', () => {
    const e = new WindowEngine(0, specs, { allowedLatenessMs: L, dedup: true, dedupHorizonMs: 10 * MIN });
    expect(e.dedup!.horizonMs).toBe(10 * MIN);
    e.onEvent(ev('a', T + 1_000), T - MIN);
    const wm = T + 1_000 + 10 * MIN; // the 1h window [T, T+1h) is still open, the id is forgotten
    const r = e.onEvent(ev('a', T + 1_000), wm);
    expect(r).toMatchObject({ duplicate: false, beyondDedupHorizon: true, assigned: 0 });
    expect([...r.beyondWindows].sort()).toEqual(['1h', '1m', '5m_s1m']);
    expect(cnt(e, '1h')).toBe(1); // the first copy only
    expect(e.dedup!.size).toBe(0);
    // inside the shortened horizon: still checked
    e.onEvent(ev('b', wm - MIN), wm);
    expect(e.onEvent(ev('b', wm - MIN), wm).duplicate).toBe(true);
  });

  it('a capped index (PROCESSOR_DEDUP_MAX_IDS): the oldest ids are forgotten, the floor rises; an event at or before it is refused, newer ones still checked; the floor survives a checkpoint', () => {
    const e = new WindowEngine(0, specs, { allowedLatenessMs: L, dedup: true, dedupMaxIds: 3 });
    for (let i = 0; i < 5; i++) e.onEvent(ev(`id${i}`, T + i * 1_000), T - MIN);
    expect([e.dedup!.size, e.dedup!.evicted, e.dedup!.floor]).toEqual([3, 2, T + 1_000]);
    const old = e.onEvent(ev('id1', T + 1_000), T - MIN); // forgotten: may be a copy
    expect(old).toMatchObject({ duplicate: false, beyondDedupHorizon: true, assigned: 0 });
    expect(e.onEvent(ev('id4', T + 4_000), T - MIN).duplicate).toBe(true); // still known
    expect(cnt(e, '1m')).toBe(5);
    const again = new WindowEngine(0, specs, { allowedLatenessMs: L, dedup: true, dedupMaxIds: 2 });
    again.dedup!.load(e.dedup!.toSnapshot()); // a smaller cap after a restart trims at load
    expect([again.dedup!.size, again.dedup!.floor]).toEqual([2, T + 2_000]);
  });

  it('a horizon longer than the Stage 4 one is capped at it (largest window + lateness)', () => {
    expect(new WindowEngine(0, specs, { allowedLatenessMs: L, dedup: true, dedupHorizonMs: 24 * H }).dedup!.horizonMs).toBe(H + L);
  });

  it('a duplicate after the horizon goes to the side output (all windows beyond) flagged beyondDedupHorizon', () => {
    const e = engine();
    e.onEvent(ev('a', T + 1_000), T - MIN);
    const wm = T + 1_000 + H + L; // every window of the event evicted
    const r = e.onEvent(ev('a', T + 1_000), wm);
    expect(r.duplicate).toBe(false);
    expect(r.beyondDedupHorizon).toBe(true);
    expect([...r.beyondWindows].sort()).toEqual(['1h', '1m', '5m_s1m']);
    expect(e.dedup!.size).toBe(0); // purged, and the late copy is not kept
  });

  it('an event rejected only by some windows (1m beyond, 1h accepted) is remembered: its copy is skipped, not side output twice', () => {
    const e = engine();
    const wm = T + 5 * MIN; // 1m [00:00,00:01) beyond (end + L <= wm), 1h accepted
    const r1 = e.onEvent(ev('a', T + 1_000), wm);
    expect(r1.beyondWindows).toContain('1m');
    expect(r1.beyondDedupHorizon).toBe(false);
    expect(e.onEvent(ev('a', T + 1_000), wm).duplicate).toBe(true);
    expect(cnt(e, '1h')).toBe(1);
  });

  it('an event refused only for the state limit is not remembered: a copy may count once there is room', () => {
    const e = new WindowEngine(0, parseWindowSpecs('1m:60000:60000'), { allowedLatenessMs: L, dedup: true, maxKeys: 1 });
    e.onEvent(ev('a', T + 1_000), T - MIN);
    expect(e.onEvent(ev('b', T + MIN + 1_000), T - MIN).stateLimitWindows).toEqual(['1m']);
    expect(e.dedup!.has('t', 'b')).toBe(false);
  });

  it('PROCESSOR_DEDUP off: a duplicate is merged again (double counting, W8 / W12)', () => {
    const e = engine(false);
    e.onEvent(ev('a', T + 1_000), T - MIN);
    expect(e.onEvent(ev('a', T + 1_000), T - MIN).duplicate).toBe(false);
    expect(cnt(e, '1m')).toBe(2);
    expect(e.stats().dedup).toBeNull();
  });

  it('property: any stream with duplicates gives the same state as the stream without them; the index never holds ids past the horizon', () => {
    const step = fc.record({ id: fc.integer({ min: 0, max: 40 }), dt: fc.integer({ min: 0, max: 90 * MIN }), wmUp: fc.integer({ min: 0, max: 5 * MIN }) });
    fc.assert(
      fc.property(fc.array(step, { maxLength: 120, size: 'max' }), (steps) => {
        const withDup = engine();
        const ref = engine(false);
        const first = new Map<number, number>(); // id -> occurred_at of its first copy
        let wm = T - MIN;
        let dups = 0;
        for (const s of steps) {
          wm += s.wmUp;
          const ts = first.get(s.id) ?? T + s.dt;
          const r = withDup.onEvent(ev(`e${s.id}`, ts, s.id), wm);
          if (r.duplicate) dups++;
          if (!first.has(s.id)) {
            first.set(s.id, ts);
            ref.onEvent(ev(`e${s.id}`, ts, s.id), wm);
          } else {
            ref.advance(wm);
            // a copy past the horizon is not a duplicate any more: the reference sees it too (beyond everywhere)
            if (!r.duplicate) ref.onEvent(ev(`e${s.id}`, ts, s.id), wm);
          }
          for (const [id, t] of first) if (withDup.dedup!.has('t', `e${id}`)) expect(t + withDup.dedup!.horizonMs).toBeGreaterThan(wm);
        }
        expect(withDup.snapshot()).toEqual(ref.snapshot());
        expect(withDup.dedup!.duplicates).toBe(dups);
      }),
      { numRuns: 200 },
    );
  });
});
