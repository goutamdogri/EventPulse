// Emission (S4-F4): versions, kinds, throttling by coalescing, pending records across eviction.
import fc from 'fast-check';
import { WindowEngine } from './engine.js';
import { PendingEmissions, versionOf } from './emitter.js';
import type { AggregateRecord } from './emitter.js';
import { parseWindowSpecs } from './windows.js';

const MIN = 60_000;
const T = Date.parse('2026-11-28T00:00:00Z');
const L = 2 * MIN;
const one = parseWindowSpecs('1m:60000:60000');
const ev = (ts: number, value = 1) => ({ tenantId: 't', eventId: `e${ts}-${value}`, type: 'x', occurredAtMs: ts, receivedAtMs: ts, value, hasValue: true });
const drain = (e: WindowEngine) => {
  const r = e.pending.list();
  e.pending.ack(r);
  return r;
};

describe('version', () => {
  it('early 2n < final 2n+1 < late update 2(n+1)+1', () => {
    expect([versionOf(3, false), versionOf(3, true), versionOf(4, true)]).toEqual([6, 7, 9]);
  });

  it('early, then final, then a late update: kinds, versions and is_final', () => {
    const e = new WindowEngine(0, one, { allowedLatenessMs: L });
    e.onEvent(ev(T + 1_000, 2), T - MIN);
    e.onEvent(ev(T + 2_000, 3), T - MIN);
    e.collect(T - MIN, { early: true });
    const early = drain(e);
    e.advance(T + MIN);
    e.collect(T + MIN, { early: false });
    const final = drain(e);
    e.onEvent(ev(T + 3_000, 5), T + MIN + 5_000); // late, within the lateness
    e.collect(T + MIN + 5_000, { early: false });
    const late = drain(e);
    expect([...early, ...final, ...late].map((r) => [r.kind, r.version, r.isFinal, r.cnt, r.sum])).toEqual([
      ['early', 4, false, 2, 5],
      ['final', 5, true, 2, 5],
      ['late_update', 7, true, 3, 10],
    ]);
    expect(late[0].id).toBe(final[0].id);
    expect(late[0].watermarkMs).toBe(T + MIN + 5_000);
  });

  it('property: per window, the versions of the records built only grow, whatever the events, watermark and collection points', () => {
    const step = fc.oneof(
      fc.record({ op: fc.constant('event' as const), dt: fc.integer({ min: 0, max: 5 * MIN }), v: fc.integer({ min: 0, max: 40 }).map((n) => n / 4) }),
      fc.record({ op: fc.constant('watermark' as const), dt: fc.integer({ min: 0, max: 5 * MIN }) }),
      fc.record({ op: fc.constant('collect' as const), early: fc.boolean() }),
    );
    fc.assert(
      fc.property(fc.array(step, { maxLength: 80, size: 'max' }), (steps) => {
        const e = new WindowEngine(0, parseWindowSpecs(), { allowedLatenessMs: L });
        let wm = T - MIN;
        const last = new Map<string, number>();
        const check = (rs: AggregateRecord[]) => {
          for (const r of rs) {
            expect(r.version).toBeGreaterThan(last.get(r.id) ?? -1);
            expect(r.version).toBe(versionOf(r.contributions, r.isFinal));
            last.set(r.id, r.version);
          }
        };
        for (const s of steps) {
          if (s.op === 'event') e.onEvent(ev(T + s.dt, s.v), wm);
          else if (s.op === 'watermark') wm = Math.max(wm, T + s.dt);
          else {
            e.advance(wm);
            e.collect(wm, { early: s.early });
            check(drain(e));
          }
        }
        e.advance(Number.POSITIVE_INFINITY);
        e.collect(Number.POSITIVE_INFINITY, { early: true });
        check(drain(e));
      }),
      { numRuns: 300 },
    );
  });
});

describe('throttling and triggers', () => {
  it('1000 events for one window in one interval: ONE early record (999 coalesced)', () => {
    const e = new WindowEngine(0, one, { allowedLatenessMs: L });
    for (let i = 0; i < 1000; i++) e.onEvent(ev(T + (i % 60) * 1000, 1), T - MIN);
    expect(e.collect(T - MIN, { early: true })).toBe(1);
    expect(drain(e).map((r) => [r.kind, r.cnt, r.version])).toEqual([['early', 1000, 2000]]);
    expect(e.coalesced).toBe(999);
  });

  it('a window that fires has its final built at that moment, whatever the throttle says', () => {
    const e = new WindowEngine(0, one, { allowedLatenessMs: L });
    e.onEvent(ev(T + 1_000), T - MIN);
    expect(e.collect(T - MIN, { early: false })).toBe(0); // open and not the early tick: nothing yet
    e.advance(T + MIN);
    expect(e.pending.list().map((r) => r.kind)).toEqual(['final']); // built by the firing itself
    expect(e.collect(T + MIN, { early: true })).toBe(0); // nothing changed since
  });

  it('the final is a snapshot at the firing: a late event right after it becomes a late update, never part of the final', () => {
    const e = new WindowEngine(0, one, { allowedLatenessMs: L });
    e.onEvent(ev(T + 1_000, 1), T - MIN);
    e.onEvent(ev(T + 2_000, 2), T + MIN); // advances to T+1m first (the window fires with cnt 1), then merges
    e.collect(T + MIN, { early: false });
    expect(drain(e).map((r) => [r.kind, r.cnt, r.version])).toEqual([['final', 1, 3], ['late_update', 2, 5]]);
  });

  it('EARLY_EMIT off = never collect early: only finals and late updates', () => {
    const e = new WindowEngine(0, one, { allowedLatenessMs: L });
    for (let i = 0; i < 5; i++) e.onEvent(ev(T + i * 1000), T - MIN);
    e.collect(T - MIN, { early: false });
    e.advance(T + MIN);
    e.collect(T + MIN, { early: false });
    expect(drain(e).map((r) => r.kind)).toEqual(['final']);
  });

  it('a late event beyond the lateness gives no record (it goes to the side output)', () => {
    const e = new WindowEngine(0, one, { allowedLatenessMs: L });
    e.onEvent(ev(T + 1_000), T - MIN);
    e.advance(T + MIN);
    e.collect(T + MIN, { early: false });
    drain(e);
    const r = e.onEvent(ev(T + 2_000), T + MIN + L);
    expect(r.beyondWindows).toEqual(['1m']);
    e.collect(T + MIN + L, { early: true });
    expect(drain(e)).toEqual([]);
  });

  it('a window created by a late event (its first event arrives after its end) fires at once and emits a final', () => {
    const e = new WindowEngine(0, one, { allowedLatenessMs: L });
    e.onEvent(ev(T + 30_000), T + MIN + 10_000);
    e.collect(T + MIN + 10_000, { early: false });
    expect(drain(e).map((r) => [r.kind, r.isFinal, r.cnt])).toEqual([['final', true, 1]]);
  });
});

describe('pending emissions', () => {
  it('a window evicted before its record is acknowledged keeps the record until the ack', () => {
    const e = new WindowEngine(0, one, { allowedLatenessMs: L });
    e.onEvent(ev(T + 1_000, 7), T - MIN);
    e.advance(T + MIN + L); // fires and evicts in one go: the final is built on eviction
    expect(e.state.size).toBe(0);
    const p = e.pending.list();
    expect(p.map((r) => [r.kind, r.cnt, r.sum])).toEqual([['final', 1, 7]]);
    expect(e.pending.size).toBe(1); // still there: not acked
    e.pending.ack(p);
    expect(e.pending.size).toBe(0);
  });

  it('a final is never replaced by a later late update: every window emits exactly one final, in version order', () => {
    const pe = new PendingEmissions();
    const r = (version: number, kind: AggregateRecord['kind']) => ({ id: 'k', version, kind }) as AggregateRecord;
    pe.put(r(4, 'early'));
    pe.put(r(5, 'final')); // drops the obsolete unsent early record
    pe.put(r(7, 'late_update'));
    pe.put(r(9, 'late_update')); // coalesces the unsent late update
    expect(pe.list().map((x) => [x.kind, x.version])).toEqual([['final', 5], ['late_update', 9]]);
  });

  it('a newer record replaces an unacked older one; acking the older one does not drop the newer', () => {
    const pe = new PendingEmissions();
    const r = (version: number) => ({ id: 'k', version, kind: 'early' }) as AggregateRecord;
    pe.put(r(4));
    const sent = pe.list();
    pe.put(r(6));
    expect([pe.size, pe.superseded]).toEqual([1, 1]);
    pe.ack(sent); // the ack of v4 arrives after v6 was built
    expect(pe.list().map((x) => x.version)).toEqual([6]);
    pe.put(r(5)); // never back
    expect(pe.list().map((x) => x.version)).toEqual([6]);
  });
});
