// S4-F3 / S4-F4 property tests (in process, no infrastructure): the processor's loop (watermark tracker + one engine
// per partition, advance + collect + publish after every event) over generated streams in generated arrival orders.
// The FINAL aggregate of a window is its LAST emitted record (highest version: the final, or its last late update),
// exactly what a reader of aggregates.out ends up with.
import fc from 'fast-check';
import { WatermarkTracker, WindowEngine, mergeAcrossPartitions, parseWindowSpecs } from '@eventpulse/windowing';
import type { AggregateRecord, SnapshotRow } from '@eventpulse/windowing';
import { naiveAggregate } from '../src/golden.js';
import type { GoldenEvent } from '../src/golden.js';

const specs = parseWindowSpecs();
const OOO = 10_000;
const L = 120_000;
const T0 = Date.parse('2026-11-27T23:50:00Z'); // the generated streams cross UTC midnight
const PARTITIONS = 3;

interface Gen {
  tenant: number;
  type: number;
  t: number; // event time offset (ms)
  delay: number; // arrival delay, 0..D
  value: number | null;
}

// Delays like real traffic: most events nearly on time (up to 2 s), some up to maxDelay (the late ones the property is
// about). Uniform delays over a sparse stream almost never let every partition pass a window's end, which left the
// late path untested (the non-vacuity check below counts it).
const genEvent = (spread: number, maxDelay: number) =>
  fc.record({
    tenant: fc.integer({ min: 0, max: 2 }),
    type: fc.integer({ min: 0, max: 2 }),
    t: fc.integer({ min: 0, max: spread }),
    delay: fc.oneof({ weight: 4, arbitrary: fc.integer({ min: 0, max: Math.min(2_000, maxDelay) }) }, { weight: 1, arbitrary: fc.integer({ min: 0, max: maxDelay }) }),
    value: fc.option(fc.integer({ min: -400, max: 4000 }).map((n) => n / 4), { nil: null, freq: 6 }),
  });

const toGolden = (g: Gen, i: number): GoldenEvent => ({
  event_id: `e${i}`,
  tenant_id: `t${g.tenant}`,
  type: `type${g.type}`,
  occurred_at: new Date(T0 + g.t).toISOString(),
  received_at: new Date(T0 + g.t + g.delay).toISOString(),
  payload: g.value === null ? {} : { value: g.value },
});

interface RunResult {
  finals: SnapshotRow[];
  sideOutput: { event: GoldenEvent; windows: string[] }[];
  /** Events merged into at least one ALREADY FIRED window (late within the policy). */
  lateAccepted: number;
}

/** Arrival order: by event time + delay (ties by index). Each event's disorder is then <= max delay. */
function runProcessor(events: GoldenEvent[], gens: Gen[]): RunResult {
  const order = events.map((e, i) => ({ e, i, arrive: Date.parse(e.occurred_at) + gens[i].delay })).sort((a, b) => a.arrive - b.arrive || a.i - b.i);
  const tracker = new WatermarkTracker({ outOfOrdernessMs: OOO, idleTimeoutMs: 30_000, idleDetection: false, idleAdvance: 'off' });
  const engines = Array.from({ length: PARTITIONS }, (_, p) => new WindowEngine(p, specs, { allowedLatenessMs: L }));
  // A partition joins the watermark with its first event. (Tracking an EMPTY partition would pin the global minimum
  // at -Infinity for the whole run, so nothing would ever fire or be late: the W4 freeze, which idle detection exists
  // for. That made this property vacuous until the non-vacuity check below caught it.)
  const lastById = new Map<string, AggregateRecord>();
  const publish = (wm: number) => {
    for (const en of engines) {
      en.advance(wm);
      en.collect(wm, { early: false });
      const out = en.pending.list();
      en.pending.ack(out);
      for (const r of out) {
        const prev = lastById.get(r.id);
        expect(r.version).toBeGreaterThan(prev?.version ?? -1); // versions only grow per window, in emission order
        lastById.set(r.id, r);
      }
    }
  };
  const sideOutput: RunResult['sideOutput'] = [];
  let lateAccepted = 0;
  let wall = 0;
  for (const { e } of order) {
    const p = Number(e.tenant_id.slice(1)) % PARTITIONS; // keyed by tenant
    const ts = Date.parse(e.occurred_at);
    if (!tracker.has(p)) tracker.add(p, wall);
    tracker.observe(p, ts, ++wall);
    const wm = tracker.compute(wall);
    const v = e.payload.value;
    const r = engines[p].onEvent({ tenantId: e.tenant_id, eventId: e.event_id, type: e.type, occurredAtMs: ts, receivedAtMs: Date.parse(e.received_at), value: typeof v === 'number' ? v : 0, hasValue: typeof v === 'number' }, wm, wall);
    if (r.beyondWindows.length > 0) sideOutput.push({ event: e, windows: r.beyondWindows });
    if (r.lateAcceptedWindows.length > 0) lateAccepted++;
    publish(wm);
  }
  publish(Number.POSITIVE_INFINITY); // terminal flush: every window fires, is evicted, and its final is emitted
  const last = [...lastById.values()];
  for (const r of last) expect(r.isFinal, `${r.id} ended on a final record`).toBe(true);
  for (const en of engines) expect([en.state.size, en.pending.size]).toEqual([0, 0]);
  const finals: SnapshotRow[] = last.map((r) => ({ ...r, fired: r.isFinal }));
  return { finals: mergeAcrossPartitions(finals), sideOutput, lateAccepted };
}

const comparable = (rows: { tenantId: string; type: string; window: string; windowStart: number; cnt: number; valueCnt: number; sum: number; min: number | null; max: number | null }[]) =>
  Object.fromEntries(rows.map((r) => [`${r.tenantId}|${r.type}|${r.window}|${r.windowStart}`, [r.cnt, r.valueCnt, r.sum, r.min, r.max]]));

describe('event time with bounded disorder (property)', () => {
  it('[G11.property-ooo] disorder within OUT_OF_ORDERNESS: final aggregates equal the reference, side output empty', () => {
    fc.assert(
      fc.property(fc.array(genEvent(10 * 60_000, OOO), { minLength: 1, maxLength: 300, size: 'max' }), (gens) => {
        const events = gens.map(toGolden);
        const { finals, sideOutput } = runProcessor(events, gens);
        expect(sideOutput).toEqual([]);
        expect(comparable(finals)).toEqual(comparable(naiveAggregate(events, specs)));
      }),
      { numRuns: 250 },
    );
  });

  it('[G11.property-lateness] disorder up to OUT_OF_ORDERNESS + ALLOWED_LATENESS: still equal (late updates of fired windows), nothing side-output', () => {
    let late = 0;
    fc.assert(
      fc.property(fc.array(genEvent(10 * 60_000, OOO + L), { minLength: 1, maxLength: 300, size: 'max' }), (gens) => {
        const events = gens.map(toGolden);
        const { finals, sideOutput, lateAccepted } = runProcessor(events, gens);
        late += lateAccepted;
        expect(sideOutput).toEqual([]);
        expect(comparable(finals)).toEqual(comparable(naiveAggregate(events, specs)));
      }),
      { numRuns: 250 },
    );
    expect(late, 'the late-within-policy path was exercised').toBeGreaterThan(100);
  });

  it('[G13.property-beyond] disorder beyond the policy: every event is either counted in a window or in the side output, never silently lost', () => {
    fc.assert(
      fc.property(fc.array(genEvent(30 * 60_000, 20 * 60_000), { minLength: 1, maxLength: 150 }), (gens) => {
        const events = gens.map(toGolden);
        const { finals, sideOutput } = runProcessor(events, gens);
        // An event rejected by a spec is in the side output, listing that spec; per spec, counted + rejected-for-it
        // assignments add up to every assignment.
        for (const spec of specs) {
          const counted = finals.filter((r) => r.window === spec.name).reduce((s, r) => s + r.cnt, 0);
          const perEvent = spec.sizeMs / spec.slideMs;
          const rejectedEvents = sideOutput.filter((s) => s.windows.includes(spec.name)).length;
          expect(counted).toBeLessThanOrEqual(events.length * perEvent);
          expect(counted).toBeGreaterThanOrEqual((events.length - rejectedEvents) * perEvent);
          if (rejectedEvents === 0) expect(counted).toBe(events.length * perEvent);
        }
      }),
      { numRuns: 200 },
    );
  });

  it('[G13.property-not-vacuous] the beyond-policy property is not vacuous: its streams do produce side output', () => {
    let side = 0;
    fc.assert(
      fc.property(fc.array(genEvent(30 * 60_000, 20 * 60_000), { minLength: 50, maxLength: 150 }), (gens) => {
        side += runProcessor(gens.map(toGolden), gens).sideOutput.length;
      }),
      { numRuns: 50 },
    );
    expect(side).toBeGreaterThan(100);
  });
});
