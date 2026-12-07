// The windowing engine of ONE source partition (S4-F2, S4-F3): assigns each event to its windows (every configured
// spec), classifies it against the watermark, merges it into the keyed state, and fires / evicts windows as the
// watermark advances. Pure: no Kafka, no clock, so the golden and property tests run it in process exactly as the
// processor does. The watermark itself is computed outside (WatermarkTracker) and passed in.
//
// Per window of an event, with W the (global) watermark and L the allowed lateness:
//   end > W              on time: merge
//   end <= W < end + L   late, within policy: the window is fired but kept: merge (step 5 re-emits it)
//   end + L <= W         late BEYOND policy: its state is evicted (or never existed): NOT merged; the event goes to
//                        the side output once, listing the specs that rejected it (an event can be accepted by its
//                        1h window and rejected by its 1m window)
// advance(W): fire every window with end <= W (inclusive, PRD), then evict every window with end + L <= W.
// onEvent(e, W) advances to W FIRST, then merges: a window always fires before an event that arrives after the
// watermark passed its end is merged, so a final's content never depends on batch boundaries (determinism).
//
// Emission (S4-F4, emitter.ts): every change marks the window dirty; collect() turns dirty windows into records
// (early / final / late_update, with the deterministic version) in `pending`, which the processor publishes and acks.
// A window evicted with an unbuilt change has its record built first: no final is ever lost to eviction.
//
// Dedup (S4-F6, dedup.ts, opt-in with `dedup: true`): an event whose tenant|event_id was already merged in this
// partition is skipped entirely (no contribution, so no version change) and reported as `duplicate`. The index forgets
// an id once every window the event could touch is evicted (occurred_at + max window size + L <= W); a copy after that
// is beyond the lateness in all its windows anyway, and is reported `beyondDedupHorizon` (possible_duplicate).

import { addEvent, aggOut } from './aggregate.js';
import type { AggOut } from './aggregate.js';
import { DedupIndex } from './dedup.js';
import type { DedupSnapshot } from './dedup.js';
import { PendingEmissions, buildRecord } from './emitter.js';
import type { EmitKind, PendingSnapshot } from './emitter.js';
import { PartitionState } from './state.js';
import type { StateStats, WindowEntry } from './state.js';
import { assignWindows, validateSpec } from './windows.js';
import type { WindowSpec } from './windows.js';

/** One decoded event, as the engine needs it. */
export interface EngineEvent {
  tenantId: string;
  eventId: string;
  type: string;
  occurredAtMs: number;
  receivedAtMs: number;
  value: number;
  hasValue: boolean;
}

export interface EventResult {
  /** (window spec, start) pairs the event was merged into. */
  assigned: number;
  /** Specs with at least one window late beyond the policy (not merged). */
  beyondWindows: string[];
  /** Specs with at least one window late but within the lateness (merged into a fired window). */
  lateAcceptedWindows: string[];
  /** Specs whose NEW window could not be created because the state is full (maxKeys). */
  stateLimitWindows: string[];
  /** watermark - occurred_at (ms), when the watermark is known: how far behind the watermark the event is. */
  latenessMs: number | null;
  /** Dedup on: this tenant|event_id was already merged in this partition. Nothing was merged (assigned 0). */
  duplicate: boolean;
  /** Dedup on: the event is past the dedup horizon (every window it could touch is evicted): it may be a duplicate. */
  beyondDedupHorizon: boolean;
}

export interface SnapshotRow extends AggOut {
  tenantId: string;
  type: string;
  window: string;
  windowStart: number;
  windowEnd: number;
  srcPartition: number;
  fired: boolean;
}

export interface SnapshotFilter {
  tenantId?: string;
  type?: string;
  window?: string;
}

export interface AdvanceResult {
  /** Windows fired now (end <= watermark): step 5 emits their final result. */
  fired: SnapshotRow[];
  /** Windows evicted now (end + lateness <= watermark), with their FINAL aggregate. */
  evicted: SnapshotRow[];
}

/**
 * Everything the engine needs to continue exactly where it was (S4-F5 checkpoints): the windows (compact rows), the
 * fired-up-to cursor, the pending emissions, the dedup index and the monotonic counters. The dirty set keeps its
 * order (records are built in it). Numbers may be +-Infinity (the codec keeps them).
 */
export interface EngineSnapshot {
  v: 1;
  partition: number;
  firedUpTo: number;
  /** [tenantId, type, window, windowStart, end, cnt, valueCnt, sum, min, max, maxReceivedAt, contributions, flags, dirtySince, lastBuiltVersion]; flags: 1 fired, 2 dirty, 4 finalBuilt. */
  entries: [string, string, string, number, number, number, number, number, number, number, number, number, number, number, number][];
  /** Ids of the dirty windows in the order they became dirty (collect() builds records in this order). */
  dirty: string[];
  pending: PendingSnapshot;
  dedup: DedupSnapshot | null;
  counters: {
    events: number;
    assignments: number;
    rejectedEvents: number;
    coalesced: number;
    assignmentsByWindow: Record<string, number>;
    firedByWindow: Record<string, number>;
    evictedByWindow: Record<string, number>;
    builtByKind: Record<EmitKind, Record<string, number>>;
    openByWindow: Record<string, number>;
  };
}

export interface EngineOptions {
  /** PROCESSOR_MAX_KEYS_PER_PARTITION (default: unbounded). */
  maxKeys?: number;
  /** ALLOWED_LATENESS_MS (default 0: a window is evicted as soon as it fires). */
  allowedLatenessMs?: number;
  /** PROCESSOR_DEDUP: skip events already merged in this partition (default off; the processor turns it on). */
  dedup?: boolean;
  /**
   * PROCESSOR_DEDUP_HORIZON_MS (Stage 7 step 6b): keep ids at most this long behind the watermark (default: largest
   * window + lateness, the Stage 4 horizon). Shorter bounds the index (it grows with events per horizon: ~585 000 ids
   * and ~300 MiB of heap for one pod catching up on k3d). An event further behind can no longer be checked, so it is
   * refused from EVERY window (side output, possible_duplicate) instead of merged unchecked: never counted twice, at
   * the cost of a maximum lateness of the horizon for the large windows too.
   */
  dedupHorizonMs?: number;
  /** PROCESSOR_DEDUP_MAX_IDS (step 6b): at most this many ids in the index (dedup.ts BOUNDED SIZE). Default: no cap. */
  dedupMaxIds?: number;
}

const toRow = (e: WindowEntry, partition: number): SnapshotRow => ({
  tenantId: e.key.tenantId,
  type: e.key.type,
  window: e.key.window,
  windowStart: e.key.windowStart,
  windowEnd: e.end,
  srcPartition: partition,
  fired: e.fired,
  ...aggOut(e.agg),
});

export class WindowEngine {
  readonly state: PartitionState;
  readonly specs: readonly WindowSpec[];
  readonly allowedLatenessMs: number;
  events = 0;
  assignments = 0;
  rejectedEvents = 0;
  /** Monotonic counters per window spec name (for metrics). */
  readonly assignmentsByWindow: Record<string, number> = {};
  readonly firedByWindow: Record<string, number> = {};
  readonly evictedByWindow: Record<string, number> = {};
  /** Records built, per kind and window spec (monotonic, for metrics). */
  readonly builtByKind: Record<EmitKind, Record<string, number>> = { early: {}, final: {}, late_update: {} };
  /** Events merged into a window that was already dirty and open: they did not cause an emission of their own. */
  coalesced = 0;
  /** Built, not yet acknowledged emissions (survive eviction until acked). */
  readonly pending = new PendingEmissions();
  /** The event dedup index (undefined when dedup is off). */
  readonly dedup?: DedupIndex;
  private readonly openByWindow = new Map<string, number>();
  private readonly dirty = new Set<string>();
  /** Every window with end <= firedUpTo has fired: advance() only visits ends after it. */
  private firedUpTo = Number.NEGATIVE_INFINITY;

  constructor(
    readonly partition: number,
    specs: readonly WindowSpec[],
    opts: EngineOptions = {},
  ) {
    this.specs = specs.map(validateSpec);
    this.allowedLatenessMs = opts.allowedLatenessMs ?? 0;
    if (this.allowedLatenessMs < 0) throw new Error('allowed lateness must be >= 0');
    this.state = new PartitionState(partition, opts.maxKeys ?? Number.POSITIVE_INFINITY);
    const fullHorizon = Math.max(...this.specs.map((s) => s.sizeMs)) + this.allowedLatenessMs;
    if (opts.dedup) this.dedup = new DedupIndex(Math.min(fullHorizon, opts.dedupHorizonMs ?? fullHorizon), opts.dedupMaxIds);
  }

  /** Merge one event, given the current (global) watermark (-Infinity before it is known) and the wall clock. */
  onEvent(e: EngineEvent, watermark = Number.NEGATIVE_INFINITY, nowMs = 0): EventResult {
    // Never classify against a watermark below what this engine already fired / evicted up to (finite only: a debug
    // flush to +Infinity must not make every later event late). After a restore (S4-F5) the global watermark can
    // start lower than before the crash; without this floor an event of an EVICTED window would recreate it.
    if (Number.isFinite(this.firedUpTo) && this.firedUpTo > watermark) watermark = this.firedUpTo;
    this.advance(watermark, nowMs); // fire / evict (and purge the dedup index) first: see the header
    const latenessMs = Number.isFinite(watermark) ? watermark - e.occurredAtMs : null;
    const beyondDedupHorizon = this.dedup !== undefined && this.dedup.beyondHorizon(e.occurredAtMs, watermark);
    if (this.dedup?.has(e.tenantId, e.eventId)) {
      this.dedup.duplicates++;
      return { assigned: 0, beyondWindows: [], lateAcceptedWindows: [], stateLimitWindows: [], latenessMs, duplicate: true, beyondDedupHorizon: false };
    }
    if (beyondDedupHorizon) {
      // past the (possibly shortened) dedup horizon: it cannot be checked, so it is counted nowhere. With the Stage 4
      // horizon every window was evicted anyway; with a shorter one a large window may still be open.
      this.events++;
      this.rejectedEvents++;
      return { assigned: 0, beyondWindows: this.specs.map((s) => s.name), lateAcceptedWindows: [], stateLimitWindows: [], latenessMs, duplicate: false, beyondDedupHorizon: true };
    }
    this.events++;
    let assigned = 0;
    const beyond: string[] = [];
    const lateAccepted: string[] = [];
    const stateLimit: string[] = [];
    const L = this.allowedLatenessMs;
    for (const spec of this.specs) {
      let n = 0;
      for (const start of assignWindows(e.occurredAtMs, spec)) {
        const end = start + spec.sizeMs;
        if (end + L <= watermark) {
          if (!beyond.includes(spec.name)) beyond.push(spec.name);
          continue;
        }
        const existed = this.state.size;
        const entry = this.state.upsert({ tenantId: e.tenantId, type: e.type, window: spec.name, windowStart: start }, end);
        if (!entry) {
          if (!stateLimit.includes(spec.name)) stateLimit.push(spec.name);
          continue;
        }
        const created = this.state.size > existed;
        if (created) this.openByWindow.set(spec.name, (this.openByWindow.get(spec.name) ?? 0) + 1);
        if (end <= watermark && !lateAccepted.includes(spec.name)) lateAccepted.push(spec.name);
        if (entry.dirty && !entry.fired) this.coalesced++;
        addEvent(entry.agg, e.value, e.hasValue, e.receivedAtMs);
        if (end <= watermark && !entry.fired) {
          // Created by a late event, after the watermark passed its end: it fires now, its final holding this event.
          this.fire(entry, nowMs, watermark);
        } else this.markDirty(entry, nowMs);
        n++;
      }
      if (n > 0) this.assignmentsByWindow[spec.name] = (this.assignmentsByWindow[spec.name] ?? 0) + n;
      assigned += n;
    }
    this.assignments += assigned;
    if (beyond.length > 0 || stateLimit.length > 0) this.rejectedEvents++;
    // Remembered when it was handled (merged somewhere, or sent to the side output): a copy is skipped. An event only
    // refused for the state limit is not: a later copy may still be counted once the state has room.
    if (this.dedup && (assigned > 0 || beyond.length > 0)) this.dedup.add(e.tenantId, e.eventId, e.occurredAtMs, watermark);
    return { assigned, beyondWindows: beyond, lateAcceptedWindows: lateAccepted, stateLimitWindows: stateLimit, latenessMs, duplicate: false, beyondDedupHorizon };
  }

  /**
   * Fire every window with end <= watermark, then evict every window with end + lateness <= watermark (its record is
   * built first if it has an unbuilt change). Cheap when nothing is due: only ends after the last advance are visited.
   */
  advance(watermark: number, nowMs = 0): AdvanceResult {
    const fired: SnapshotRow[] = [];
    const evicted: SnapshotRow[] = [];
    if (watermark === Number.NEGATIVE_INFINITY || watermark <= this.firedUpTo) return { fired, evicted };
    this.dedup?.purge(watermark);
    for (const e of this.state.endingBetween(this.firedUpTo, watermark)) {
      if (e.fired) continue;
      this.fire(e, nowMs, watermark);
      fired.push(toRow(e, this.partition));
    }
    this.firedUpTo = watermark;
    const toEvict = [...this.state.endingBy(watermark - this.allowedLatenessMs)];
    for (const e of toEvict) {
      if (this.dirty.has(e.id)) this.build(e, watermark);
      evicted.push(toRow(e, this.partition));
      this.dirty.delete(e.id);
      this.state.delete(e.id);
      this.evictedByWindow[e.key.window] = (this.evictedByWindow[e.key.window] ?? 0) + 1;
    }
    return { fired, evicted };
  }

  /**
   * Turn dirty windows into records in `pending`: fired ones always (late_update; their final was built when they
   * fired), open ones only when `early` is true (the processor passes it on the EARLY_EMIT_INTERVAL_MS tick).
   * Returns the number built.
   */
  collect(watermark: number, opts: { early: boolean }): number {
    let n = 0;
    for (const id of [...this.dirty]) {
      const e = this.state.get(id);
      if (!e) {
        this.dirty.delete(id);
        continue;
      }
      if (!e.fired && !opts.early) continue;
      this.build(e, watermark);
      n++;
    }
    return n;
  }

  get dirtyCount() {
    return this.dirty.size;
  }

  /** The watermark passed the window's end: build its final NOW (a snapshot; see emitter.ts). */
  private fire(e: WindowEntry, nowMs: number, watermark: number) {
    e.fired = true;
    this.firedByWindow[e.key.window] = (this.firedByWindow[e.key.window] ?? 0) + 1;
    this.openByWindow.set(e.key.window, (this.openByWindow.get(e.key.window) ?? 1) - 1);
    if (!e.dirty) e.dirtySince = nowMs;
    this.build(e, watermark);
  }

  private markDirty(e: WindowEntry, nowMs: number) {
    if (!e.dirty) {
      e.dirty = true;
      e.dirtySince = nowMs;
      this.dirty.add(e.id);
    }
  }

  private build(e: WindowEntry, watermark: number) {
    const r = buildRecord(e, this.partition, watermark);
    this.pending.put(r);
    const byWin = this.builtByKind[r.kind];
    byWin[r.window] = (byWin[r.window] ?? 0) + 1;
    e.lastBuiltVersion = r.version;
    if (e.fired) e.finalBuilt = true;
    e.dirty = false;
    this.dirty.delete(e.id);
  }

  /** The checkpoint form of this engine (S4-F5). A deep copy: later events do not change it. */
  toSnapshot(): EngineSnapshot {
    const entries: EngineSnapshot['entries'] = [];
    for (const e of this.state.values()) {
      const a = e.agg;
      entries.push([e.key.tenantId, e.key.type, e.key.window, e.key.windowStart, e.end, a.cnt, a.valueCnt, a.sum, a.min, a.max, a.maxReceivedAt, a.contributions, (e.fired ? 1 : 0) | (e.dirty ? 2 : 0) | (e.finalBuilt ? 4 : 0), e.dirtySince, e.lastBuiltVersion]);
    }
    const clone = <T>(x: T): T => structuredClone(x);
    return {
      v: 1,
      partition: this.partition,
      firedUpTo: this.firedUpTo,
      entries,
      dirty: [...this.dirty],
      pending: clone(this.pending.toSnapshot()),
      dedup: this.dedup ? this.dedup.toSnapshot() : null,
      counters: clone({
        events: this.events,
        assignments: this.assignments,
        rejectedEvents: this.rejectedEvents,
        coalesced: this.coalesced,
        assignmentsByWindow: this.assignmentsByWindow,
        firedByWindow: this.firedByWindow,
        evictedByWindow: this.evictedByWindow,
        builtByKind: this.builtByKind,
        openByWindow: Object.fromEntries(this.openByWindow),
      }),
    };
  }

  /** A new engine continuing from a snapshot (same specs and options as the one that took it: the caller checks). */
  static fromSnapshot(s: EngineSnapshot, specs: readonly WindowSpec[], opts: EngineOptions = {}): WindowEngine {
    if (s.v !== 1) throw new Error(`engine snapshot version ${s.v} is not supported`);
    const eng = new WindowEngine(s.partition, specs, opts);
    // The key bound applies to NEW keys: a snapshot is restored whole even if the bound was lowered meanwhile.
    const st = eng.state;
    for (const [tenantId, type, window, windowStart, end, cnt, valueCnt, sum, min, max, maxReceivedAt, contributions, flags, dirtySince, lastBuiltVersion] of s.entries) {
      const e = st.upsert({ tenantId, type, window, windowStart }, end, true)!;
      Object.assign(e.agg, { cnt, valueCnt, sum, min, max, maxReceivedAt, contributions });
      e.fired = (flags & 1) !== 0;
      e.dirty = (flags & 2) !== 0;
      e.finalBuilt = (flags & 4) !== 0;
      e.dirtySince = dirtySince;
      e.lastBuiltVersion = lastBuiltVersion;
    }
    for (const id of s.dirty) eng.dirty.add(id);
    eng.firedUpTo = s.firedUpTo;
    eng.pending.load(structuredClone(s.pending));
    if (eng.dedup && s.dedup) eng.dedup.load(s.dedup);
    const c = s.counters;
    eng.events = c.events;
    eng.assignments = c.assignments;
    eng.rejectedEvents = c.rejectedEvents;
    eng.coalesced = c.coalesced;
    Object.assign(eng.assignmentsByWindow, c.assignmentsByWindow);
    Object.assign(eng.firedByWindow, c.firedByWindow);
    Object.assign(eng.evictedByWindow, c.evictedByWindow);
    for (const k of Object.keys(c.builtByKind) as EmitKind[]) Object.assign(eng.builtByKind[k], c.builtByKind[k]);
    for (const [w, n] of Object.entries(c.openByWindow)) eng.openByWindow.set(w, n);
    return eng;
  }

  /** Every window with end <= this has fired (the engine's own watermark floor). */
  get firedUpToMs() {
    return this.firedUpTo;
  }

  /** Read-only copy of the state (sorted: tenant, type, window, start), optionally filtered. */
  snapshot(f: SnapshotFilter = {}): SnapshotRow[] {
    const out: SnapshotRow[] = [];
    for (const e of this.state.values()) {
      if (f.tenantId !== undefined && e.key.tenantId !== f.tenantId) continue;
      if (f.type !== undefined && e.key.type !== f.type) continue;
      if (f.window !== undefined && e.key.window !== f.window) continue;
      out.push(toRow(e, this.partition));
    }
    return out.sort(compareRows);
  }

  stats(): StateStats & { events: number; assignments: number; rejectedEvents: number; openByWindow: Record<string, number>; dedup: { entries: number; duplicates: number; purged: number; evicted: number } | null } {
    return {
      ...this.state.stats(),
      events: this.events,
      assignments: this.assignments,
      rejectedEvents: this.rejectedEvents,
      openByWindow: Object.fromEntries(this.openByWindow),
      dedup: this.dedup ? { entries: this.dedup.size, duplicates: this.dedup.duplicates, purged: this.dedup.purged, evicted: this.dedup.evicted } : null,
    };
  }
}

function compareRows(a: SnapshotRow, b: SnapshotRow): number {
  return a.tenantId < b.tenantId ? -1 : a.tenantId > b.tenantId ? 1 : a.type < b.type ? -1 : a.type > b.type ? 1 : a.window < b.window ? -1 : a.window > b.window ? 1 : a.windowStart - b.windowStart || a.srcPartition - b.srcPartition;
}

/**
 * Combine the per-partition rows of the same (tenant, type, window, start) into one row (what a reader does with
 * Path B's per-partition output: sum the counts and sums, min of mins, max of maxes). srcPartition becomes -1; fired
 * only when every partition's row fired.
 */
export function mergeAcrossPartitions(rows: readonly SnapshotRow[]): SnapshotRow[] {
  const m = new Map<string, SnapshotRow>();
  for (const r of rows) {
    const k = `${r.tenantId}\u0000${r.type}\u0000${r.window}\u0000${r.windowStart}`;
    const c = m.get(k);
    if (!c) {
      m.set(k, { ...r, srcPartition: -1 });
      continue;
    }
    c.cnt += r.cnt;
    c.valueCnt += r.valueCnt;
    c.sum += r.sum;
    c.min = r.min === null ? c.min : c.min === null ? r.min : Math.min(c.min, r.min);
    c.max = r.max === null ? c.max : c.max === null ? r.max : Math.max(c.max, r.max);
    c.maxReceivedAt = r.maxReceivedAt === null ? c.maxReceivedAt : c.maxReceivedAt === null ? r.maxReceivedAt : Math.max(c.maxReceivedAt, r.maxReceivedAt);
    c.contributions += r.contributions;
    c.fired = c.fired && r.fired;
  }
  return [...m.values()].sort(compareRows);
}
