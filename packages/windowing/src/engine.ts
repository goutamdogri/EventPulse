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
//
// Step 5 adds emission, step 6 the event dedup.

import { addEvent, aggOut } from './aggregate.js';
import type { AggOut } from './aggregate.js';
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

export interface EngineOptions {
  /** PROCESSOR_MAX_KEYS_PER_PARTITION (default: unbounded). */
  maxKeys?: number;
  /** ALLOWED_LATENESS_MS (default 0: a window is evicted as soon as it fires). */
  allowedLatenessMs?: number;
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
  private readonly openByWindow = new Map<string, number>();

  constructor(
    readonly partition: number,
    specs: readonly WindowSpec[],
    opts: EngineOptions = {},
  ) {
    this.specs = specs.map(validateSpec);
    this.allowedLatenessMs = opts.allowedLatenessMs ?? 0;
    if (this.allowedLatenessMs < 0) throw new Error('allowed lateness must be >= 0');
    this.state = new PartitionState(partition, opts.maxKeys ?? Number.POSITIVE_INFINITY);
  }

  /** Merge one event, given the current (global) watermark (-Infinity before it is known). */
  onEvent(e: EngineEvent, watermark = Number.NEGATIVE_INFINITY): EventResult {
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
        if (this.state.size > existed) this.openByWindow.set(spec.name, (this.openByWindow.get(spec.name) ?? 0) + 1);
        if (end <= watermark && !lateAccepted.includes(spec.name)) lateAccepted.push(spec.name);
        addEvent(entry.agg, e.value, e.hasValue, e.receivedAtMs);
        n++;
      }
      if (n > 0) this.assignmentsByWindow[spec.name] = (this.assignmentsByWindow[spec.name] ?? 0) + n;
      assigned += n;
    }
    this.assignments += assigned;
    if (beyond.length > 0 || stateLimit.length > 0) this.rejectedEvents++;
    return { assigned, beyondWindows: beyond, lateAcceptedWindows: lateAccepted, stateLimitWindows: stateLimit, latenessMs: Number.isFinite(watermark) ? watermark - e.occurredAtMs : null };
  }

  /** Fire every window with end <= watermark, then evict every window with end + lateness <= watermark. */
  advance(watermark: number): AdvanceResult {
    const fired: SnapshotRow[] = [];
    const evicted: SnapshotRow[] = [];
    if (watermark === Number.NEGATIVE_INFINITY) return { fired, evicted };
    for (const e of this.state.endingBy(watermark)) {
      if (e.fired) continue;
      e.fired = true;
      this.firedByWindow[e.key.window] = (this.firedByWindow[e.key.window] ?? 0) + 1;
      this.openByWindow.set(e.key.window, (this.openByWindow.get(e.key.window) ?? 1) - 1);
      fired.push(toRow(e, this.partition));
    }
    const toEvict = [...this.state.endingBy(watermark - this.allowedLatenessMs)];
    for (const e of toEvict) {
      evicted.push(toRow(e, this.partition));
      this.state.delete(e.id);
      this.evictedByWindow[e.key.window] = (this.evictedByWindow[e.key.window] ?? 0) + 1;
    }
    return { fired, evicted };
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

  stats(): StateStats & { events: number; assignments: number; rejectedEvents: number; openByWindow: Record<string, number> } {
    return { ...this.state.stats(), events: this.events, assignments: this.assignments, rejectedEvents: this.rejectedEvents, openByWindow: Object.fromEntries(this.openByWindow) };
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
