// The windowing engine of ONE source partition (S4-F2): assigns each event to its windows (every configured spec)
// and merges it into the keyed state. Pure: no Kafka, no clock, so the golden and property tests run it in process
// exactly as the processor does.
//
// Step 3 only accumulates. Step 4 adds the watermark (fire, keep for the allowed lateness, evict, late side output),
// step 5 the emission, step 6 the event dedup.

import { addEvent, aggOut } from './aggregate.js';
import type { AggOut } from './aggregate.js';
import { PartitionState } from './state.js';
import type { StateStats } from './state.js';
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
  /** Window specs whose NEW window could not be created because the state is full (maxKeys). */
  rejectedWindows: string[];
}

export interface SnapshotRow extends AggOut {
  tenantId: string;
  type: string;
  window: string;
  windowStart: number;
  windowEnd: number;
  srcPartition: number;
}

export interface SnapshotFilter {
  tenantId?: string;
  type?: string;
  window?: string;
}

export class WindowEngine {
  readonly state: PartitionState;
  readonly specs: readonly WindowSpec[];
  events = 0;
  assignments = 0;
  rejectedEvents = 0;
  /** Assignments per window spec name (monotonic counters, for metrics). */
  readonly assignmentsByWindow: Record<string, number> = {};

  constructor(
    readonly partition: number,
    specs: readonly WindowSpec[],
    maxKeys = Number.POSITIVE_INFINITY,
  ) {
    this.specs = specs.map(validateSpec);
    this.state = new PartitionState(partition, maxKeys);
  }

  onEvent(e: EngineEvent): EventResult {
    this.events++;
    let assigned = 0;
    const rejectedWindows: string[] = [];
    for (const spec of this.specs) {
      let n = 0;
      for (const start of assignWindows(e.occurredAtMs, spec)) {
        const entry = this.state.upsert({ tenantId: e.tenantId, type: e.type, window: spec.name, windowStart: start }, start + spec.sizeMs);
        if (!entry) {
          if (!rejectedWindows.includes(spec.name)) rejectedWindows.push(spec.name);
          continue;
        }
        addEvent(entry.agg, e.value, e.hasValue, e.receivedAtMs);
        n++;
      }
      if (n > 0) this.assignmentsByWindow[spec.name] = (this.assignmentsByWindow[spec.name] ?? 0) + n;
      assigned += n;
    }
    this.assignments += assigned;
    if (rejectedWindows.length > 0) this.rejectedEvents++;
    return { assigned, rejectedWindows };
  }

  /** Read-only copy of the state (sorted: tenant, type, window, start), optionally filtered. */
  snapshot(f: SnapshotFilter = {}): SnapshotRow[] {
    const out: SnapshotRow[] = [];
    for (const e of this.state.values()) {
      if (f.tenantId !== undefined && e.key.tenantId !== f.tenantId) continue;
      if (f.type !== undefined && e.key.type !== f.type) continue;
      if (f.window !== undefined && e.key.window !== f.window) continue;
      out.push({ tenantId: e.key.tenantId, type: e.key.type, window: e.key.window, windowStart: e.key.windowStart, windowEnd: e.end, srcPartition: this.partition, ...aggOut(e.agg) });
    }
    return out.sort(compareRows);
  }

  stats(): StateStats & { events: number; assignments: number; rejectedEvents: number } {
    return { ...this.state.stats(), events: this.events, assignments: this.assignments, rejectedEvents: this.rejectedEvents };
  }
}

function compareRows(a: SnapshotRow, b: SnapshotRow): number {
  return a.tenantId < b.tenantId ? -1 : a.tenantId > b.tenantId ? 1 : a.type < b.type ? -1 : a.type > b.type ? 1 : a.window < b.window ? -1 : a.window > b.window ? 1 : a.windowStart - b.windowStart || a.srcPartition - b.srcPartition;
}

/**
 * Combine the per-partition rows of the same (tenant, type, window, start) into one row (what a reader does with
 * Path B's per-partition output: sum the counts and sums, min of mins, max of maxes). srcPartition becomes -1.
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
  }
  return [...m.values()].sort(compareRows);
}
