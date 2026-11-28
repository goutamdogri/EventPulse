// Emission (S4-F4): what the processor publishes about a window, and when.
//
// VERSION (deterministic, monotonic per window key):
//     version = 2 * contributions + (fired ? 1 : 0)
//   early updates (window open)        2n          even
//   final (the window fired)           2n + 1      odd: above every early version at the same count
//   late update (one more late event)  2(n+1) + 1  above the previous final
// The same events always give the same version AND the same content, so a replay after a crash re-emits identical
// records: two records with one version never disagree (the replacing sink of step 6 relies on it).
//
// KINDS AND TRIGGERS (the engine decides; the processor only throttles the early ones):
//   early        a dirty window that has not fired: built on the early tick (EARLY_EMIT_INTERVAL_MS), so many events
//                in one interval give ONE record per window (coalescing). Off with EARLY_EMIT=false.
//   final        built AT THE MOMENT the window fires (a snapshot), whatever the throttle says. Built then, not at the
//                next collection, so its content never depends on which later events happen to share its batch: the
//                finals are the same on every run over the same input (step 5 determinism test).
//   late_update  a fired window changed by a late event within the allowed lateness: is_final stays true. Coalesced
//                like early records (several late events between two collections give one record), so the SET of late
//                updates may differ between runs; the LAST record of every window does not.
//
// PENDING: built records wait until the producer acknowledges them. Early / late-update records: one per window, a
// newer one replaces an older unacked one. Finals: their own slot, never replaced, so every window emits exactly one
// final. Records are listed in version order, so per window they are published in increasing version. Pending
// records are NOT window state: an entry evicted while its record is unacked keeps the record until the ack (step 7
// checkpoints the pending records).

import { aggOut } from './aggregate.js';
import type { AggOut } from './aggregate.js';
import type { WindowEntry } from './state.js';

export const EMIT_KINDS = ['early', 'final', 'late_update'] as const;
export type EmitKind = (typeof EMIT_KINDS)[number];

export const versionOf = (contributions: number, fired: boolean) => 2 * contributions + (fired ? 1 : 0);

/** One emitted aggregate: a window's sub-aggregate from one source partition, at one version. */
export interface AggregateRecord extends AggOut {
  /** keyString(key, srcPartition): the Kafka key of aggregates.out. */
  id: string;
  tenantId: string;
  type: string;
  window: string;
  windowStart: number;
  windowEnd: number;
  srcPartition: number;
  version: number;
  isFinal: boolean;
  kind: EmitKind;
  /** The watermark when the record was built (how settled the number is). */
  watermarkMs: number | null;
  /** Wall-clock ms when the window became dirty (for the emit latency metric). */
  dirtySince: number;
}

export function buildRecord(e: WindowEntry, partition: number, watermark: number): AggregateRecord {
  const kind: EmitKind = !e.fired ? 'early' : e.finalBuilt ? 'late_update' : 'final';
  return {
    id: e.id,
    tenantId: e.key.tenantId,
    type: e.key.type,
    window: e.key.window,
    windowStart: e.key.windowStart,
    windowEnd: e.end,
    srcPartition: partition,
    ...aggOut(e.agg),
    version: versionOf(e.agg.contributions, e.fired),
    isFinal: e.fired,
    kind,
    watermarkMs: Number.isFinite(watermark) ? watermark : null,
    dirtySince: e.dirtySince,
  };
}

export interface PendingSnapshot {
  finals: AggregateRecord[];
  updates: AggregateRecord[];
  superseded: number;
}

/** Built, not yet acknowledged records: the final of a window in its own slot, plus its newest early / late update. */
export class PendingEmissions {
  private readonly updates = new Map<string, AggregateRecord>();
  private readonly finals = new Map<string, AggregateRecord>();
  /** Early / late-update records that replaced an unacked older one (coalesced). */
  superseded = 0;

  get size() {
    return this.updates.size + this.finals.size;
  }

  put(r: AggregateRecord) {
    if (r.kind === 'final') {
      this.finals.set(r.id, r);
      const u = this.updates.get(r.id);
      if (u && u.version < r.version) this.updates.delete(r.id); // an unsent early record the final makes obsolete
      return;
    }
    const old = this.updates.get(r.id);
    if (old) {
      if (old.version >= r.version) return; // never go back (cannot happen with monotonic versions; defensive)
      this.superseded++;
    }
    this.updates.set(r.id, r);
  }

  /** Records to send, in version order (so a window's records are published in increasing version). */
  list(limit = Number.POSITIVE_INFINITY): AggregateRecord[] {
    const all = [...this.finals.values(), ...this.updates.values()].sort((a, b) => a.version - b.version);
    return Number.isFinite(limit) ? all.slice(0, limit) : all;
  }

  /** Acknowledged: drop each record unless a NEWER one of its window (same slot) was built meanwhile. */
  ack(sent: readonly AggregateRecord[]) {
    for (const r of sent) {
      const slot = r.kind === 'final' ? this.finals : this.updates;
      const cur = slot.get(r.id);
      if (cur && cur.version === r.version) slot.delete(r.id);
    }
  }

  values(): AggregateRecord[] {
    return this.list();
  }

  /** Checkpoint form (S4-F5): both slots and the coalescing counter. */
  toSnapshot(): PendingSnapshot {
    return { finals: [...this.finals.values()], updates: [...this.updates.values()], superseded: this.superseded };
  }

  load(s: PendingSnapshot) {
    this.clear();
    for (const r of s.finals) this.finals.set(r.id, r);
    for (const r of s.updates) this.updates.set(r.id, r);
    this.superseded = s.superseded;
  }

  clear() {
    this.updates.clear();
    this.finals.clear();
  }
}
