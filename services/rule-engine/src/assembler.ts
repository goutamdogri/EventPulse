// S5-F7 (step 8b): tenant windows assembled from aggregates.out.
//
// One tenant window (tenant, type, window spec, window_start) arrives as one sub-aggregate per events.raw source
// partition (src_partition is in the Kafka key, so the pieces are on different aggregates.out partitions). Each
// piece comes in several versions (early, final, late_update); the highest version wins (the Avro doc: consumers
// REPLACE by (key, version), never add). Pure: no I/O.
//
// S6-F7 (step 7b): with a salted (hot) tenant one window has up to K live partials (one per bucket partition); the
// merge is the same sum over src_partition. Completeness needs nothing extra: the evaluation watermark is the minimum
// over EVERY aggregates.out partition, and the processor stamps the GLOBAL watermark (minimum over every events.raw
// partition), so a window closes only after every partition a tenant's buckets map to has passed it. retire() reports,
// per retired window, how many partials it had and how far apart their first finals were (ep_agg_partials_per_window,
// ep_agg_merge_lag_seconds).
//
// Low water: for every aggregates.out partition, the smallest offset any OPEN window still needs. Offsets are saved
// only up to there, so after a crash the engine re-reads exactly what it has not evaluated yet.
import type { WindowTotals } from '@eventpulse/rules';
import { combine } from '@eventpulse/rules';

/** The aggregates.out-value record (schemas/aggregates/v1.avsc), as decoded. */
export interface AggregateRecord {
  tenant_id: string;
  type: string;
  window: string;
  window_start: number;
  window_end: number;
  src_partition: number;
  cnt: number;
  value_cnt: number;
  sum_value: number;
  min_value: number | null;
  max_value: number | null;
  max_received_at: number | null;
  contributions: number;
  version: number;
  is_final: boolean;
  kind: string;
  watermark_ms: number | null;
  emitted_at: number;
  processor_id: string;
}

/** tenant | type | window: the series a rule watches. */
export const seriesKey = (tenant: string, type: string, window: string) => `${tenant}\u0000${type}\u0000${window}`;

/** The tenant of a series key (step 6c: which instance owns it). */
export const tenantOfSeries = (series: string) => series.slice(0, series.indexOf('\u0000'));

interface OpenWindow {
  start: number;
  end: number;
  /** src_partition -> the highest version seen */
  subs: Map<number, AggregateRecord>;
  /** aggregates.out partition -> the smallest offset that contributed to this window */
  minOffset: Map<number, bigint>;
  /** src_partition -> emitted_at of its first is_final version (step 7b: merge lag) */
  finalAt: Map<number, number>;
}

/** One retired window, for the partial / merge metrics (step 7b). */
export interface RetiredWindow {
  series: string;
  start: number;
  /** src_partitions that delivered a partial */
  partials: number;
  /** last first-final minus first first-final (ms); null when fewer than one partial went final */
  mergeLagMs: number | null;
}

export type AddOutcome = 'added' | 'replaced' | 'stale' | 'late' | 'full';

export class Assembler {
  /** series -> window_start -> window */
  private readonly series = new Map<string, Map<number, OpenWindow>>();
  /** series -> the latest window_start already retired (evaluated): anything at or before it is a late update */
  private readonly retiredUpTo = new Map<string, number>();
  /** step 6c: series -> the aggregates.out partitions it was read from (to forget a series when they are revoked) */
  private readonly seriesParts = new Map<string, Set<number>>();
  private open = 0;

  constructor(readonly maxOpenWindows = 100_000) {}

  get openWindows(): number {
    return this.open;
  }

  add(r: AggregateRecord, kafkaPartition: number, offset: bigint): AddOutcome {
    const sk = seriesKey(r.tenant_id, r.type, r.window);
    let parts = this.seriesParts.get(sk);
    if (!parts) this.seriesParts.set(sk, (parts = new Set()));
    parts.add(kafkaPartition);
    const retired = this.retiredUpTo.get(sk);
    if (retired !== undefined && r.window_start <= retired) return 'late';
    let byStart = this.series.get(sk);
    let w = byStart?.get(r.window_start);
    if (!w) {
      if (this.open >= this.maxOpenWindows) return 'full';
      w = { start: r.window_start, end: r.window_end, subs: new Map(), minOffset: new Map(), finalAt: new Map() };
      if (!byStart) {
        byStart = new Map();
        this.series.set(sk, byStart);
      }
      byStart.set(r.window_start, w);
      this.open++;
    }
    const m = w.minOffset.get(kafkaPartition);
    if (m === undefined || offset < m) w.minOffset.set(kafkaPartition, offset);
    if (r.is_final && !w.finalAt.has(r.src_partition)) w.finalAt.set(r.src_partition, r.emitted_at);
    const cur = w.subs.get(r.src_partition);
    if (cur && cur.version >= r.version) return 'stale';
    w.subs.set(r.src_partition, r);
    return cur ? 'replaced' : 'added';
  }

  /** The combined totals of a window, or null if nothing of it arrived (the caller uses the empty window). */
  totals(series: string, start: number): WindowTotals | null {
    const w = this.series.get(series)?.get(start);
    return w ? combine(w.subs.values()) : null;
  }

  /** Assembled windows of a series with start <= upTo: re-read after a replay / restart, already evaluated. */
  countUpTo(series: string, upTo: number): number {
    let n = 0;
    for (const s of this.series.get(series)?.keys() ?? []) if (s <= upTo) n++;
    return n;
  }

  /** The earliest assembled window of a series with start <= upTo (a rule without a cursor starts there). */
  earliest(series: string, upTo: number): number | null {
    let min: number | null = null;
    for (const s of this.series.get(series)?.keys() ?? []) if (s <= upTo && (min === null || s < min)) min = s;
    return min;
  }

  /**
   * Drop every window of every series the caller says is closed, and remember them as evaluated (a later version of
   * one is a late update). Returns how many were dropped.
   */
  retire(isClosed: (series: string, start: number, end: number) => boolean, onRetired?: (w: RetiredWindow) => void): number {
    let n = 0;
    for (const [sk, byStart] of this.series) {
      for (const [start, w] of byStart) {
        if (!isClosed(sk, start, w.end)) continue;
        if (onRetired) {
          const at = [...w.finalAt.values()];
          onRetired({ series: sk, start, partials: w.subs.size, mergeLagMs: at.length ? Math.max(...at) - Math.min(...at) : null });
        }
        byStart.delete(start);
        this.open--;
        n++;
        if ((this.retiredUpTo.get(sk) ?? -Infinity) < start) this.retiredUpTo.set(sk, start);
      }
      if (byStart.size === 0) this.series.delete(sk);
    }
    return n;
  }

  /**
   * lowWater as it will be once the windows matching isClosed are retired (S6-F5 step 5c: the offsets are written in
   * the same transaction as the tick's effects, i.e. before the in-memory retire).
   */
  lowWaterAfter(kafkaPartition: number, isClosed: (series: string, start: number, end: number) => boolean): bigint | null {
    let min: bigint | null = null;
    for (const [sk, byStart] of this.series) {
      for (const [start, w] of byStart) {
        if (isClosed(sk, start, w.end)) continue;
        const o = w.minOffset.get(kafkaPartition);
        if (o !== undefined && (min === null || o < min)) min = o;
      }
    }
    return min;
  }

  /**
   * Step 6c: partitions revoked from this instance: forget every series read from one of them (its open windows and
   * its retired marker: a later owner re-reads them from the saved offsets). Returns the windows dropped.
   */
  dropPartitions(partitions: Iterable<number>): number {
    const gone = new Set(partitions);
    let n = 0;
    for (const [sk, parts] of this.seriesParts) {
      if (![...parts].some((p) => gone.has(p))) continue;
      const byStart = this.series.get(sk);
      if (byStart) {
        n += byStart.size;
        this.open -= byStart.size;
        this.series.delete(sk);
      }
      this.retiredUpTo.delete(sk);
      this.seriesParts.delete(sk);
    }
    return n;
  }

  /** The smallest offset an open window still needs on this partition; null = none (everything read is done). */
  lowWater(kafkaPartition: number): bigint | null {
    let min: bigint | null = null;
    for (const byStart of this.series.values()) {
      for (const w of byStart.values()) {
        const o = w.minOffset.get(kafkaPartition);
        if (o !== undefined && (min === null || o < min)) min = o;
      }
    }
    return min;
  }
}

/**
 * The evaluation watermark: the minimum over aggregates.out partitions of the latest watermark_ms seen on each.
 * A partition that has not delivered anything blocks it (its records may be about to arrive), unless it was empty
 * when assigned or has been silent for idleMs: then it is ignored. Monotonic: it never goes back.
 */
export class EvalWatermark {
  private readonly parts = new Map<number, { wm: number | null; lastSeenAt: number; empty: boolean }>();
  private current: number | null = null;

  constructor(readonly idleMs: number) {}

  /**
   * On assignment. `empty`: nothing to read on this partition right now (start offset = high watermark). Step 6c: a
   * partition that already delivered (the client hands over the first batches before the assign callback finishes)
   * keeps what it saw.
   */
  assign(p: number, now: number, empty: boolean): void {
    if (this.parts.has(p)) return;
    this.parts.set(p, { wm: null, lastSeenAt: now, empty });
  }

  revoke(p: number): void {
    this.parts.delete(p);
  }

  seen(p: number, wm: number | null, now: number): void {
    const s = this.parts.get(p) ?? { wm: null, lastSeenAt: now, empty: false };
    s.lastSeenAt = now;
    s.empty = false;
    if (wm !== null && (s.wm === null || wm > s.wm)) s.wm = wm;
    this.parts.set(p, s);
  }

  /**
   * Step 6c: partitions were gained (a rebalance). The new ones may be far behind the ones already owned: the
   * watermark is computed again from scratch (it may go back; the rules' own cursors never do), so a gained
   * partition's windows are not closed before its records are read.
   */
  rewind(): void {
    this.current = null;
  }

  /**
   * Recompute; null until every non-idle partition has a watermark. `only` (step 6c): the owned partitions (a batch
   * delivered before its assignment completed is remembered, but does not move the watermark yet).
   */
  value(now: number, only?: ReadonlySet<number>): number | null {
    let min: number | null = null;
    let any = false;
    for (const [p, s] of this.parts) {
      if (only && !only.has(p)) continue;
      const idle = s.empty || now - s.lastSeenAt >= this.idleMs;
      if (idle && s.wm === null) continue; // never delivered and idle / empty: ignore
      if (s.wm === null) return this.current; // may be about to deliver: hold
      if (idle) continue; // silent for idleMs: ignore its (old) watermark
      any = true;
      if (min === null || s.wm < min) min = s.wm;
    }
    if (any && min !== null && (this.current === null || min > this.current)) this.current = min;
    return this.current;
  }

  snapshot(now: number): Record<string, { watermark_ms: number | null; idle: boolean }> {
    const out: Record<string, { watermark_ms: number | null; idle: boolean }> = {};
    for (const [p, s] of this.parts) out[p] = { watermark_ms: s.wm, idle: s.empty || now - s.lastSeenAt >= this.idleMs };
    return out;
  }
}
