// Watermarks (S4-F3). Pure: the wall clock and "is this partition caught up" are inputs, so every rule is unit-tested.
//
//   partition watermark   maxEventTs(p) - OUT_OF_ORDERNESS_MS   ("event time has reached T in this partition: events
//                         at or below T are not expected any more"). -Infinity until the partition had an event.
//   global watermark      the MINIMUM over the active partitions, never going back (max(previous, computed)).
//                         The minimum, because a window covers events from every partition: it may only close when
//                         EVERY partition has moved past its end.
//   idle                  a partition with no event for IDLE_TIMEOUT_MS (wall clock) AND caught up (nothing left to
//                         read: the silence is real, not slowness) is left out of the minimum. Otherwise one quiet
//                         partition holds every window open forever (W4). A partition that becomes active again
//                         rejoins the minimum, but cannot pull the global watermark back: its old events may now be
//                         late (counted as late_after_idle).
//   all idle              the watermark stays where it is (default), or with IDLE_ADVANCE=processing-time moves on
//                         wall clock - OUT_OF_ORDERNESS_MS (windows close without traffic, at the price of declaring
//                         late whatever a slow producer still sends).
//
// Step 4 tracks the partitions this process owns. Step 7 adds the other instances' partitions (their watermarks are
// read from processor_checkpoint), so the minimum covers the whole topic in a multi-instance group.

export const IDLE_ADVANCE_MODES = ['off', 'processing-time'] as const;
export type IdleAdvance = (typeof IDLE_ADVANCE_MODES)[number];

export interface WatermarkOptions {
  outOfOrdernessMs: number;
  idleTimeoutMs: number;
  /** false: a silent partition is never idle (W4: shows the freeze). */
  idleDetection: boolean;
  idleAdvance: IdleAdvance;
}

export const DEFAULT_WATERMARK_OPTIONS: WatermarkOptions = { outOfOrdernessMs: 10_000, idleTimeoutMs: 30_000, idleDetection: true, idleAdvance: 'off' };

export interface PartitionClock {
  partition: number;
  /** Highest occurred_at seen (ms), -Infinity before the first event. */
  maxEventTs: number;
  /** Wall-clock ms of the last event (or of the assignment, before any). */
  lastEventWallMs: number;
  /** Nothing left to read right now (position >= log end). */
  caughtUp: boolean;
  /** Excluded from the minimum at the last compute(). */
  idle: boolean;
}

export interface WatermarkSnapshot {
  global: number;
  partitions: (PartitionClock & { watermark: number })[];
}

export class WatermarkTracker {
  private readonly clocks = new Map<number, PartitionClock>();
  private globalWm = Number.NEGATIVE_INFINITY;

  constructor(readonly opts: WatermarkOptions = DEFAULT_WATERMARK_OPTIONS) {
    if (opts.outOfOrdernessMs < 0 || opts.idleTimeoutMs < 0) throw new Error('watermark options must not be negative');
  }

  get global(): number {
    return this.globalWm;
  }

  /** A partition joins (assignment). It holds the watermark at -Infinity until its first event or until it is idle. */
  add(partition: number, nowMs: number) {
    this.clocks.set(partition, { partition, maxEventTs: Number.NEGATIVE_INFINITY, lastEventWallMs: nowMs, caughtUp: false, idle: false });
  }

  remove(partition: number) {
    this.clocks.delete(partition);
  }

  has(partition: number) {
    return this.clocks.has(partition);
  }

  /**
   * An event of `partition` with event time ts. Returns true when the partition was idle until now (its events may be
   * late because the others moved on without it).
   */
  observe(partition: number, ts: number, nowMs: number): boolean {
    const c = this.clocks.get(partition);
    if (!c) throw new Error(`partition ${partition} is not tracked`);
    const wasIdle = c.idle;
    if (ts > c.maxEventTs) c.maxEventTs = ts;
    c.lastEventWallMs = nowMs;
    c.idle = false;
    return wasIdle;
  }

  setCaughtUp(partition: number, caughtUp: boolean) {
    const c = this.clocks.get(partition);
    if (c) c.caughtUp = caughtUp;
  }

  partitionWatermark(partition: number): number {
    const c = this.clocks.get(partition);
    return c ? c.maxEventTs - this.opts.outOfOrdernessMs : Number.NEGATIVE_INFINITY;
  }

  /** Recompute idleness and the global watermark at wall-clock time nowMs. Monotonic. */
  compute(nowMs: number): number {
    let min = Number.POSITIVE_INFINITY;
    let active = 0;
    for (const c of this.clocks.values()) {
      c.idle = this.opts.idleDetection && c.caughtUp && nowMs - c.lastEventWallMs >= this.opts.idleTimeoutMs;
      if (c.idle) continue;
      active++;
      const wm = c.maxEventTs - this.opts.outOfOrdernessMs;
      if (wm < min) min = wm;
    }
    let candidate: number;
    if (active > 0) candidate = min;
    else if (this.clocks.size > 0 && this.opts.idleAdvance === 'processing-time') candidate = nowMs - this.opts.outOfOrdernessMs;
    else candidate = this.globalWm; // every partition idle (or none tracked): hold
    if (candidate > this.globalWm) this.globalWm = candidate;
    return this.globalWm;
  }

  snapshot(): WatermarkSnapshot {
    return {
      global: this.globalWm,
      partitions: [...this.clocks.values()].sort((a, b) => a.partition - b.partition).map((c) => ({ ...c, watermark: c.maxEventTs - this.opts.outOfOrdernessMs })),
    };
  }
}
