// Is this node still hearing every config.changed? Probed every CFG_INVAL_PROBE_MS: caught up = the consumer has an
// assignment and its position is at the high watermark of every partition. Missed messages cannot be replayed (the
// group starts at "latest" and never commits), so after a gap the only safe move is to drop L1 (L2 is invalidated by
// the other nodes, and its version guard keeps old loads out).
//
//   first caught-up probe after start   -> flush (closes the window between the start and the group assignment)
//   caught up after > maxGapMs without  -> flush
export type GapDecision = 'none' | 'ready' | 'gap';

export class GapTracker {
  private ready = false;
  private lastCaughtUp: number;
  private readonly positions = new Map<number, bigint>();

  constructor(private readonly maxGapMs: number, now: number) {
    this.lastCaughtUp = now;
  }

  /** Where consumption starts (the high watermarks at start: the group reads from "latest"). */
  start(highs: { partition: number; high: string }[]) {
    for (const h of highs) this.positions.set(h.partition, BigInt(h.high));
  }

  consumed(partition: number, offset: string) {
    const next = BigInt(offset) + 1n;
    if (next > (this.positions.get(partition) ?? -1n)) this.positions.set(partition, next);
  }

  isCaughtUp(assigned: boolean, highs: { partition: number; high: string }[]): boolean {
    return assigned && highs.every((h) => (this.positions.get(h.partition) ?? 0n) >= BigInt(h.high));
  }

  /** One probe. `caughtUp` = isCaughtUp(...) or false when the broker could not be asked. */
  probe(caughtUp: boolean, now: number): GapDecision {
    if (!caughtUp) return 'none';
    let d: GapDecision = 'none';
    if (!this.ready) {
      this.ready = true;
      d = 'ready';
    } else if (now - this.lastCaughtUp > this.maxGapMs) d = 'gap';
    this.lastCaughtUp = now;
    return d;
  }

  get lastCaughtUpAt() {
    return this.lastCaughtUp;
  }
  get isReady() {
    return this.ready;
  }
  positionsSnapshot(): Record<number, string> {
    return Object.fromEntries([...this.positions].map(([p, o]) => [p, o.toString()]));
  }
}
