// S5-F8 (step 9c): offsets are committed IN ORDER per partition, although actions of one partition are delivered
// concurrently (up to the caps) and finish in any order: the committable offset is the one after the longest prefix
// of taken offsets that are all done (delivered, failed over to a tier / the DLQ, deferred or skipped). A crash
// re-delivers everything after it; action_log makes those duplicates harmless.
export class CommitTracker {
  /** "topic|partition" -> offsets taken, ascending, with done flags */
  private readonly parts = new Map<string, { offsets: bigint[]; done: Set<bigint>; committed: bigint | null }>();

  private part(topic: string, partition: number) {
    const k = `${topic}|${partition}`;
    let p = this.parts.get(k);
    if (!p) {
      p = { offsets: [], done: new Set(), committed: null };
      this.parts.set(k, p);
    }
    return p;
  }

  /** false = this offset is in flight or committed already (a re-delivery): do not process it again. */
  take(topic: string, partition: number, offset: bigint): boolean {
    const p = this.part(topic, partition);
    // re-delivered after a seek: already taken (still in the list), or already done and committed
    if (p.offsets.length > 0 && offset <= p.offsets[p.offsets.length - 1]) return false;
    if (p.committed !== null && offset < p.committed) return false;
    p.offsets.push(offset);
    return true;
  }

  /** Mark done; returns the next offset to commit if the done prefix grew, else null. */
  done(topic: string, partition: number, offset: bigint): bigint | null {
    const p = this.part(topic, partition);
    p.done.add(offset);
    let last: bigint | null = null;
    while (p.offsets.length > 0 && p.done.has(p.offsets[0])) {
      last = p.offsets.shift()!;
      p.done.delete(last);
    }
    if (last === null) return null;
    p.committed = last + 1n;
    return p.committed;
  }

  /** Revoked partition: forget it (whatever was not committed is re-delivered to the next owner). */
  drop(topic: string, partition: number): void {
    this.parts.delete(`${topic}|${partition}`);
  }

  pending(): number {
    let n = 0;
    for (const p of this.parts.values()) n += p.offsets.length;
    return n;
  }
}
