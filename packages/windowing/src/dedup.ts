// Event dedup of ONE source partition (S4-F6, dedup option 4: protect the aggregates).
//
// Duplicates can sit IN the topic (a DLQ replay, a producer retry before idempotence, a client re-send that got a new
// offset). A replay of the log is a different problem (rebuilt state, step 7); this guards against the same event
// being merged twice. A duplicate always lands on the same partition (the key is the tenant or the event id), so a
// per-partition index is complete.
//
// BOUNDED HORIZON. An event at occurred_at t only touches windows with start <= t < end, so end <= t + maxSize. Once
//     t + maxSize + L <= W      (L the allowed lateness, W the watermark)
// every window it could touch has been evicted: a copy arriving later is late beyond the policy in ALL its windows and
// goes to the side output whatever the index says. So the id can be forgotten exactly then, and the index is bounded
// by the same horizon as the window state. Such a copy is flagged possible_duplicate in the side output: nobody can
// tell any more whether the event was counted.
//
// The purge runs on the watermark (deterministic: the same input gives the same decisions on every run).
//
// BOUNDED SIZE (Stage 7 step 6b). The horizon bounds the index by events per horizon, which grows with the rate: a
// processor catching up a 240 000-event backlog ran out of heap (~600 B an id). `maxIds` caps it: past the cap the
// OLDEST ids are forgotten and `floor` rises to their occurred_at. An event at or before the floor may be a copy of a
// forgotten id, so it is treated like one past the horizon (refused, possible_duplicate): never counted twice. The
// effective horizon shrinks under load and is the configured one otherwise. Deterministic too (input order only).

/** Min-heap of (occurredAt, key): the next ids to forget. */
class Heap {
  private readonly a: [number, string][] = [];
  get size() {
    return this.a.length;
  }
  peek() {
    return this.a[0];
  }
  push(x: [number, string]) {
    const a = this.a;
    a.push(x);
    let i = a.length - 1;
    while (i > 0) {
      const p = (i - 1) >> 1;
      if (a[p][0] <= a[i][0]) break;
      [a[p], a[i]] = [a[i], a[p]];
      i = p;
    }
  }
  pop() {
    const a = this.a;
    const top = a[0];
    const last = a.pop()!;
    if (a.length > 0) {
      a[0] = last;
      let i = 0;
      for (;;) {
        const l = 2 * i + 1;
        const r = l + 1;
        let m = i;
        if (l < a.length && a[l][0] < a[m][0]) m = l;
        if (r < a.length && a[r][0] < a[m][0]) m = r;
        if (m === i) break;
        [a[m], a[i]] = [a[i], a[m]];
        i = m;
      }
    }
    return top;
  }
  clear() {
    this.a.length = 0;
  }
}

const idOf = (tenantId: string, eventId: string) => `${tenantId}\u0000${eventId}`;

export class DedupIndex {
  /** tenant|event_id -> occurred_at of the first copy. */
  private readonly seen = new Map<string, number>();
  private readonly heap = new Heap();
  duplicates = 0;
  purged = 0;
  /** ids forgotten because of maxIds (not the horizon) */
  evicted = 0;
  /** the newest occurred_at forgotten because of maxIds: an event at or before it can no longer be checked */
  floor = Number.NEGATIVE_INFINITY;

  /** horizonMs = largest window size + allowed lateness (or shorter, PROCESSOR_DEDUP_HORIZON_MS); maxIds = the cap. */
  constructor(readonly horizonMs: number, readonly maxIds = Number.POSITIVE_INFINITY) {
    if (!(horizonMs >= 0)) throw new Error('dedup horizon must be >= 0');
    if (!(maxIds >= 1)) throw new Error('dedup max ids must be >= 1');
  }

  get size() {
    return this.seen.size;
  }

  /** True when an event at t can no longer be checked: every window it could touch is evicted. */
  beyondHorizon(occurredAtMs: number, watermark: number) {
    return occurredAtMs + this.horizonMs <= watermark || occurredAtMs <= this.floor;
  }

  has(tenantId: string, eventId: string) {
    return this.seen.has(idOf(tenantId, eventId));
  }

  /** Remember an event (its first copy). Ids beyond the horizon are not kept (they would be purged at once). */
  add(tenantId: string, eventId: string, occurredAtMs: number, watermark: number) {
    if (this.beyondHorizon(occurredAtMs, watermark)) return;
    const k = idOf(tenantId, eventId);
    if (this.seen.has(k)) return;
    this.seen.set(k, occurredAtMs);
    this.heap.push([occurredAtMs, k]);
    this.trim();
  }

  /** Over maxIds: forget the oldest, raising the floor. */
  private trim() {
    while (this.seen.size > this.maxIds && this.heap.size > 0) {
      const [t, k] = this.heap.pop()!;
      if (this.seen.delete(k)) {
        this.evicted++;
        if (t > this.floor) this.floor = t;
      }
    }
  }

  /** Forget every id with occurred_at + horizon <= watermark. Returns how many. */
  purge(watermark: number): number {
    let n = 0;
    while (this.heap.size > 0 && this.heap.peek()![0] + this.horizonMs <= watermark) {
      const [, k] = this.heap.pop()!;
      if (this.seen.delete(k)) n++;
    }
    this.purged += n;
    return n;
  }

  clear() {
    this.seen.clear();
    this.heap.clear();
    this.floor = Number.NEGATIVE_INFINITY;
  }

  /** Checkpoint form (S4-F5): [tenant\0event_id, occurred_at] of every remembered id, plus the counters. */
  toSnapshot(): DedupSnapshot {
    return { ids: [...this.seen], duplicates: this.duplicates, purged: this.purged, ...(Number.isFinite(this.floor) ? { floor: this.floor } : {}) };
  }

  load(s: DedupSnapshot) {
    this.clear();
    for (const [k, t] of s.ids) {
      this.seen.set(k, t);
      this.heap.push([t, k]);
    }
    this.duplicates = s.duplicates;
    this.purged = s.purged;
    if (typeof s.floor === 'number' && s.floor > this.floor) this.floor = s.floor;
    this.trim(); // a checkpoint written with a larger cap
  }
}

export interface DedupSnapshot {
  ids: [string, number][];
  duplicates: number;
  purged: number;
  /** step 6b: the floor of a capped index (absent: none) */
  floor?: number;
}
