// Keyed window state of ONE source partition (S4-F2). Pure, in memory.
//
//   entries   keyString(key, partition) -> WindowEntry (the key, the window end, the aggregate)
//   byEnd     window end (ms) -> keys ending then, plus the sorted list of distinct ends: step 4 fires every window
//             with end <= watermark and evicts every window with end + lateness <= watermark by walking this index from
//             the smallest end, without scanning all entries. Distinct ends are few (one per window spec and slide),
//             so a sorted array with binary insertion is enough.
//   maxKeys   safety bound (PROCESSOR_MAX_KEYS_PER_PARTITION): a NEW key beyond it is refused (upsert returns null);
//             existing keys are always updated. Unbounded key cardinality would otherwise mean unbounded memory (W5).

import { emptyAgg } from './aggregate.js';
import type { Agg } from './aggregate.js';
import { keyString } from './key.js';
import type { WindowKey } from './key.js';

export interface WindowEntry {
  key: WindowKey;
  id: string;
  /** windowStart + size: the window covers [start, end). */
  end: number;
  agg: Agg;
  /** The watermark passed `end` (step 4): the window's result is final unless a late event (within lateness) updates it. */
  fired: boolean;
  /** Changed since its last emission was built (step 5). */
  dirty: boolean;
  /** Wall-clock ms when it last became dirty (emit latency). */
  dirtySince: number;
  /** Version of the last emission built for it (-1: none yet). */
  lastBuiltVersion: number;
  /** A final (is_final) record was built for it: later changes are late updates. */
  finalBuilt: boolean;
}

export interface StateStats {
  entries: number;
  byWindow: Record<string, number>;
  /** Rough heap estimate: key strings (UTF-16) + a fixed per-entry overhead. For trends and W5, not accounting. */
  bytesEstimate: number;
}

/** Approximate per-entry overhead of the Map slot, the entry object, the key object and the Agg (V8, 64-bit). */
const ENTRY_OVERHEAD_BYTES = 360;

export class PartitionState {
  private readonly entries = new Map<string, WindowEntry>();
  private readonly byEnd = new Map<number, Set<string>>();
  private readonly ends: number[] = [];
  private readonly perWindow = new Map<string, number>();
  private keyBytes = 0;

  constructor(
    readonly partition: number,
    readonly maxKeys = Number.POSITIVE_INFINITY,
  ) {}

  get size() {
    return this.entries.size;
  }

  get(id: string): WindowEntry | undefined {
    return this.entries.get(id);
  }

  /**
   * The entry of this window, created if missing. null when it is new and the state is full (maxKeys), unless `force`
   * (a checkpoint restore: the bound applies to new keys, not to state that already existed).
   */
  upsert(key: WindowKey, end: number, force = false): WindowEntry | null {
    const id = keyString(key, this.partition);
    const found = this.entries.get(id);
    if (found) return found;
    if (!force && this.entries.size >= this.maxKeys) return null;
    const e: WindowEntry = { key, id, end, agg: emptyAgg(), fired: false, dirty: false, dirtySince: 0, lastBuiltVersion: -1, finalBuilt: false };
    this.entries.set(id, e);
    let set = this.byEnd.get(end);
    if (!set) {
      set = new Set();
      this.byEnd.set(end, set);
      this.insertEnd(end);
    }
    set.add(id);
    this.perWindow.set(key.window, (this.perWindow.get(key.window) ?? 0) + 1);
    this.keyBytes += id.length * 2;
    return e;
  }

  delete(id: string): boolean {
    const e = this.entries.get(id);
    if (!e) return false;
    this.entries.delete(id);
    const set = this.byEnd.get(e.end)!;
    set.delete(id);
    if (set.size === 0) {
      this.byEnd.delete(e.end);
      this.ends.splice(this.bsearch(e.end), 1);
    }
    this.perWindow.set(e.key.window, this.perWindow.get(e.key.window)! - 1);
    this.keyBytes -= id.length * 2;
    return true;
  }

  /** Entries whose window ends at or before t, smallest end first (step 4: firing and eviction). */
  *endingBy(t: number): Generator<WindowEntry> {
    for (const end of this.ends) {
      if (end > t) return;
      for (const id of [...this.byEnd.get(end)!]) {
        const e = this.entries.get(id);
        if (e) yield e;
      }
    }
  }

  /** Entries whose window ends in (lo, hi], smallest end first: only the ends in that range are visited (binary search). */
  *endingBetween(lo: number, hi: number): Generator<WindowEntry> {
    let i = this.upperBound(lo);
    for (; i < this.ends.length && this.ends[i] <= hi; i++) {
      for (const id of [...this.byEnd.get(this.ends[i])!]) {
        const e = this.entries.get(id);
        if (e) yield e;
      }
    }
  }

  /** Smallest window end held, or undefined. */
  get minEnd(): number | undefined {
    return this.ends[0];
  }

  values(): IterableIterator<WindowEntry> {
    return this.entries.values();
  }

  stats(): StateStats {
    return { entries: this.entries.size, byWindow: Object.fromEntries([...this.perWindow].filter(([, n]) => n > 0)), bytesEstimate: this.keyBytes + this.entries.size * ENTRY_OVERHEAD_BYTES };
  }

  clear() {
    this.entries.clear();
    this.byEnd.clear();
    this.ends.length = 0;
    this.perWindow.clear();
    this.keyBytes = 0;
  }

  private bsearch(x: number): number {
    let lo = 0;
    let hi = this.ends.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (this.ends[mid] < x) lo = mid + 1;
      else hi = mid;
    }
    return lo;
  }

  /** First index with ends[i] > x. */
  private upperBound(x: number): number {
    let lo = 0;
    let hi = this.ends.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (this.ends[mid] <= x) lo = mid + 1;
      else hi = mid;
    }
    return lo;
  }

  private insertEnd(end: number) {
    this.ends.splice(this.bsearch(end), 0, end);
  }
}
