// Per-partition buffer of the raw sink (S4-F1). Pure: no Kafka, no ClickHouse, no timers (the clock is passed in),
// so every rule below is unit-tested.
//
// Records of ONE partition, in offset order, waiting to be inserted. A flush is due when the buffer holds
// maxRows records or maxBytes value bytes (size trigger), or when its oldest record has waited flushIntervalMs
// (time trigger), whichever comes first.
//
// Batch boundaries and the dedup token. A batch is the first min(maxRows, until maxBytes) buffered records, and its
// token is "<topic>@<topicId>:<partition>:<firstOffset>-<lastOffset>". The Kafka topic id makes it unique to this
// INCARNATION of the topic: after the topic is deleted and recreated (make reset), offsets start again at 0, and a
// token without the id would repeat a recent one, so ClickHouse would silently drop the new batch as a "duplicate"
// (block dedup remembers the last non_replicated_deduplication_window tokens). The consumer always restarts at the committed offset,
// which is the end of the last committed batch, so after a crash a backlog is cut into the SAME batches again
// (size trigger, maxRows consecutive offsets) and every re-inserted batch carries the token of the original insert:
// ClickHouse drops it (block-level insert dedup). When the original batch was cut by the TIME trigger instead
// (low traffic), the re-cut batch can be longer, its token differs, and the copies are collapsed later by the
// ReplacingMergeTree merge (and are invisible under FINAL). ADR 0010.

export interface BufferedRecord<T = unknown> {
  offset: string;
  /** Value bytes (for the bytes trigger and the batch_bytes metric). */
  bytes: number;
  /** Wall-clock ms when it was buffered (for the time trigger). */
  at: number;
  item: T;
}

export type FlushReason = 'rows' | 'bytes' | 'time' | 'shutdown' | 'retry';

export interface BufferLimits {
  maxRows: number;
  maxBytes: number;
  flushIntervalMs: number;
}

export interface Batch<T = unknown> {
  records: BufferedRecord<T>[];
  firstOffset: string;
  lastOffset: string;
  /** Offset to commit once the batch is stored: lastOffset + 1. */
  nextOffset: string;
  bytes: number;
}

/** topicRef: "<topic>@<topicId>" (see above). */
export const dedupToken = (topicRef: string, partition: number, b: Pick<Batch, 'firstOffset' | 'lastOffset'>) => `${topicRef}:${partition}:${b.firstOffset}-${b.lastOffset}`;

export class PartitionBuffer<T = unknown> {
  private records: BufferedRecord<T>[] = [];
  private totalBytes = 0;

  constructor(private readonly limits: BufferLimits) {}

  get size() {
    return this.records.length;
  }

  get bytes() {
    return this.totalBytes;
  }

  /** Offset of the oldest buffered record, or undefined. */
  get firstOffset(): string | undefined {
    return this.records[0]?.offset;
  }

  oldestAgeMs(now: number): number {
    return this.records.length === 0 ? 0 : now - this.records[0].at;
  }

  push(r: BufferedRecord<T>) {
    const last = this.records.at(-1);
    if (last && BigInt(r.offset) <= BigInt(last.offset)) throw new Error(`offsets must increase: ${r.offset} after ${last.offset}`);
    this.records.push(r);
    this.totalBytes += r.bytes;
  }

  /** Why a flush is due now, or null. Size first: a full buffer flushes even if it is also old. */
  due(now: number): FlushReason | null {
    if (this.records.length === 0) return null;
    if (this.records.length >= this.limits.maxRows) return 'rows';
    if (this.totalBytes >= this.limits.maxBytes) return 'bytes';
    if (this.oldestAgeMs(now) >= this.limits.flushIntervalMs) return 'time';
    return null;
  }

  /** The next batch to insert (not removed until take()): up to maxRows records, stopping once maxBytes is reached. */
  peek(): Batch<T> | null {
    if (this.records.length === 0) return null;
    let n = 0;
    let bytes = 0;
    while (n < this.records.length && n < this.limits.maxRows) {
      bytes += this.records[n].bytes;
      n++;
      if (bytes >= this.limits.maxBytes) break;
    }
    const records = this.records.slice(0, n);
    const lastOffset = records[n - 1].offset;
    return { records, firstOffset: records[0].offset, lastOffset, nextOffset: String(BigInt(lastOffset) + 1n), bytes };
  }

  /** Remove a batch returned by peek() after it was stored. */
  take(b: Batch<T>) {
    if (this.records[0]?.offset !== b.firstOffset || this.records.length < b.records.length) throw new Error(`batch ${b.firstOffset}-${b.lastOffset} is not at the head of the buffer`);
    this.records.splice(0, b.records.length);
    this.totalBytes -= b.bytes;
  }

  clear() {
    this.records = [];
    this.totalBytes = 0;
  }
}
