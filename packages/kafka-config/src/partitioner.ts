// Stage 7 step 6c (S7-F4): Kafka's default partitioner, so a tool, a test or a service can compute where a key lands.
//
//   partition = toPositive(murmur2(utf8(key))) mod partitions        toPositive(x) = x & 0x7fffffff
//
// The same function as the Java client's DefaultPartitioner / BuiltInPartitioner, librdkafka's `murmur2_random`
// partitioner (for non-empty keys) and KafkaJS's default. Used for aggregates.out: the processor sets the partition
// explicitly to tenantPartition(tenant_id) (the record key stays the window key), so every partial of a tenant lands
// on ONE partition and one rule-engine instance owns all of a tenant's windows (docs/adr/0032).

/** Kafka's murmur2 (seed 0x9747b28c) over the bytes; a signed 32-bit int, like Java's Utils.murmur2. */
export function murmur2(data: Uint8Array): number {
  const length = data.length;
  const seed = 0x9747b28c;
  const m = 0x5bd1e995;
  const r = 24;
  let h = (seed ^ length) | 0;
  const length4 = length >> 2;
  for (let i = 0; i < length4; i++) {
    const i4 = i * 4;
    let k = (data[i4] & 0xff) | ((data[i4 + 1] & 0xff) << 8) | ((data[i4 + 2] & 0xff) << 16) | ((data[i4 + 3] & 0xff) << 24);
    k = Math.imul(k, m);
    k ^= k >>> r;
    k = Math.imul(k, m);
    h = Math.imul(h, m);
    h ^= k;
  }
  const tail = length4 * 4;
  switch (length % 4) {
    case 3:
      h ^= (data[tail + 2] & 0xff) << 16;
    // falls through
    case 2:
      h ^= (data[tail + 1] & 0xff) << 8;
    // falls through
    case 1:
      h ^= data[tail] & 0xff;
      h = Math.imul(h, m);
  }
  h ^= h >>> 13;
  h = Math.imul(h, m);
  h ^= h >>> 15;
  return h | 0;
}

/** The partition Kafka's default partitioner picks for this (non-empty) key. */
export function partitionForKey(key: string | Uint8Array, partitions: number): number {
  if (!Number.isInteger(partitions) || partitions < 1) throw new Error(`partitions must be a positive integer, got ${partitions}`);
  const bytes = typeof key === 'string' ? new TextEncoder().encode(key) : key;
  return (murmur2(bytes) & 0x7fffffff) % partitions;
}

/** aggregates.out (step 6c): the partition of every record of this tenant. */
export const tenantPartition = (tenantId: string, partitions: number): number => partitionForKey(tenantId, partitions);

/**
 * Header on aggregates.out records partitioned by tenant (value `tenant`). Records without it come from a processor of
 * before step 6c (window-key partitioning); the migration runbook drains them before the engine runs more than one
 * instance (docs/runbooks/rule-engine-partitioning.md).
 */
export const HEADER_AGG_PARTITIONING = 'ep-agg-partitioning';

/**
 * `kind` of a watermark-only record on aggregates.out (step 6c follow-up, found on k3d 2026-12-07): the processor
 * sends one to EVERY partition when its published watermark advances (AGG_PUNCTUATION_MS). With tenant partitioning
 * a partition carries only its own tenants' records, and a window closes only on a later record of its partition: a
 * partition whose tenants are quiet never advanced its owner's evaluation watermark, and their alerts never fired.
 * Header `kind` carries it too, so a consumer skips it without decoding. Readers: the rule engine (watermark only),
 * the ClickHouse agg sink and the test readers (skip). Fields other than watermark_ms, emitted_at and processor_id
 * are empty.
 */
export const AGG_KIND_WATERMARK = 'watermark';
