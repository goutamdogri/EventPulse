// The aggregate output (S4-F4, S4-F6): records built by the engines (packages/windowing emitter.ts) published to
// aggregates.out.
//
//   key     the window key "tenant|type|window|start|src_partition" (keyString): deterministic, so every version of
//           one window lands on one output partition, in order (idempotent producer, acks=all), and compaction keeps
//           the newest
//   value   Avro, subject aggregates.out-value (schemas/aggregates/v1.avsc, FULL_TRANSITIVE). Same events -> same key,
//           version and content: a consumer REPLACES by (key, version) and never adds (docs/design/processor.md,
//           "Idempotent emission")
//   header  version, kind: what a consumer needs to keep only the newest record of a window without decoding
//   partition (step 6c) set explicitly = murmur2(tenant_id) mod partitions (packages/kafka-config tenantPartition):
//           every partial of a tenant on ONE partition, so one rule-engine instance owns all of a tenant's windows.
//           A key still always lands on one partition (its tenant's), so the sinks' dedup and version replacement
//           and compaction are unchanged. Header ep-agg-partitioning: tenant marks these records.

import { AGG_KIND_WATERMARK, HEADER_AGG_PARTITIONING, createKafka, tenantPartition } from '@eventpulse/kafka-config';
import type { KafkaClientConfig, Producer } from '@eventpulse/kafka-config';
import { RecordSerde, RegistryClient, latestSchema } from '@eventpulse/schema';
import type { AggregateRecord } from '@eventpulse/windowing';

export interface AggregateMessage {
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
  kind: AggregateRecord['kind'] | typeof AGG_KIND_WATERMARK;
  watermark_ms: number | null;
  emitted_at: number;
  processor_id: string;
}

/**
 * `watermarkMs` (S6-F7, step 7b): the watermark to stamp instead of the record's build-time one (undefined = the
 * record's own). The processor passes its PUBLISHED watermark (see processor.ts publishedWatermark): a consumer may
 * treat every window ending at or before it as complete.
 */
export function toMessage(r: AggregateRecord, processorId: string, emittedAt: number, watermarkMs?: number | null): AggregateMessage {
  return {
    tenant_id: r.tenantId,
    type: r.type,
    window: r.window,
    window_start: r.windowStart,
    window_end: r.windowEnd,
    src_partition: r.srcPartition,
    cnt: r.cnt,
    value_cnt: r.valueCnt,
    sum_value: r.sum,
    min_value: r.min,
    max_value: r.max,
    max_received_at: r.maxReceivedAt,
    contributions: r.contributions,
    version: r.version,
    is_final: r.isFinal,
    kind: r.kind,
    watermark_ms: watermarkMs === undefined ? r.watermarkMs : watermarkMs,
    emitted_at: emittedAt,
    processor_id: processorId,
  };
}

/** A watermark-only record (AGG_KIND_WATERMARK): every field but the watermark and the sender is empty. */
export function watermarkMessage(watermarkMs: number, processorId: string, emittedAt: number): AggregateMessage {
  return {
    tenant_id: '', type: '', window: '', window_start: 0, window_end: 0, src_partition: -1,
    cnt: 0, value_cnt: 0, sum_value: 0, min_value: null, max_value: null, max_received_at: null, contributions: 0,
    version: 0, is_final: false, kind: AGG_KIND_WATERMARK, watermark_ms: watermarkMs, emitted_at: emittedAt, processor_id: processorId,
  };
}

export const aggregateSerde = (registry: RegistryClient | undefined, subject: string) =>
  new RecordSerde<AggregateMessage>(registry, { subject, schema: latestSchema(subject).parsed });

/**
 * Step 6c: the explicit partition of a record (undefined = the client's partitioner over the key, before step 6c) and
 * its partitioning header.
 */
export function placement(r: Pick<AggregateRecord, 'tenantId'>, mode: 'tenant' | 'key', partitions: number): { partition?: number; headers: Record<string, string> } {
  if (mode === 'key') return { headers: {} };
  return { partition: tenantPartition(r.tenantId, partitions), headers: { [HEADER_AGG_PARTITIONING]: 'tenant' } };
}

export class AggregatePublisher {
  private readonly producer: Producer;
  readonly serde: RecordSerde<AggregateMessage>;
  /** partitions of the topic, read at start (tenant partitioning needs it) */
  partitions = 0;

  constructor(
    kafka: KafkaClientConfig,
    readonly topic: string,
    subject: string,
    registryUrl: string,
    registryTimeoutMs: number,
    private readonly processorId: string,
    sendTimeoutMs = 30_000,
    readonly partitioning: 'tenant' | 'key' = 'tenant',
  ) {
    this.kafka = kafka;
    this.producer = createKafka({ ...kafka, clientId: `${kafka.clientId}-agg` }).producer({
      kafkaJS: { acks: -1, idempotent: true, allowAutoTopicCreation: false },
      'linger.ms': 20,
      'message.timeout.ms': sendTimeoutMs,
    } as any);
    this.serde = aggregateSerde(new RegistryClient({ url: registryUrl, timeoutMs: registryTimeoutMs }), subject);
  }

  private readonly kafka: KafkaClientConfig;

  /** Looks up the writer schema id (never registers: make schemas does) and connects. */
  async start() {
    await this.serde.init();
    await this.producer.connect();
    await this.ensurePartitions().catch(() => undefined); // the topic may not exist yet (G16): the first publish retries
  }

  /**
   * Step 6c: the topic's partition count (tenant partitioning needs it), read once. A missing topic throws here, so a
   * publish fails like a produce error would: the output stays in the outbox (backpressure) and is retried (G16).
   * Adding partitions to aggregates.out moves tenants: a restart of the processor and the engine (runbook).
   */
  private async ensurePartitions(): Promise<number> {
    if (this.partitioning !== 'tenant' || this.partitions > 0) return this.partitions;
    const admin = createKafka(this.kafka).admin();
    await admin.connect();
    try {
      const n = (await admin.fetchTopicOffsets(this.topic)).length;
      if (n < 1) throw new Error(`${this.topic}: no partitions (does the topic exist?)`);
      this.partitions = n;
      return n;
    } finally {
      await admin.disconnect().catch(() => undefined);
    }
  }

  stop() {
    return this.producer.disconnect();
  }

  /**
   * Watermark punctuation (AGG_KIND_WATERMARK): one record to every partition, so a partition whose tenants are quiet
   * still moves its owner's evaluation watermark. `watermarkMs` must be the published watermark (processor.ts): every
   * record of a window ending at or before it was acknowledged before this send. Tenant partitioning only (with key
   * partitioning every partition already carries every tenant's records).
   */
  async punctuate(watermarkMs: number, now: number): Promise<number> {
    if (this.partitioning !== 'tenant') return 0;
    const n = await this.ensurePartitions();
    const value = this.serde.encode(watermarkMessage(watermarkMs, this.processorId, now));
    await this.producer.send({
      topic: this.topic,
      messages: Array.from({ length: n }, (_, p) => ({ key: AGG_KIND_WATERMARK, partition: p, value, headers: { kind: AGG_KIND_WATERMARK, [HEADER_AGG_PARTITIONING]: 'tenant' } })) as any,
    });
    return n;
  }

  /** Resolves when every record is acknowledged (acks=all). `watermarkMs`: see toMessage. */
  async publish(records: readonly AggregateRecord[], now: number, watermarkMs?: number | null, traceOf?: (r: AggregateRecord) => Record<string, unknown> | undefined): Promise<void> {
    if (records.length === 0) return;
    await this.ensurePartitions();
    await this.producer.send({
      topic: this.topic,
      messages: records.map((r) => {
        const at = placement(r, this.partitioning, this.partitions);
        return {
          key: r.id,
          ...(at.partition !== undefined ? { partition: at.partition } : {}),
          value: this.serde.encode(toMessage(r, this.processorId, now, watermarkMs)),
          // traceOf: the contributing event's trace context (step 2b): the `aggregates.out publish` span continues it
          headers: { version: String(r.version), kind: r.kind, ...at.headers, ...(traceOf?.(r) ?? {}) },
        };
      }) as any,
    });
  }
}
