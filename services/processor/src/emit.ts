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

import { createKafka } from '@eventpulse/kafka-config';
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
  kind: AggregateRecord['kind'];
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

export const aggregateSerde = (registry: RegistryClient | undefined, subject: string) =>
  new RecordSerde<AggregateMessage>(registry, { subject, schema: latestSchema(subject).parsed });

export class AggregatePublisher {
  private readonly producer: Producer;
  readonly serde: RecordSerde<AggregateMessage>;

  constructor(
    kafka: KafkaClientConfig,
    readonly topic: string,
    subject: string,
    registryUrl: string,
    registryTimeoutMs: number,
    private readonly processorId: string,
    sendTimeoutMs = 30_000,
  ) {
    this.producer = createKafka({ ...kafka, clientId: `${kafka.clientId}-agg` }).producer({
      kafkaJS: { acks: -1, idempotent: true, allowAutoTopicCreation: false },
      'linger.ms': 20,
      'message.timeout.ms': sendTimeoutMs,
    } as any);
    this.serde = aggregateSerde(new RegistryClient({ url: registryUrl, timeoutMs: registryTimeoutMs }), subject);
  }

  /** Looks up the writer schema id (never registers: make schemas does) and connects. */
  async start() {
    await this.serde.init();
    await this.producer.connect();
  }

  stop() {
    return this.producer.disconnect();
  }

  /** Resolves when every record is acknowledged (acks=all). `watermarkMs`: see toMessage. */
  async publish(records: readonly AggregateRecord[], now: number, watermarkMs?: number | null, traceOf?: (r: AggregateRecord) => Record<string, unknown> | undefined): Promise<void> {
    if (records.length === 0) return;
    await this.producer.send({
      topic: this.topic,
      messages: records.map((r) => ({
        key: r.id,
        value: this.serde.encode(toMessage(r, this.processorId, now, watermarkMs)),
        // traceOf: the contributing event's trace context (step 2b): the `aggregates.out publish` span continues it
        headers: { version: String(r.version), kind: r.kind, ...(traceOf?.(r) ?? {}) },
      })) as any,
    });
  }
}
