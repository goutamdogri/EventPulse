// The aggregate output (S4-F4): records built by the engines (packages/windowing emitter.ts) published to
// aggregates.out.
//
//   key     the window key "tenant|type|window|start|src_partition" (keyString): every version of one window lands
//           on one output partition, in order (idempotent producer, acks=all)
//   value   JSON (content-type application/vnd.eventpulse.aggregate+json). Step 6 (S4-F6) replaces it with the Avro
//           contract aggregates.out-value and adds the sink; the field names below are that contract's.
//   header  version, kind: what a consumer needs to keep only the newest record of a window without decoding

import { createKafka } from '@eventpulse/kafka-config';
import type { KafkaClientConfig, Producer } from '@eventpulse/kafka-config';
import type { AggregateRecord } from '@eventpulse/windowing';

export const CONTENT_TYPE_AGGREGATE_JSON = 'application/vnd.eventpulse.aggregate+json';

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

export function toMessage(r: AggregateRecord, processorId: string, emittedAt: number): AggregateMessage {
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
    watermark_ms: r.watermarkMs,
    emitted_at: emittedAt,
    processor_id: processorId,
  };
}

export class AggregatePublisher {
  private readonly producer: Producer;

  constructor(
    kafka: KafkaClientConfig,
    readonly topic: string,
    private readonly processorId: string,
    sendTimeoutMs = 30_000,
  ) {
    this.producer = createKafka({ ...kafka, clientId: `${kafka.clientId}-agg` }).producer({
      kafkaJS: { acks: -1, idempotent: true, allowAutoTopicCreation: false },
      'linger.ms': 20,
      'message.timeout.ms': sendTimeoutMs,
    } as any);
  }

  start() {
    return this.producer.connect();
  }

  stop() {
    return this.producer.disconnect();
  }

  /** Resolves when every record is acknowledged (acks=all). */
  async publish(records: readonly AggregateRecord[], now: number): Promise<void> {
    if (records.length === 0) return;
    await this.producer.send({
      topic: this.topic,
      messages: records.map((r) => ({
        key: r.id,
        value: JSON.stringify(toMessage(r, this.processorId, now)),
        headers: { 'content-type': CONTENT_TYPE_AGGREGATE_JSON, version: String(r.version), kind: r.kind },
      })) as any,
    });
  }
}
