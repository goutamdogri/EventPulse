// Writes aggregates.out records directly (Avro, the registered aggregates.out-value schema), so the gateway's data
// path can be tested with exact, scripted inputs instead of going through ingest and the processor.

import { TOPIC_AGGREGATES_OUT, createKafka, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import type { Producer } from '@eventpulse/kafka-config';
import { RecordSerde, RegistryClient, SUBJECT_AGGREGATES_OUT, latestSchema } from '@eventpulse/schema';
import { SCHEMA_REGISTRY_URL } from './env.js';

export interface AggregateInput {
  tenant_id: string;
  type: string;
  window: string;
  window_start: number;
  window_end: number;
  src_partition?: number;
  cnt: number;
  value_cnt?: number;
  sum_value?: number;
  min_value?: number | null;
  max_value?: number | null;
  version: number;
  is_final?: boolean;
  kind?: 'early' | 'final' | 'late_update';
  watermark_ms?: number | null;
  emitted_at?: number;
}

const esc = (s: string) => s.replace(/\\/g, '\\\\').replace(/\|/g, '\\|');
/** The processor's key: tenant|type|window|start|src_partition (packages/windowing keyString). */
export const aggregateKey = (a: AggregateInput) => `${esc(a.tenant_id)}|${esc(a.type)}|${a.window}|${a.window_start}|${a.src_partition ?? 0}`;

export class AggregateProducer {
  private readonly producer: Producer;
  private readonly serde: RecordSerde;

  constructor(readonly topic = TOPIC_AGGREGATES_OUT) {
    this.producer = createKafka(loadKafkaClientConfig(process.env, 'realtime-tests')).producer({ kafkaJS: { acks: -1, allowAutoTopicCreation: false } } as any);
    this.serde = new RecordSerde(new RegistryClient({ url: SCHEMA_REGISTRY_URL, timeoutMs: 5_000 }), { subject: SUBJECT_AGGREGATES_OUT, schema: latestSchema(SUBJECT_AGGREGATES_OUT).parsed });
  }

  async start(): Promise<void> {
    await this.serde.init();
    await this.producer.connect();
  }

  stop(): Promise<void> {
    return this.producer.disconnect();
  }

  async publish(records: AggregateInput[]): Promise<void> {
    const now = Date.now();
    await this.producer.send({
      topic: this.topic,
      messages: records.map((a) => {
        const value = {
          tenant_id: a.tenant_id,
          type: a.type,
          window: a.window,
          window_start: a.window_start,
          window_end: a.window_end,
          src_partition: a.src_partition ?? 0,
          cnt: a.cnt,
          value_cnt: a.value_cnt ?? 0,
          sum_value: a.sum_value ?? 0,
          min_value: a.min_value ?? null,
          max_value: a.max_value ?? null,
          max_received_at: null,
          contributions: a.cnt,
          version: a.version,
          is_final: a.is_final ?? false,
          kind: a.kind ?? (a.is_final ? 'final' : 'early'),
          watermark_ms: a.watermark_ms ?? null,
          emitted_at: a.emitted_at ?? now,
          processor_id: 'realtime-tests',
        };
        return { key: aggregateKey(a), value: this.serde.encode(value), headers: { version: String(a.version), kind: value.kind } };
      }) as any,
    });
  }
}
