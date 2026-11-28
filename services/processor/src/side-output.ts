// The side output (S4-F3): events the processor did not count in some of their windows go to events.late (Avro
// events.late-value), once per event, listing the window specs that rejected them. Nothing is dropped silently.
//
//   reason   beyond_lateness   a window's state was already evicted (end + allowed lateness <= watermark)
//            late_after_idle   the same, and the event's partition had been idle (left out of the watermark) until it
//            state_limit       a NEW window could not be created: PROCESSOR_MAX_KEYS_PER_PARTITION reached
//   possible_duplicate   the event is past the dedup horizon (S4-F6): it may be a copy of one already counted
//   key      tenant|event_id ("\" and "|" in the tenant escaped): a replay produces the same key, so downstream (the
//            late_events table, a ReplacingMergeTree on the event) keeps one row.
// Delivery: the records of a batch are acknowledged (acks=all) BEFORE the batch's offsets can advance, so the side
// output is at least once. Step 7 puts this inside the checkpoint protocol.

import { createKafka } from '@eventpulse/kafka-config';
import type { KafkaClientConfig, Producer } from '@eventpulse/kafka-config';
import { RecordSerde, RegistryClient, latestSchema } from '@eventpulse/schema';
import type { EventRow } from '@eventpulse/sink-common';
import type { EngineEvent } from '@eventpulse/windowing';

export const LATE_REASONS = ['beyond_lateness', 'late_after_idle', 'state_limit'] as const;
export type LateReason = (typeof LATE_REASONS)[number];

export interface LateRecord {
  event_id: string;
  tenant_id: string;
  type: string;
  occurred_at: number;
  received_at: number;
  schema_version: number;
  payload_json: string;
  value: number;
  has_value: boolean;
  watermark_ms: number;
  lateness_ms: number;
  rejected_windows: string[];
  reason: LateReason;
  possible_duplicate: boolean;
  processor_id: string;
  src_topic: string;
  src_partition: number;
  src_offset: number;
  emitted_at: number;
}

const esc = (s: string) => s.replace(/\\/g, '\\\\').replace(/\|/g, '\\|');
export const lateKey = (tenantId: string, eventId: string) => `${esc(tenantId)}|${eventId}`;

export interface LateInput {
  event: EngineEvent;
  row: EventRow;
  watermark: number;
  beyondWindows: string[];
  stateLimitWindows: string[];
  partitionWasIdle: boolean;
  /** Past the dedup horizon (S4-F6): it may be a copy of an event already counted. */
  possibleDuplicate?: boolean;
  processorId: string;
  srcTopic: string;
  emittedAt: number;
}

/** The late record of one event, or null when every window counted it. Pure. */
export function buildLateRecord(i: LateInput): LateRecord | null {
  const rejected = [...new Set([...i.beyondWindows, ...i.stateLimitWindows])];
  if (rejected.length === 0) return null;
  const reason: LateReason = i.beyondWindows.length > 0 ? (i.partitionWasIdle ? 'late_after_idle' : 'beyond_lateness') : 'state_limit';
  const wm = Number.isFinite(i.watermark) ? i.watermark : 0;
  return {
    event_id: i.event.eventId,
    tenant_id: i.event.tenantId,
    type: i.event.type,
    occurred_at: i.event.occurredAtMs,
    received_at: i.event.receivedAtMs,
    schema_version: i.row.schema_version,
    payload_json: i.row.payload,
    value: i.event.value,
    has_value: i.event.hasValue,
    watermark_ms: wm,
    lateness_ms: Number.isFinite(i.watermark) ? i.watermark - i.event.occurredAtMs : 0,
    rejected_windows: rejected,
    reason,
    possible_duplicate: i.possibleDuplicate ?? false,
    processor_id: i.processorId,
    src_topic: i.srcTopic,
    src_partition: i.row.partition,
    src_offset: Number(i.row.offset),
    emitted_at: i.emittedAt,
  };
}

/** Lateness buckets of ep_processor_late_events_total (the W3 injections: 5 s, 1 min, 5 min, 1 h). */
export function latenessBucket(ms: number | null): string {
  if (ms === null || ms < 5_000) return '<5s';
  if (ms < 60_000) return '<1m';
  if (ms < 300_000) return '<5m';
  if (ms < 3_600_000) return '<1h';
  return '>=1h';
}

export class LatePublisher {
  private readonly producer: Producer;
  readonly serde: RecordSerde<LateRecord>;

  constructor(
    kafka: KafkaClientConfig,
    readonly topic: string,
    subject: string,
    registryUrl: string,
    registryTimeoutMs: number,
  ) {
    this.producer = createKafka({ ...kafka, clientId: `${kafka.clientId}-late` }).producer({
      kafkaJS: { acks: -1, idempotent: true, allowAutoTopicCreation: false },
      'linger.ms': 5,
      'message.timeout.ms': 30_000,
    } as any);
    this.serde = new RecordSerde<LateRecord>(new RegistryClient({ url: registryUrl, timeoutMs: registryTimeoutMs }), { subject, schema: latestSchema(subject).parsed });
  }

  /** Looks up the writer schema id (never registers: make schemas does) and connects. */
  async start() {
    await this.serde.init();
    await this.producer.connect();
  }

  stop() {
    return this.producer.disconnect();
  }

  /** Resolves when every record is acknowledged (acks=all). */
  async publish(records: LateRecord[]): Promise<void> {
    if (records.length === 0) return;
    await this.producer.send({
      topic: this.topic,
      messages: records.map((r) => ({ key: lateKey(r.tenant_id, r.event_id), value: this.serde.encode(r), headers: { reason: r.reason } })) as any,
    });
  }
}
