// processor env (S4-F2, v1). Later steps add the watermark (4), emission (5), dedup (6) and checkpoint (7) settings.
//
//   PROCESSOR_ID                   processor-1: the namespace of this processor's checkpoints (step 7)
//   PROCESSOR_WINDOWS              1m:60000:60000,1h:3600000:3600000,5m_s1m:300000:60000   name:sizeMs:slideMs,...
//   AGG_VALUE_FIELD                value: dotted path of the numeric payload field (packages/windowing)
//   PROCESSOR_MAX_KEYS_PER_PARTITION   1000000: window entries per partition; an event needing a NEW key beyond it is
//                                  rejected and counted (state_limit; the side output comes with step 4)
//   PROCESSOR_START                earliest (v1 default): every assigned partition is rebuilt from its earliest
//                                  retained offset, because v1 keeps state only in memory. Resuming from the committed
//                                  offset would come back with an EMPTY state for the earlier records, an undercount.
//                                  Kafka commits are kept for lag monitoring only. Step 7 replaces this with
//                                  checkpointed state + offsets.
//                                  timestamp: start every partition at the first record produced at or after
//                                  PROCESSOR_START_AT (ISO or epoch ms; Kafka offsetsForTimes). For BACKFILLS only
//                                  (tools/processor-reset): windows before the start are incomplete, so it goes with
//                                  BACKFILL_FROM / BACKFILL_TO
//   --- backfill (S4-F6, tools/processor-reset; never set on the live processor) ---
//   BACKFILL_FROM / BACKFILL_TO    ISO: publish only records of windows whose START is in [from, to) and side output
//                                  of events with occurred_at in it; everything else is built and dropped
//   BACKFILL_EXIT_AFTER            ISO, default BACKFILL_TO + largest window + ALLOWED_LATENESS_MS: once the watermark
//                                  reaches it and the outbox is empty, the process exits 0 (every window of the range
//                                  fired, its late updates done, published)
//   --- event time (S4-F3) ---
//   OUT_OF_ORDERNESS_MS            10000: partition watermark = max occurred_at seen - this
//   ALLOWED_LATENESS_MS            120000: a fired window is kept (and updated by late events) until the watermark
//                                  passes end + this; later events go to the side output
//   IDLE_TIMEOUT_MS                30000: a partition silent this long AND caught up leaves the watermark minimum
//   WATERMARK_IDLE_DETECTION       true. false = a silent partition freezes the watermark (W4)
//   IDLE_ADVANCE                   off | processing-time: when EVERY partition is idle, hold the watermark (off) or
//                                  move it on wall clock - OUT_OF_ORDERNESS_MS
//   TIMER_TICK_MS                  1000: recompute the watermark and fire / evict even without new events
//   WATERMARK_SHARE_INTERVAL_MS    2000: reading the other instances' watermarks (used from step 7; until then a
//                                  group with more than one member gets a startup warning)
//   LATE_TOPIC                     events.late: the side output (Avro events.late-value)
//   --- emission (S4-F4) ---
//   AGG_TOPIC                      aggregates.out: early / final / late-update records, key = the window key
//   EARLY_EMIT                     true: throttled early updates of open windows. false = finals and late updates only
//   EARLY_EMIT_INTERVAL_MS         1000: at most one early record per window per interval (coalescing)
//   MAX_PENDING_EMITS              100000: unacknowledged records (+ side output + dead letters) of a partition above
//                                  which its fetch is paused (backpressure when Kafka is slow or down)
//   EMIT_BATCH_MAX                 5000: records per produce call
//   EMIT_SEND_TIMEOUT_MS           30000: produce timeout (librdkafka message.timeout.ms) of the aggregate and side
//                                  output producers; a timed-out flush is kept and retried
//   --- idempotence (S4-F6) ---
//   PROCESSOR_DEDUP                true: skip an event whose tenant|event_id was already merged in its partition. The
//                                  index forgets an id once occurred_at + largest window + ALLOWED_LATENESS_MS <= the
//                                  watermark (bounded like the state); a copy after that goes to the side output with
//                                  possible_duplicate. false = duplicates in the topic are double counted (W8, W12)
//   AGG_TOPIC value is Avro aggregates.out-value (schemas/aggregates/v1.avsc), looked up at start (make schemas)
//   DEBUG_FLUSH                    false: true enables POST /debug/flush (fire and emit everything: end of input)
//   DEBUG_STATE                    false: true enables GET /debug/state (a read-only snapshot of the state)
//   METRICS_PORT                   8040: /healthz /readyz /metrics /debug/stats /debug/state
//   LOG_ENABLED                    true
//
//   CONSUMER_TOPIC (events.raw) / CONSUMER_GROUP_ID (processor) / CONSUMER_SESSION_TIMEOUT_MS / CONSUMER_HEARTBEAT_INTERVAL_MS
//   CONSUMER_MAX_BATCH_SIZE / CONSUMER_MAX_BYTES_PER_PARTITION / CONSUMER_MAX_WAIT_MS
//   CONSUMER_PARTITIONS_CONCURRENTLY   6: one lane per partition (sequential inside a partition)
//   SINK_DLQ_ENABLED / DLQ_TOPIC / DATABASE_URL (dlq_meta)   undecodable records -> events.dlq (group processor)
//   SCHEMA_REGISTRY_URL / SCHEMA_REGISTRY_TIMEOUT_MS / SINK_ACCEPT_JSON (Stage 2 JSON values, default true)
//   REGISTRY_RETRY_MS              2000: pause of a partition whose schemas cannot be fetched (registry down)
//   LAG_POLL_MS                    5000
//   KAFKA_*                        packages/kafka-config

import { GROUP_PROCESSOR, TOPIC_AGGREGATES_OUT, TOPIC_EVENTS_DLQ, TOPIC_EVENTS_LATE, TOPIC_EVENTS_RAW, envBool, envEnum, envInt, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import type { KafkaClientConfig } from '@eventpulse/kafka-config';
import { SUBJECT_AGGREGATES_OUT, SUBJECT_EVENTS_LATE, SUBJECT_EVENTS_RAW } from '@eventpulse/schema';
import { DEFAULT_PROCESSOR_WINDOWS, DEFAULT_VALUE_FIELD, IDLE_ADVANCE_MODES, parseValuePath, parseWindowSpecs } from '@eventpulse/windowing';
import type { WatermarkOptions, WindowSpec } from '@eventpulse/windowing';

export const START_MODES = ['earliest', 'timestamp'] as const;

export interface BackfillConfig {
  fromMs: number;
  toMs: number;
  exitAfterMs: number;
}

/** ISO 8601 (a time without a zone is UTC) or epoch ms. */
export function parseTime(name: string, v: string): number {
  const ms = /^\d+$/.test(v) ? Number(v) : Date.parse(/[zZ]|[+-]\d{2}:?\d{2}$/.test(v) || /^\d{4}-\d{2}-\d{2}$/.test(v) ? v : `${v}Z`);
  if (!Number.isFinite(ms)) throw new Error(`${name}: not a date-time: ${v}`);
  return ms;
}

export interface ProcessorConfig {
  processorId: string;
  windows: WindowSpec[];
  valueField: string;
  valuePath: readonly string[];
  maxKeysPerPartition: number;
  watermark: WatermarkOptions;
  allowedLatenessMs: number;
  timerTickMs: number;
  watermarkShareIntervalMs: number;
  late: { topic: string; subject: string };
  /** S4-F6: skip events already merged (tenant|event_id per partition, bounded by the lateness horizon). */
  dedup: boolean;
  emit: { topic: string; subject: string; early: boolean; earlyIntervalMs: number; maxPending: number; batchMax: number; sendTimeoutMs: number };
  debugFlush: boolean;
  start: (typeof START_MODES)[number];
  /** PROCESSOR_START=timestamp: epoch ms to start every partition at. */
  startAtMs?: number;
  backfill?: BackfillConfig;
  debugState: boolean;
  port: number;
  logEnabled: boolean;
  consumer: {
    topic: string;
    groupId: string;
    sessionTimeoutMs: number;
    heartbeatIntervalMs: number;
    maxBatchSize: number;
    maxBytesPerPartition: number;
    maxWaitMs: number;
    partitionsConcurrently: number;
  };
  dlq: { enabled: boolean; topic: string };
  databaseUrl?: string;
  schema: { registryUrl: string; registryTimeoutMs: number; subject: string; acceptJson: boolean };
  registryRetryMs: number;
  lagPollMs: number;
  kafka: KafkaClientConfig;
}

export function loadConfig(env: Record<string, string | undefined> = process.env): ProcessorConfig {
  const processorId = env.PROCESSOR_ID || 'processor-1';
  if (!/^[A-Za-z0-9_.-]{1,64}$/.test(processorId)) throw new Error('PROCESSOR_ID: letters, digits, . _ - only (1-64)');
  const valueField = env.AGG_VALUE_FIELD || DEFAULT_VALUE_FIELD;
  const dlqEnabled = envBool(env, 'SINK_DLQ_ENABLED', true);
  const windows = parseWindowSpecs(env.PROCESSOR_WINDOWS || DEFAULT_PROCESSOR_WINDOWS);
  const allowedLatenessMs = envInt(env, 'ALLOWED_LATENESS_MS', 120_000, 0);
  const start = envEnum(env, 'PROCESSOR_START', START_MODES, 'earliest');
  if (start === 'timestamp' && !env.PROCESSOR_START_AT) throw new Error('PROCESSOR_START=timestamp needs PROCESSOR_START_AT');
  const startAtMs = start === 'timestamp' ? parseTime('PROCESSOR_START_AT', env.PROCESSOR_START_AT!) : undefined;
  let backfill: BackfillConfig | undefined;
  if (env.BACKFILL_FROM || env.BACKFILL_TO) {
    if (!env.BACKFILL_FROM || !env.BACKFILL_TO) throw new Error('BACKFILL_FROM and BACKFILL_TO go together');
    const fromMs = parseTime('BACKFILL_FROM', env.BACKFILL_FROM);
    const toMs = parseTime('BACKFILL_TO', env.BACKFILL_TO);
    if (fromMs >= toMs) throw new Error('BACKFILL_FROM must be before BACKFILL_TO');
    const exitAfterMs = env.BACKFILL_EXIT_AFTER ? parseTime('BACKFILL_EXIT_AFTER', env.BACKFILL_EXIT_AFTER) : toMs + Math.max(...windows.map((w) => w.sizeMs)) + allowedLatenessMs;
    backfill = { fromMs, toMs, exitAfterMs };
  }
  if (dlqEnabled && !env.DATABASE_URL) throw new Error('DATABASE_URL is required (dlq_meta) unless SINK_DLQ_ENABLED=false');
  return {
    processorId,
    windows,
    valueField,
    valuePath: parseValuePath(valueField),
    maxKeysPerPartition: envInt(env, 'PROCESSOR_MAX_KEYS_PER_PARTITION', 1_000_000, 1),
    watermark: {
      outOfOrdernessMs: envInt(env, 'OUT_OF_ORDERNESS_MS', 10_000, 0),
      idleTimeoutMs: envInt(env, 'IDLE_TIMEOUT_MS', 30_000, 0),
      idleDetection: envBool(env, 'WATERMARK_IDLE_DETECTION', true),
      idleAdvance: envEnum(env, 'IDLE_ADVANCE', IDLE_ADVANCE_MODES, 'off'),
    },
    allowedLatenessMs,
    timerTickMs: envInt(env, 'TIMER_TICK_MS', 1_000, 10),
    watermarkShareIntervalMs: envInt(env, 'WATERMARK_SHARE_INTERVAL_MS', 2_000, 10),
    late: { topic: env.LATE_TOPIC || TOPIC_EVENTS_LATE, subject: SUBJECT_EVENTS_LATE },
    dedup: envBool(env, 'PROCESSOR_DEDUP', true),
    emit: {
      topic: env.AGG_TOPIC || TOPIC_AGGREGATES_OUT,
      subject: SUBJECT_AGGREGATES_OUT,
      early: envBool(env, 'EARLY_EMIT', true),
      earlyIntervalMs: envInt(env, 'EARLY_EMIT_INTERVAL_MS', 1_000, 1),
      maxPending: envInt(env, 'MAX_PENDING_EMITS', 100_000, 1),
      batchMax: envInt(env, 'EMIT_BATCH_MAX', 5_000, 1),
      sendTimeoutMs: envInt(env, 'EMIT_SEND_TIMEOUT_MS', 30_000, 100),
    },
    debugFlush: envBool(env, 'DEBUG_FLUSH', false),
    start,
    ...(startAtMs !== undefined ? { startAtMs } : {}),
    ...(backfill ? { backfill } : {}),
    debugState: envBool(env, 'DEBUG_STATE', false),
    port: envInt(env, 'METRICS_PORT', 8040, 0),
    logEnabled: env.LOG_ENABLED !== 'false',
    consumer: {
      topic: env.CONSUMER_TOPIC || TOPIC_EVENTS_RAW,
      groupId: env.CONSUMER_GROUP_ID || GROUP_PROCESSOR,
      sessionTimeoutMs: envInt(env, 'CONSUMER_SESSION_TIMEOUT_MS', 30_000, 1),
      heartbeatIntervalMs: envInt(env, 'CONSUMER_HEARTBEAT_INTERVAL_MS', 3_000, 1),
      maxBatchSize: envInt(env, 'CONSUMER_MAX_BATCH_SIZE', 1_000, 1),
      maxBytesPerPartition: envInt(env, 'CONSUMER_MAX_BYTES_PER_PARTITION', 4 * 1024 * 1024, 1),
      maxWaitMs: envInt(env, 'CONSUMER_MAX_WAIT_MS', 500, 1),
      partitionsConcurrently: envInt(env, 'CONSUMER_PARTITIONS_CONCURRENTLY', 6, 1),
    },
    dlq: { enabled: dlqEnabled, topic: env.DLQ_TOPIC || TOPIC_EVENTS_DLQ },
    databaseUrl: env.DATABASE_URL || undefined,
    schema: {
      registryUrl: env.SCHEMA_REGISTRY_URL || 'http://localhost:8081',
      registryTimeoutMs: envInt(env, 'SCHEMA_REGISTRY_TIMEOUT_MS', 3_000, 1),
      subject: SUBJECT_EVENTS_RAW,
      acceptJson: envBool(env, 'SINK_ACCEPT_JSON', true),
    },
    registryRetryMs: envInt(env, 'REGISTRY_RETRY_MS', 2_000, 1),
    lagPollMs: envInt(env, 'LAG_POLL_MS', 5_000, 0),
    kafka: { ...loadKafkaClientConfig(env, 'processor'), logLevel: (env.KAFKA_LOG_LEVEL as KafkaClientConfig['logLevel']) || 'error' },
  };
}
