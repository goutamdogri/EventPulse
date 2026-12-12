// sink-clickhouse env. One process, roles chosen by SINK_ROLES (each role = its own consumer group):
//   raw   (S4-F1)  group sink-clickhouse       events.raw   -> events_raw
//   late  (S4-F3)  group sink-clickhouse-late  events.late  -> late_events   (the processor's side output)
//   agg   (S4-F6)  group sink-clickhouse-agg   aggregates.out -> agg_1m / agg_1h / agg_5m_s1m (Path B, replacing)
//
//   SINK_ROLES                     raw,late,agg (default)
//   LATE_TOPIC / LATE_GROUP_ID / LATE_TABLE   events.late / sink-clickhouse-late / late_events
//   AGG_TOPIC / AGG_GROUP_ID       aggregates.out / sink-clickhouse-agg
//   AGG_TABLES                     1m=agg_1m,1h=agg_1h,5m_s1m=agg_5m_s1m: window spec -> Path B table; a record of
//                                  another window is dead-lettered (unknown_window)
//   METRICS_PORT                   HTTP: /healthz /readyz /metrics /debug/stats /debug/faults (default 8030)
//   LOG_ENABLED                    assignment / flush logs (default true)
//
//   --- consumer (the names the Stage 2-3 consumer-sink used) ---
//   CONSUMER_TOPIC                 events.raw
//   CONSUMER_GROUP_ID              sink-clickhouse
//   CONSUMER_FROM_BEGINNING        true (default): a new group starts at the earliest retained record, so the
//                                  analytics store gets the whole retained history; false = latest
//   CONSUMER_SESSION_TIMEOUT_MS / CONSUMER_HEARTBEAT_INTERVAL_MS / CONSUMER_MAX_BATCH_SIZE (records per eachBatch)
//   CONSUMER_MAX_BYTES_PER_PARTITION / CONSUMER_MAX_BYTES / CONSUMER_MAX_WAIT_MS   bounded prefetch
//   CONSUMER_PARTITIONS_CONCURRENTLY  partitions processed in parallel (default 6)
//
//   --- batching (one batch never mixes partitions; flush on whichever limit comes first) ---
//   CH_TABLE                       events_raw
//   CH_BATCH_MAX_ROWS              10000   rows (= consecutive offsets) per INSERT; the cut that keeps a re-read
//                                          backlog's batches identical, so their dedup tokens match
//   CH_BATCH_MAX_BYTES             16777216  (record value bytes)
//   CH_FLUSH_INTERVAL_MS           1000    max age of the oldest buffered record before a flush (freshness bound)
//   CH_MAX_BUFFERED_ROWS           4 x CH_BATCH_MAX_ROWS: above this a partition is paused (backpressure)
//   CH_DEDUP_TOKEN                 true    insert_deduplication_token per batch. false = DEBUG (W8)
//   CH_ASYNC_INSERT                false   async_insert=1, wait_for_async_insert=1 (W6 comparison)
//
//   --- failures ---
//   CH_RETRY_BASE_MS / CH_RETRY_MAX_MS   500 / 30000: backoff with jitter between retries of a failed batch
//                                        (retryable / config errors retry the SAME batch with the SAME token forever)
//   CH_UNHEALTHY_AFTER_MS          30000   /readyz turns false when inserts keep failing this long
//   SINK_DLQ_ENABLED               true    poison records (undecodable, or rows ClickHouse rejects as data) go to
//                                          DLQ_TOPIC + dlq_meta; false = a poison record blocks its partition
//   DLQ_TOPIC                      events.dlq
//   DATABASE_URL                   Postgres with dlq_meta (required when SINK_DLQ_ENABLED)
//   SCHEMA_REGISTRY_URL / SCHEMA_REGISTRY_TIMEOUT_MS / SINK_ACCEPT_JSON (default true: Stage 2 JSON values)
//   AGG_VALUE_FIELD                value   dotted path of the numeric payload field (packages/windowing)
//   LAG_POLL_MS                    5000    group lag poll (0 = off)
//   DLQ_SIZE_POLL_MS               10000   ep_dlq_size / ep_dlq_oldest_unreplayed_age_seconds from dlq_meta (0 = off)
//   DEDUP_POLL_MS                  5000    how often dedup-token hits are read from system.query_log (0 = off)
//
//   CLICKHOUSE_*                   packages/clickhouse (URL, user, password, database, timeouts)
//   KAFKA_*                        packages/kafka-config
//   DEBUG_FAULTS, FAULTS, FAULT_ERRORS    crash points raw-sink:*, agg-sink:* (tests)
//   DEBUG_INSERT_DELAY_MS          sleep before every INSERT (debug only, W6/W9)
//
// Also read (Stage 7 config docs):
//   CONSUMER_SESSION_TIMEOUT_MS        group session timeout: a crashed member is evicted after this (default 30000; a clean shutdown leaves at once)
//   CONSUMER_HEARTBEAT_INTERVAL_MS     group heartbeat interval (default 3000)
//   CONSUMER_MAX_BATCH_SIZE            records per eachBatch call (default 1000)
//   CONSUMER_MAX_WAIT_MS               fetch max wait (default 500)
//   CONSUMER_MAX_BYTES_PER_PARTITION   fetch max bytes per partition (default 4194304)
//   SINK_ACCEPT_JSON                   also accept Stage 2 JSON records (default true)

import { envBool, envInt, envList, GROUP_SINK_CLICKHOUSE, GROUP_SINK_CLICKHOUSE_AGG, GROUP_SINK_CLICKHOUSE_LATE, loadKafkaClientConfig, TOPIC_AGGREGATES_OUT, TOPIC_EVENTS_DLQ, TOPIC_EVENTS_LATE, TOPIC_EVENTS_RAW } from '@eventpulse/kafka-config';
import type { KafkaClientConfig } from '@eventpulse/kafka-config';
import { loadChConfig } from '@eventpulse/clickhouse';
import type { ChConfig } from '@eventpulse/clickhouse';
import { loadFaultConfig } from '@eventpulse/fault-injector';
import type { FaultConfig } from '@eventpulse/fault-injector';
import { SUBJECT_AGGREGATES_OUT, SUBJECT_EVENTS_LATE, SUBJECT_EVENTS_RAW } from '@eventpulse/schema';
import { parseAggTables } from './agg/decoder.js';
import { DEFAULT_VALUE_FIELD, parseValuePath } from '@eventpulse/windowing';
import { configError } from '@eventpulse/lifecycle';
import { logger } from './log.js';

export const ROLES = ['raw', 'late', 'agg'] as const;
export type Role = (typeof ROLES)[number];

export interface ConsumerConfig {
  topic: string;
  groupId: string;
  fromBeginning: boolean;
  sessionTimeoutMs: number;
  heartbeatIntervalMs: number;
  maxBatchSize: number;
  maxBytesPerPartition: number;
  maxBytes: number;
  maxWaitMs: number;
  partitionsConcurrently: number;
}

export interface BatchConfig {
  table: string;
  maxRows: number;
  maxBytes: number;
  flushIntervalMs: number;
  maxBufferedRows: number;
  dedupToken: boolean;
  asyncInsert: boolean;
  retryBaseMs: number;
  retryMaxMs: number;
  unhealthyAfterMs: number;
  insertDelayMs: number;
}

export interface SinkConfig {
  roles: Role[];
  port: number;
  logEnabled: boolean;
  consumer: ConsumerConfig;
  batch: BatchConfig;
  late: { topic: string; groupId: string; table: string; subject: string };
  agg: { topic: string; groupId: string; tables: Record<string, string>; subject: string };
  dlq: { enabled: boolean; topic: string };
  databaseUrl?: string;
  schema: { registryUrl: string; registryTimeoutMs: number; subject: string; acceptJson: boolean };
  valuePath: readonly string[];
  valueField: string;
  lagPollMs: number;
  dlqSizePollMs: number;
  dedupPollMs: number;
  kafka: KafkaClientConfig;
  clickhouse: ChConfig;
  faults: FaultConfig;
}

export function loadConfig(env: Record<string, string | undefined> = process.env): SinkConfig {
  const roles = envList(env, 'SINK_ROLES', ['raw', 'late', 'agg']);
  if (roles.length === 0) configError('SINK_ROLES: no role');
  for (const r of roles) if (!(ROLES as readonly string[]).includes(r)) configError(`SINK_ROLES: unknown role "${r}" (known: ${ROLES.join(', ')})`);

  const maxRows = envInt(env, 'CH_BATCH_MAX_ROWS', 10_000, 1);
  const batch: BatchConfig = {
    table: env.CH_TABLE || 'events_raw',
    maxRows,
    maxBytes: envInt(env, 'CH_BATCH_MAX_BYTES', 16 * 1024 * 1024, 1),
    flushIntervalMs: envInt(env, 'CH_FLUSH_INTERVAL_MS', 1_000, 1),
    maxBufferedRows: envInt(env, 'CH_MAX_BUFFERED_ROWS', 4 * maxRows, 1),
    dedupToken: envBool(env, 'CH_DEDUP_TOKEN', true),
    asyncInsert: envBool(env, 'CH_ASYNC_INSERT', false),
    retryBaseMs: envInt(env, 'CH_RETRY_BASE_MS', 500, 1),
    retryMaxMs: envInt(env, 'CH_RETRY_MAX_MS', 30_000, 1),
    unhealthyAfterMs: envInt(env, 'CH_UNHEALTHY_AFTER_MS', 30_000, 0),
    insertDelayMs: envInt(env, 'DEBUG_INSERT_DELAY_MS', 0, 0),
  };
  if (batch.maxBufferedRows < batch.maxRows) configError('CH_MAX_BUFFERED_ROWS must be >= CH_BATCH_MAX_ROWS');
  if (batch.retryMaxMs < batch.retryBaseMs) configError('CH_RETRY_MAX_MS must be >= CH_RETRY_BASE_MS');
  if (!batch.dedupToken) logger.warn('[config] DEBUG: CH_DEDUP_TOKEN=false: a retried batch is stored twice until a merge collapses it');

  const dlqEnabled = envBool(env, 'SINK_DLQ_ENABLED', true);
  if (dlqEnabled && !env.DATABASE_URL) configError('DATABASE_URL is required (dlq_meta) unless SINK_DLQ_ENABLED=false');
  const valueField = env.AGG_VALUE_FIELD || DEFAULT_VALUE_FIELD;

  return {
    roles: roles as Role[],
    port: envInt(env, 'METRICS_PORT', 8030, 0),
    logEnabled: env.LOG_ENABLED !== 'false',
    consumer: {
      topic: env.CONSUMER_TOPIC || TOPIC_EVENTS_RAW,
      groupId: env.CONSUMER_GROUP_ID || GROUP_SINK_CLICKHOUSE,
      fromBeginning: envBool(env, 'CONSUMER_FROM_BEGINNING', true),
      sessionTimeoutMs: envInt(env, 'CONSUMER_SESSION_TIMEOUT_MS', 30_000, 1),
      heartbeatIntervalMs: envInt(env, 'CONSUMER_HEARTBEAT_INTERVAL_MS', 3_000, 1),
      maxBatchSize: envInt(env, 'CONSUMER_MAX_BATCH_SIZE', 1_000, 1),
      maxBytesPerPartition: envInt(env, 'CONSUMER_MAX_BYTES_PER_PARTITION', 4 * 1024 * 1024, 1),
      maxBytes: envInt(env, 'CONSUMER_MAX_BYTES', 32 * 1024 * 1024, 1),
      maxWaitMs: envInt(env, 'CONSUMER_MAX_WAIT_MS', 500, 1),
      partitionsConcurrently: envInt(env, 'CONSUMER_PARTITIONS_CONCURRENTLY', 6, 1),
    },
    batch,
    late: { topic: env.LATE_TOPIC || TOPIC_EVENTS_LATE, groupId: env.LATE_GROUP_ID || GROUP_SINK_CLICKHOUSE_LATE, table: env.LATE_TABLE || 'late_events', subject: SUBJECT_EVENTS_LATE },
    agg: { topic: env.AGG_TOPIC || TOPIC_AGGREGATES_OUT, groupId: env.AGG_GROUP_ID || GROUP_SINK_CLICKHOUSE_AGG, tables: parseAggTables(env.AGG_TABLES), subject: SUBJECT_AGGREGATES_OUT },
    dlq: { enabled: dlqEnabled, topic: env.DLQ_TOPIC || TOPIC_EVENTS_DLQ },
    databaseUrl: env.DATABASE_URL || undefined,
    schema: {
      registryUrl: env.SCHEMA_REGISTRY_URL || 'http://localhost:8081',
      registryTimeoutMs: envInt(env, 'SCHEMA_REGISTRY_TIMEOUT_MS', 3_000, 1),
      subject: SUBJECT_EVENTS_RAW,
      acceptJson: envBool(env, 'SINK_ACCEPT_JSON', true),
    },
    valueField,
    valuePath: parseValuePath(valueField),
    lagPollMs: envInt(env, 'LAG_POLL_MS', 5_000, 0),
    dlqSizePollMs: envInt(env, 'DLQ_SIZE_POLL_MS', 10_000, 0),
    dedupPollMs: envInt(env, 'DEDUP_POLL_MS', 5_000, 0),
    kafka: { ...loadKafkaClientConfig(env, 'sink-clickhouse'), logLevel: (env.KAFKA_LOG_LEVEL as KafkaClientConfig['logLevel']) || 'error' },
    clickhouse: loadChConfig(env, 'sink-clickhouse'),
    faults: loadFaultConfig(env),
  };
}
