import { Global, Module } from '@nestjs/common';
import {
  GROUP_SINK_POSTGRES,
  TOPIC_EVENTS_DLQ,
  TOPICS_EVENTS_RETRY,
  TOPIC_EVENTS_RAW,
  envBool,
  envEnum,
  envInt,
  loadKafkaClientConfig,
} from '@eventpulse/kafka-config';
import type { KafkaClientConfig } from '@eventpulse/kafka-config';
import { loadFaultConfig } from '@eventpulse/fault-injector';
import { JITTERS, parseClassifierOverride, validateTierPolicy } from '@eventpulse/retry';
import type { ErrorClass, Jitter } from '@eventpulse/retry';
import type { FaultConfig } from '@eventpulse/fault-injector';

export const CONFIG = Symbol('CONFIG');

export const ASSIGNORS = ['roundRobin', 'range', 'cooperativeSticky'] as const;
export const SINK_ROLES = ['main', 'retry', 'both'] as const;
export type SinkRole = (typeof SINK_ROLES)[number];
/** C12: how a chunk that failed for a row-level reason is split to find the bad rows. */
export const ISOLATIONS = ['bisect', 'per-row'] as const;
export type Isolation = (typeof ISOLATIONS)[number];

/** S3-F5: retry tiers. */
export interface RetryTiersConfig {
  /** false = Stage 2 behavior: in-process retries (SINK_MAX_RETRIES) then DLQ; TRANSIENT_RECORD blocks. */
  enabled: boolean;
  topics: string[];
  delaysMs: number[];
  jitter: Jitter;
  /** Records per second that may go to the retry tiers before the consumer switches to pausing (0 = unlimited). */
  maxRatePerS: number;
  /** A whole chunk failing with TRANSIENT_RECORD is retried in-process this many times before isolation. */
  inProcessAttempts: number;
  groupId: string;
}
export type Assignor = (typeof ASSIGNORS)[number];

export interface ConsumerConfig {
  groupId: string;
  /** events.raw unless overridden (CONSUMER_TOPIC); tests use a throw-away topic per run. */
  topic: string;
  /** true = 'earliest' when the group has no committed offset (a new group does not skip data). */
  fromBeginning: boolean;
  sessionTimeoutMs: number;
  heartbeatIntervalMs: number;
  /** Max time to rejoin on a rebalance; with this client it also sets the max processing time per batch. */
  rebalanceTimeoutMs: number;
  /** Bounded prefetch: bytes fetched per partition / per request. */
  maxBytesPerPartition: number;
  maxBytes: number;
  maxWaitMs: number;
  /** Max messages handed to one eachBatch call (librdkafka-side 'js.consumer.max.batch.size'). */
  maxBatchSize: number;
  partitionsConcurrently: number;
  assignor: Assignor;
}

export interface AppConfig {
  port: number;
  databaseUrl: string;
  pgPoolMax: number;
  pgConnTimeoutMs: number;
  pgStatementTimeoutMs: number;
  kafka: KafkaClientConfig;
  consumer: ConsumerConfig;
  sink: {
    maxRows: number;
    processingDelayMs: number;
    /** K8: delay only this many chunks (0 = every chunk), after skipping the first `delaySkipChunks`. */
    delayChunks: number;
    delaySkipChunks: number;
    /** K5 (debug-only): false = plain INSERT into dedupTable, so a reprocessed row is stored twice. */
    dedup: boolean;
    dedupTable: string;
    /** C12: bisect (default: halves until the bad rows are alone) | per-row (one transaction per row of the chunk). */
    isolation: Isolation;
  };
  /** How often the group lag is polled for /metrics and /debug/stats (S2-F6). 0 = off. */
  lagPollMs: number;
  /** S2-F4 poison handling. */
  retry: {
    dlqEnabled: boolean;
    dlqTopic: string;
    maxRetries: number;
    baseMs: number;
    maxMs: number;
    transientWindowMs: number;
    pauseMs: number;
  };
  faults: FaultConfig;
  /** main = events.raw only, retry = the retry tiers only, both (default) = one process does both. */
  role: SinkRole;
  retryTiers: RetryTiersConfig;
  /** Debug-only (C9): CLASSIFIER_OVERRIDE=<code>=<CLASS>,... forces error codes into classes. */
  classifierOverride: Map<string, ErrorClass>;
  /** How often dlq_meta is counted for ep_dlq_size / ep_dlq_oldest_unreplayed_age_seconds (0 = off). */
  dlqSizePollMs: number;
  /** S3-F7: Avro decoding. */
  schema: {
    registryUrl: string;
    registryTimeoutMs: number;
    subject: string;
    /** Stage 2 JSON values are still accepted (default true: replaying old data must keep working). */
    acceptJson: boolean;
  };
}

// Called from a provider factory (not at import time) so tests can set env first.
export function loadConfig(env: Record<string, string | undefined> = process.env): AppConfig {
  const databaseUrl = env.DATABASE_URL;
  if (!databaseUrl) throw new Error('DATABASE_URL is required');

  const consumer: ConsumerConfig = {
    groupId: env.CONSUMER_GROUP_ID || GROUP_SINK_POSTGRES,
    topic: env.CONSUMER_TOPIC || TOPIC_EVENTS_RAW,
    fromBeginning: envBool(env, 'CONSUMER_FROM_BEGINNING', true),
    sessionTimeoutMs: envInt(env, 'CONSUMER_SESSION_TIMEOUT_MS', 45_000, 1),
    heartbeatIntervalMs: envInt(env, 'CONSUMER_HEARTBEAT_INTERVAL_MS', 3_000, 1),
    rebalanceTimeoutMs: envInt(env, 'CONSUMER_REBALANCE_TIMEOUT_MS', 60_000, 1),
    maxBytesPerPartition: envInt(env, 'CONSUMER_MAX_BYTES_PER_PARTITION', 1_048_576, 1),
    maxBytes: envInt(env, 'CONSUMER_MAX_BYTES', 10_485_760, 1),
    maxWaitMs: envInt(env, 'CONSUMER_MAX_WAIT_MS', 500, 0),
    maxBatchSize: envInt(env, 'CONSUMER_MAX_BATCH_SIZE', 1000, 1),
    partitionsConcurrently: envInt(env, 'CONSUMER_PARTITIONS_CONCURRENTLY', 1, 1),
    assignor: envEnum(env, 'CONSUMER_ASSIGNOR', ASSIGNORS, 'roundRobin'),
  };
  if (consumer.heartbeatIntervalMs >= consumer.sessionTimeoutMs) {
    throw new Error('CONSUMER_HEARTBEAT_INTERVAL_MS must be lower than CONSUMER_SESSION_TIMEOUT_MS');
  }

  const pgPoolMax = envInt(env, 'PG_POOL_MAX', 5, 1);
  if (consumer.partitionsConcurrently > pgPoolMax) {
    // Each concurrently processed partition holds one connection during its transaction.
    throw new Error('CONSUMER_PARTITIONS_CONCURRENTLY must be <= PG_POOL_MAX');
  }

  // FAULTS / FAULT_ERRORS / CRASH_AT (Stage 2 form): debug-only, need DEBUG_FAULTS=true (packages/fault-injector).
  const faults: FaultConfig = loadFaultConfig(env);

  // K5: SINK_DEDUP=false turns off ON CONFLICT and writes to a copy of the table with no primary key.
  const dedup = envBool(env, 'SINK_DEDUP', true);
  if (!dedup && !envBool(env, 'DEBUG_FAULTS', false)) {
    throw new Error('SINK_DEDUP=false needs DEBUG_FAULTS=true (it is a debug-only switch for experiment K5)');
  }

  const retry = {
    dlqEnabled: envBool(env, 'SINK_DLQ_ENABLED', true),
    dlqTopic: env.SINK_DLQ_TOPIC || TOPIC_EVENTS_DLQ,
    maxRetries: envInt(env, 'SINK_MAX_RETRIES', 3, 0),
    baseMs: envInt(env, 'SINK_RETRY_BASE_MS', 100, 1),
    maxMs: envInt(env, 'SINK_RETRY_MAX_MS', 5_000, 1),
    transientWindowMs: envInt(env, 'SINK_TRANSIENT_RETRY_WINDOW_MS', 20_000, 0),
    pauseMs: envInt(env, 'SINK_PAUSE_MS', 5_000, 1),
  };
  if (retry.baseMs > retry.maxMs) throw new Error('SINK_RETRY_BASE_MS must be <= SINK_RETRY_MAX_MS');
  if (retry.transientWindowMs + retry.maxMs >= consumer.rebalanceTimeoutMs) {
    // One eachBatch call must finish within the rebalance timeout (it is also the max poll interval).
    throw new Error('SINK_TRANSIENT_RETRY_WINDOW_MS + SINK_RETRY_MAX_MS must be < CONSUMER_REBALANCE_TIMEOUT_MS');
  }

  const tierTopics = (env.RETRY_TOPICS || TOPICS_EVENTS_RETRY.join(',')).split(',').map((s) => s.trim()).filter(Boolean);
  const tierDelays = (env.RETRY_TIER_DELAYS_MS || '5000,60000,600000').split(',').map((s) => Number(s.trim()));
  const maxAttempts = envInt(env, 'RETRY_MAX_ATTEMPTS', tierTopics.length, 1);
  if (maxAttempts > tierTopics.length) throw new Error(`RETRY_MAX_ATTEMPTS=${maxAttempts} but only ${tierTopics.length} RETRY_TOPICS`);
  const retryTiers: RetryTiersConfig = {
    enabled: envBool(env, 'RETRY_TOPICS_ENABLED', true),
    topics: tierTopics.slice(0, maxAttempts),
    delaysMs: tierDelays.slice(0, maxAttempts),
    jitter: envEnum(env, 'RETRY_JITTER', JITTERS, 'equal'),
    maxRatePerS: envInt(env, 'RETRY_MAX_RATE_PER_S', 100, 0),
    inProcessAttempts: envInt(env, 'RETRY_INPROCESS_ATTEMPTS', 2, 0),
    groupId: env.RETRY_GROUP_ID || `${consumer.groupId}-retry`,
  };
  validateTierPolicy(retryTiers);
  if (retryTiers.topics.includes(consumer.topic)) throw new Error('RETRY_TOPICS must not include CONSUMER_TOPIC');
  const classifierOverride = parseClassifierOverride(env.CLASSIFIER_OVERRIDE);
  if (classifierOverride.size > 0 && !envBool(env, 'DEBUG_FAULTS', false)) {
    throw new Error('CLASSIFIER_OVERRIDE needs DEBUG_FAULTS=true (it is a debug-only switch for experiment C9)');
  }

  return {
    port: envInt(env, 'METRICS_PORT', 8001, 0),
    databaseUrl,
    pgPoolMax,
    pgConnTimeoutMs: envInt(env, 'PG_CONN_TIMEOUT_MS', 2000, 0),
    pgStatementTimeoutMs: envInt(env, 'PG_STATEMENT_TIMEOUT_MS', 10_000, 0),
    kafka: loadKafkaClientConfig(env, 'consumer-sink'),
    consumer,
    sink: {
      maxRows: envInt(env, 'SINK_MAX_ROWS', 1000, 1),
      processingDelayMs: envInt(env, 'SINK_PROCESSING_DELAY_MS', 0, 0),
      delayChunks: envInt(env, 'SINK_PROCESSING_DELAY_CHUNKS', 0, 0),
      delaySkipChunks: envInt(env, 'SINK_PROCESSING_DELAY_SKIP_CHUNKS', 0, 0),
      dedup,
      dedupTable: env.SINK_NODEDUP_TABLE || 'events_nodedup',
      isolation: envEnum(env, 'SINK_ISOLATION', ISOLATIONS, 'bisect'),
    },
    faults,
    retry,
    role: envEnum(env, 'SINK_ROLE', SINK_ROLES, 'both'),
    retryTiers,
    classifierOverride,
    dlqSizePollMs: envInt(env, 'DLQ_SIZE_POLL_MS', 10_000, 0),
    schema: {
      registryUrl: env.SCHEMA_REGISTRY_URL || 'http://localhost:8081',
      registryTimeoutMs: envInt(env, 'SCHEMA_REGISTRY_TIMEOUT_MS', 2_000, 1),
      subject: env.SCHEMA_SUBJECT || 'events.raw-value',
      acceptJson: envBool(env, 'SINK_ACCEPT_JSON', true),
    },
    lagPollMs: envInt(env, 'LAG_POLL_MS', 2_000, 0),
  };
}

@Global()
@Module({
  providers: [{ provide: CONFIG, useFactory: () => loadConfig() }],
  exports: [CONFIG],
})
export class ConfigModule {}
