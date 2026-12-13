// ingest-api environment not described in .env.example (Stage 7 config docs; .env.example has the rest):
//   BODY_LIMIT                   default max request body (e.g. 16kb) when the tenant has no max_payload_bytes
//   CONFIG_TOPIC                 the config.changed topic (default config.changed)
//   BATCH_MAX_MESSAGES           micro-batcher: messages per batch (default 500)
//   BATCH_MAX_WAIT_MS            micro-batcher: a batch waits at most this for more messages (default 5)
//   BATCH_MAX_BYTES              micro-batcher: bytes per batch, under the broker message.max.bytes (default 900000)
//   BATCH_MAX_IN_FLIGHT          micro-batcher: batches sent concurrently (default 1: keeps per-tenant order)
//   BATCH_MAX_QUEUE_BYTES        micro-batcher: queued bytes before new requests get 503 (default 67108864; 0 = unbounded, K10 only)
//   KAFKA_IDEMPOTENT             idempotent producer (default true; acks 0/1 need false)
//   KAFKA_ACK_TIMEOUT_MS         a request waits this long for its batch's ack before 503 (default 30000)
//   KAFKA_BREAKER_COOLDOWN_MS    open Kafka breaker: wait this long before a trial batch (default 5000)
//   KAFKA_HEALTH_TIMEOUT_MS      timeout of one background Kafka health check (default 2000)
//   KAFKA_RECONNECT_INITIAL_MS   producer reconnect backoff start (default 500)
//   KAFKA_RECONNECT_MAX_MS       producer reconnect backoff cap (default 10000)
//   IDEM_INFLIGHT_TTL_S          idempotency: an in-progress marker expires after this (default 30)
//   IDEM_BREAKER_COOLDOWN_MS     idempotency breaker: wait this long before a trial call (default 2000)
//   HOT_LIST_POLL_MS             salting: how often the hot-tenant list is re-read (default 5000)
//   USAGE_FLUSH_MS               usage counters flushed to Redis every this many ms (default 100)

import { Global, Module } from '@nestjs/common';
import { directoryUrlFromEnv, readRoutingFromEnv } from '@eventpulse/pg';
import type { ReadRoutingConfig } from '@eventpulse/pg';
import {
  KEY_MODES,
  TOPIC_EVENTS_RAW,
  envBool,
  envEnum,
  envInt,
  loadKafkaClientConfig,
} from '@eventpulse/kafka-config';
import type { KafkaClientConfig, KeyMode } from '@eventpulse/kafka-config';
import { loadFaultConfig } from '@eventpulse/fault-injector';
import type { FaultConfig } from '@eventpulse/fault-injector';
import { IDEMPOTENCY_POLICIES } from '@eventpulse/idempotency';
import type { IdempotencyPolicy } from '@eventpulse/idempotency';
import { redisConfigFromEnv } from '@eventpulse/redis';
import { ringsConfigFromEnv } from '@eventpulse/redis-ring';
import type { RingsEnvConfig } from '@eventpulse/redis-ring';
import type { RedisConfig } from '@eventpulse/redis';
import { cacheConfigFromEnv } from '@eventpulse/cache';
import type { CacheEnvConfig } from '@eventpulse/cache';
import { invalidatorConfigFromEnv } from '@eventpulse/config-invalidator';
import type { InvalidatorEnvConfig } from '@eventpulse/config-invalidator';
import { AUTH_SOURCES, apiKeyCacheConfigFromEnv, parseApiKeys } from '@eventpulse/tenant-auth';
import type { ApiKeyCacheConfig } from '@eventpulse/tenant-auth';
import { tenantConfigCacheConfigFromEnv } from '@eventpulse/tenant-config';
import type { TenantConfigCacheConfig } from '@eventpulse/tenant-config';
import type { AuthSource } from '@eventpulse/tenant-auth';
import { leaseConfigFromEnv, limiterConfigFromEnv, resilientConfigFromEnv } from '@eventpulse/ratelimit';
import type { Algorithm, LeaseEnvConfig, ResilientConfig } from '@eventpulse/ratelimit';
import { parseBytes } from './limits/body-limit.js';
import { configError } from '@eventpulse/lifecycle';
import { logger } from './log.js';

export const CONFIG = Symbol('CONFIG');

function rateLimitConfig(env: NodeJS.ProcessEnv): AppConfig['rateLimit'] {
  const { algorithm } = limiterConfigFromEnv(env);
  const lease = leaseConfigFromEnv(env);
  if (lease.mode === 'lease' && algorithm !== 'token') configError(`LIMITER_MODE=lease needs LIMITER_ALGORITHM=token, got ${algorithm}`);
  return {
    enabled: envBool(env, 'RATE_LIMIT_ENABLED', true),
    algorithm,
    lease,
    // S5-F3 (step 5)
    tenantLabelMax: envInt(env, 'TENANT_LABEL_MAX', 500, 1),
    denyLogSample: envInt(env, 'DENY_LOG_SAMPLE', 1_000, 0),
    usage: envBool(env, 'USAGE_COUNTERS', true),
    usageFlushMs: envInt(env, 'USAGE_FLUSH_MS', 100, 10),
    // S5-F4 (step 6): failure policy, timeout budget, breaker (ADR 0016); ingest defaults to local
    failure: resilientConfigFromEnv(env, 'local'),
  };
}

export const COMPRESSIONS = ['none', 'gzip', 'snappy', 'lz4', 'zstd'] as const;
export type Compression = (typeof COMPRESSIONS)[number];

/**
 * The broker's default message.max.bytes is 1048588 and applies to one record batch per partition.
 * Keeping our batch byte cap under 1 MB keeps us under it whatever the partition split is.
 */
export const MAX_BATCH_BYTES_LIMIT = 1_000_000;

export interface ProducerConfig {
  /** -1 = all in-sync replicas, 1 = leader only, 0 = no ack. Set per producer, not per send. */
  acks: -1 | 0 | 1;
  compression: Compression;
  idempotent: boolean;
  /** librdkafka's own batching delay. 0 by default so the micro-batcher alone decides the batching. */
  lingerMs: number;
  /** librdkafka message.timeout.ms: total time for a message to be delivered, retries included. */
  deliveryTimeoutMs: number;
  /** Broker-side ack timeout for a produce request. */
  ackTimeoutMs: number;
}

export interface BatcherConfig {
  maxMessages: number;
  maxWaitMs: number;
  maxBytes: number;
  /** 0 = unbounded mode (K10): also no byte bound, no breaker, no send timeout / queue expiry. */
  maxQueue: number;
  /** 0 = unbounded. */
  maxQueueBytes: number;
  maxInFlight: number;
  /** Per-send timeout; also the cap on queue wait. */
  sendTimeoutMs: number;
}

export interface BreakerConfig {
  /** Consecutive failed sends that open the breaker. 0 = breaker disabled. */
  failures: number;
  cooldownMs: number;
}

export const SERIALIZATIONS = ['json', 'avro'] as const;
export type Serialization = (typeof SERIALIZATIONS)[number];

/** S3-F7: the value format on events.raw. */
export interface SchemaConfig {
  /** avro (default): registered Avro schema, Confluent wire format. json: the Stage 2 format (C14, transition). */
  serialization: Serialization;
  registryUrl: string;
  registryTimeoutMs: number;
  subject: string;
  /** Startup lookup of the writer schema id: retried with backoff up to this delay between attempts. */
  initRetryMaxMs: number;
}

/** S3-F1: API idempotency (layer 1, Redis). The sink's (tenant_id, event_id) key stays the source of truth. */
export interface IdempotencyConfig {
  enabled: boolean;
  /** Stage 5 (packages/redis): REDIS_MODE=standalone (default, REDIS_URL) | sentinel (REDIS_SENTINELS, "ep-main"). */
  redis: RedisConfig;
  /** = redis.url (standalone address; kept for logs and /debug/stats). */
  redisUrl: string;
  /** Per Redis command; with enableOfflineQueue off, a dead Redis fails within this (or at once). */
  commandTimeoutMs: number;
  connectTimeoutMs: number;
  /** Dedup window of a completed key. */
  ttlS: number;
  /** Lifetime of an in-progress key: frees the key of a request that died. Must exceed KAFKA_SEND_TIMEOUT_MS. */
  inflightTtlS: number;
  /** open: Redis down -> accept without dedup (sink still dedups). closed: Redis down -> 503. */
  policy: IdempotencyPolicy;
  /** Consecutive Redis failures that open the Redis breaker (then the policy applies without a call). 0 = off. */
  breakerFailures: number;
  breakerCooldownMs: number;
  keyPrefix: string;
}

export interface AppConfig {
  port: number;
  apiKeys: Map<string, string>; // key -> tenant (static, AUTH_SOURCE=env or the fallback)
  /** S4-F8 (packages/tenant-auth): env = API_KEYS only (default); postgres = api_keys (DATABASE_URL), API_KEYS as fallback. */
  auth: { source: AuthSource; databaseUrl?: string; cacheTtlMs: number; /** S6-F2: cache origin reads on the replica when fresh */ readRouting: ReadRoutingConfig };
  /**
   * S5-F5 (packages/cache, packages/config-invalidator): tenant config (cfg:{tenant}) and API keys (key:{sha256})
   * through L1 + redis-cache, invalidated by config.changed. Needs DATABASE_URL; without it only API_KEYS work.
   */
  cache: { shared: CacheEnvConfig; cfg: TenantConfigCacheConfig; keys: ApiKeyCacheConfig; invalidator: InvalidatorEnvConfig; pgPoolMax: number };
  bodyLimit: string;
  /** BODY_LIMIT in bytes: the hard ceiling of every tenant's max_payload_bytes. */
  bodyLimitBytes: number;
  /**
   * S5-F1 (step 4): per-tenant token bucket before the body is parsed. RATE_LIMIT_ENABLED (true), LIMITER_ALGORITHM
   * (token), LIMITER_MODE direct | lease (+ LEASE_*). Disabled = the payload cap still applies.
   */
  /** S5-F10 (step 7). INGEST_MAX_INFLIGHT: node-wide (0 = off); TENANT_BULKHEAD: limits.max_inflight per tenant. */
  isolation: { maxInflight: number; tenantBulkhead: boolean };
  rateLimit: {
    enabled: boolean;
    algorithm: Algorithm;
    lease: LeaseEnvConfig;
    /** TENANT_LABEL_MAX: distinct tenant label values per metric; the rest are __other__. */
    tenantLabelMax: number;
    /** DENY_LOG_SAMPLE: log 1 denial in N (0 = never), and at most one line per tenant per second. */
    denyLogSample: number;
    /** USAGE_COUNTERS: durable per-tenant daily counters usage:{tenant}:<yyyymmdd> in REDIS_URL. */
    usage: boolean;
    usageFlushMs: number;
    failure: ResilientConfig;
  };
  logEnabled: boolean;
  retryAfterS: number;
  kafka: KafkaClientConfig;
  producer: ProducerConfig;
  batcher: BatcherConfig;
  breaker: BreakerConfig;
  /** Max wait for the first Kafka connection at startup before the API starts anyway and keeps retrying. */
  startupWaitMs: number;
  reconnectInitialMs: number;
  reconnectMaxMs: number;
  /** On SIGTERM, how long drain() may wait for Kafka before the remaining requests get 503. */
  shutdownDrainTimeoutMs: number;
  /** librdkafka statistics interval for the client metrics (S2-F6). 0 = off. */
  statsIntervalMs: number;
  /** Background Kafka health check (drives readiness and the breaker). intervalMs 0 = off. */
  health: { intervalMs: number; timeoutMs: number; minIsr: number };
  keyMode: KeyMode;
  /** events.raw unless overridden (KAFKA_TOPIC); e2e tests write to a throw-away topic, never to events.raw. */
  topic: string;
  idempotency: IdempotencyConfig;
  /**
   * S6-F5 (step 5a): limiter buckets on the "limiter" ring (redis-rl-*), the cache L2 on the "cache" ring
   * (redis-cache-*); REDIS_RINGS=off = the Stage 5 single nodes. Idempotency keys and usage counters stay on ep-main.
   */
  rings: RingsEnvConfig;
  /** S6-F5 (step 5c): SHARDING (default true): tenant config and API keys read on the tenant's shard (directory). */
  sharding: boolean;
  /**
   * S6-F7 (step 7a): hot-tenant salting. SALTING (default true): a tenant in the directory's hot list is keyed
   * tenant:bucket on events.raw (KAFKA_KEY_MODE=tenant only). HOT_LIST_POLL_MS (default 5000): the lost-event safety
   * net (config.changed kind=hot_list refreshes at once when the invalidation consumer runs). DIRECTORY_URL (or derived
   * from DATABASE_URL): where the list is; none known = no salting.
   */
  salting: { enabled: boolean; pollMs: number; directoryUrl?: string };
  schema: SchemaConfig;
  /** Debug-only crash points api:* (packages/fault-injector), need DEBUG_FAULTS=true. */
  faults: FaultConfig;
  /** S3-F8 clock-skew bounds on occurred_at vs received_at (inclusive limits). */
  eventTime: { maxFutureS: number; maxPastDays: number };
}

// Called from a provider factory (not at import time) so tests can set env first.
export function loadConfig(env: Record<string, string | undefined> = process.env): AppConfig {
  const apiKeys = parseApiKeys(env.API_KEYS);
  const authSource = envEnum(env, 'AUTH_SOURCE', AUTH_SOURCES, 'env');
  if (authSource === 'env' && apiKeys.size === 0) configError('API_KEYS must define at least one key:tenant');
  if (authSource === 'postgres' && !env.DATABASE_URL) configError('AUTH_SOURCE=postgres needs DATABASE_URL (api_keys)');

  const acks = envInt(env, 'KAFKA_ACKS', -1);
  if (acks !== -1 && acks !== 0 && acks !== 1) configError('KAFKA_ACKS must be -1, 0 or 1');
  const idempotent = envBool(env, 'KAFKA_IDEMPOTENT', true);
  if (idempotent && acks !== -1) {
    configError('KAFKA_IDEMPOTENT=true requires KAFKA_ACKS=-1 (set KAFKA_IDEMPOTENT=false to try acks 0/1)');
  }

  const batcher: BatcherConfig = {
    maxMessages: envInt(env, 'BATCH_MAX_MESSAGES', 500, 1),
    maxWaitMs: envInt(env, 'BATCH_MAX_WAIT_MS', 5, 0),
    maxBytes: envInt(env, 'BATCH_MAX_BYTES', 900_000, 1),
    maxQueue: envInt(env, 'BATCH_MAX_QUEUE', 10_000, 0),
    maxQueueBytes: envInt(env, 'BATCH_MAX_QUEUE_BYTES', 64 * 1024 * 1024, 0),
    maxInFlight: envInt(env, 'BATCH_MAX_IN_FLIGHT', 1, 1),
    sendTimeoutMs: envInt(env, 'KAFKA_SEND_TIMEOUT_MS', 5_000, 0),
  };
  const unbounded = batcher.maxQueue === 0;
  if (unbounded) {
    // K10 compares a truly unbounded queue with the bounded one. Every bound must go, including the send
    // timeout: it also expires queued messages, which would silently cap the queue at about rate x timeout.
    batcher.maxQueueBytes = 0;
    batcher.sendTimeoutMs = 0;
    logger.warn(
      '[config] WARNING: BATCH_MAX_QUEUE=0 = UNBOUNDED mode: no queue limit (count or bytes), no circuit breaker, ' +
        'no send timeout / queue expiry. Memory is NOT bounded while Kafka is down. Use only for experiment K10.',
    );
  }
  const breaker: BreakerConfig = {
    failures: unbounded ? 0 : envInt(env, 'KAFKA_BREAKER_FAILURES', 3, 0),
    cooldownMs: envInt(env, 'KAFKA_BREAKER_COOLDOWN_MS', 5_000, 1),
  };
  if (batcher.maxBytes > MAX_BATCH_BYTES_LIMIT) {
    configError(`BATCH_MAX_BYTES must be <= ${MAX_BATCH_BYTES_LIMIT} (broker message.max.bytes)`);
  }

  const redis = redisConfigFromEnv(env);
  const idempotency: IdempotencyConfig = {
    enabled: envBool(env, 'IDEM_ENABLED', true),
    redis,
    redisUrl: redis.url,
    commandTimeoutMs: redis.commandTimeoutMs,
    connectTimeoutMs: redis.connectTimeoutMs,
    ttlS: envInt(env, 'IDEM_TTL_S', 3_600, 1), // 1 h: covers client retry horizons; sizing in ADR 0004
    inflightTtlS: envInt(env, 'IDEM_INFLIGHT_TTL_S', 30, 1),
    policy: envEnum(env, 'IDEM_FAILURE_POLICY', IDEMPOTENCY_POLICIES, 'open'),
    breakerFailures: envInt(env, 'IDEM_BREAKER_FAILURES', 5, 0),
    breakerCooldownMs: envInt(env, 'IDEM_BREAKER_COOLDOWN_MS', 2_000, 1),
    keyPrefix: env.IDEM_KEY_PREFIX || 'idem',
  };
  if (idempotency.inflightTtlS > idempotency.ttlS) configError('IDEM_INFLIGHT_TTL_S must be <= IDEM_TTL_S');
  if (!/^[A-Za-z0-9_.-]{1,32}$/.test(idempotency.keyPrefix)) configError('IDEM_KEY_PREFIX must be 1-32 of [A-Za-z0-9_.-]');
  if (idempotency.enabled && batcher.sendTimeoutMs > 0 && idempotency.inflightTtlS * 1000 <= batcher.sendTimeoutMs) {
    // A request may hold its inflight key for up to the send timeout; a shorter TTL would let a retry produce a
    // second copy while the first is still waiting for its ack.
    configError('IDEM_INFLIGHT_TTL_S must be longer than KAFKA_SEND_TIMEOUT_MS');
  }

  return {
    port: envInt(env, 'PORT', 8000, 0),
    apiKeys,
    auth: { source: authSource, databaseUrl: env.DATABASE_URL || undefined, cacheTtlMs: envInt(env, 'AUTH_CACHE_TTL_MS', 30_000, 0), readRouting: readRoutingFromEnv(env) },
    cache: {
      shared: cacheConfigFromEnv(env),
      cfg: tenantConfigCacheConfigFromEnv(env),
      keys: apiKeyCacheConfigFromEnv(env),
      invalidator: invalidatorConfigFromEnv(env),
      pgPoolMax: envInt(env, 'CACHE_PG_POOL_MAX', 4, 1),
    },
    bodyLimit: env.BODY_LIMIT || '64kb',
    bodyLimitBytes: parseBytes(env.BODY_LIMIT || '64kb'),
    rateLimit: rateLimitConfig(env),
    rings: ringsConfigFromEnv(env),
    sharding: envBool(env, 'SHARDING', true),
    salting: { enabled: envBool(env, 'SALTING', true), pollMs: envInt(env, 'HOT_LIST_POLL_MS', 5_000, 0), directoryUrl: directoryUrlFromEnv(env as NodeJS.ProcessEnv) },
    isolation: { maxInflight: envInt(env, 'INGEST_MAX_INFLIGHT', 4_096, 0), tenantBulkhead: envBool(env, 'TENANT_BULKHEAD', true) },
    logEnabled: env.LOG_ENABLED === 'true',
    retryAfterS: envInt(env, 'RETRY_AFTER_S', 1, 0),
    kafka: loadKafkaClientConfig(env, 'ingest-api'),
    producer: {
      acks: acks as -1 | 0 | 1,
      compression: envEnum(env, 'KAFKA_COMPRESSION', COMPRESSIONS, 'none'),
      idempotent,
      lingerMs: envInt(env, 'KAFKA_LINGER_MS', 0, 0),
      deliveryTimeoutMs: envInt(env, 'KAFKA_DELIVERY_TIMEOUT_MS', 30_000, 1),
      ackTimeoutMs: envInt(env, 'KAFKA_ACK_TIMEOUT_MS', 30_000, 1),
    },
    batcher,
    breaker,
    startupWaitMs: envInt(env, 'KAFKA_STARTUP_WAIT_MS', 10_000, 0),
    reconnectInitialMs: envInt(env, 'KAFKA_RECONNECT_INITIAL_MS', 500, 1),
    reconnectMaxMs: envInt(env, 'KAFKA_RECONNECT_MAX_MS', 10_000, 1),
    shutdownDrainTimeoutMs: envInt(env, 'SHUTDOWN_DRAIN_TIMEOUT_MS', 10_000, 0),
    statsIntervalMs: envInt(env, 'KAFKA_STATS_INTERVAL_MS', 5_000, 0),
    health: {
      intervalMs: envInt(env, 'KAFKA_HEALTH_INTERVAL_MS', 2_000, 0),
      timeoutMs: envInt(env, 'KAFKA_HEALTH_TIMEOUT_MS', 2_000, 1),
      // acks=all needs min.insync.replicas (2) in-sync copies to accept a write; acks 0/1 only need a leader.
      minIsr: envInt(env, 'KAFKA_HEALTH_MIN_ISR', acks === -1 ? 2 : 1, 1),
    },
    keyMode: envEnum(env, 'KAFKA_KEY_MODE', KEY_MODES, 'tenant'),
    topic: env.KAFKA_TOPIC || TOPIC_EVENTS_RAW,
    idempotency,
    schema: {
      serialization: envEnum(env, 'SERIALIZATION', SERIALIZATIONS, 'avro'),
      registryUrl: env.SCHEMA_REGISTRY_URL || 'http://localhost:8081',
      registryTimeoutMs: envInt(env, 'SCHEMA_REGISTRY_TIMEOUT_MS', 2_000, 1),
      subject: env.SCHEMA_SUBJECT || 'events.raw-value',
      initRetryMaxMs: envInt(env, 'SCHEMA_INIT_RETRY_MAX_MS', 5_000, 1),
    },
    faults: loadFaultConfig(env),
    eventTime: {
      maxFutureS: envInt(env, 'OCCURRED_AT_MAX_FUTURE_S', 300, 0),
      maxPastDays: envInt(env, 'OCCURRED_AT_MAX_PAST_DAYS', 365, 1),
    },
  };
}

let preloaded: AppConfig | undefined;
/** main.ts loads the config once (every error collected, exit 78: packages/lifecycle) and hands it to the module. */
export function preloadConfig(c: AppConfig): void {
  preloaded = c;
}

@Global()
@Module({
  providers: [{ provide: CONFIG, useFactory: () => preloaded ?? loadConfig() }],
  exports: [CONFIG],
})
export class ConfigModule {}
