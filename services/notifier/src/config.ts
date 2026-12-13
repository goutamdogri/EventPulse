// notifier env (S5-F8, step 9b).
//
//   DATABASE_URL                     action_log, actions, webhook_endpoints, tenants (auto-disable), outbox
//   PORT                             HTTP: /healthz /readyz /metrics /debug/stats /debug/faults (default 8070)
//   ACTIONS_TOPIC / NOTIFIER_GROUP_ID   actions.pending / notifier (manual commits, at least once)
//   NOTIFIER_PARTITIONS_CONCURRENTLY partitions processed at once (default 3); actions of a partition run concurrently
//   NOTIFIER_FETCH_MAX_WAIT_MS       how long a fetch waits for more data (100): it adds to every alert's latency
//   CONFIG_TOPIC                     config.changed: kind=endpoint invalidates the endpoint cache (own group per process)
//   WEBHOOK_CONNECT_TIMEOUT_MS       TCP / TLS connect timeout (2000); the endpoint's timeout_ms bounds the rest
//   WEBHOOK_MAX_RESPONSE_BYTES       response body read cap (65536), then the request is aborted
//   9c: ACTION_RETRY_TOPICS / ACTION_RETRY_DELAYS_MS   actions.retry.1..3 / 10000,60000,300000 (full jitter); a
//       receiver's Retry-After (429 / 503) raises the tier's not_before, capped at NOTIFIER_RETRY_AFTER_MAX_MS (1 h)
//   NOTIFIER_RETRY_GROUP_PREFIX      one consumer group per tier: <prefix><n> (notifier-retry-)
//   ACTION_DLQ_TOPIC                 dead letters (actions.dlq; dlq_meta rows, source_group = the notifier group)
//   ACTION_MAX_AGE_MS                older actions go to the DLQ as expired, deferred ones included (86400000)
//   BREAKER_FAILURES / BREAKER_ERROR_RATE / BREAKER_WINDOW_MS / BREAKER_MIN_CALLS   per endpoint: open after 5 transient
//       failures in a row or > 50 % over 60 s (at least 10 attempts)
//   BREAKER_OPEN_MS / BREAKER_MAX_OPEN_MS   half-open after 30 s, doubling per failed probe up to 300 s; one probe
//   NOTIFIER_WORKERS                 deliveries in flight in this process (32): the consumers wait for a worker
//   NOTIFIER_MAX_DELAYED             tier records held in memory until due (10000); beyond it the partition pauses
//   CAP_DEFER_MS                     an action over its endpoint / tenant cap goes to tier 1 due in this long (1000),
//                                    doubled per deferral of that record up to 30 s, jittered
//   TENANT_ACTION_CONCURRENCY_DEFAULT  when the tenant has no tenant_limits row (4); cached TENANT_CAP_CACHE_MS (60000)
//   NOTIFIER_INSTANCE                its name in endpoint_breaker_state (hostname-pid)
//   ENDPOINT_GONE_DISABLE            consecutive 410s that disable an endpoint (3; 0 = never)
//   ENDPOINT_LABEL_MAX               distinct endpoint label values per metric, the rest __other__ (100)
//   ENDPOINT_CACHE_TTL_MS            endpoint cache TTL (60000), invalidated earlier by config.changed
//   10 (S5-F9): WEBHOOK_SECRET_KEY (required: every webhook is signed), WEBHOOK_ALLOW_HTTP / WEBHOOK_ALLOWED_PORTS /
//       WEBHOOK_DENY_CIDRS / WEBHOOK_ALLOW_CIDRS (dev only) / WEBHOOK_MAX_REDIRECTS (2) / WEBHOOK_FAKE_DNS (tests only):
//       packages/ssrf-guard, checked at connect time and on every redirect hop
//   SCHEMA_REGISTRY_URL, KAFKA_*, LOG_ENABLED, DEBUG_FAULTS / FAULTS (notifier:* crash points)
//
// Also read (Stage 7 config docs):
//   ACTION_RETRY_DELAYS_MS             delay of each retry tier, comma list (default 10000,60000,300000; one per ACTION_RETRY_TOPICS)
//   NOTIFIER_PARTITIONS_CONCURRENTLY   partitions processed concurrently per consumer (default 3)
//   NOTIFIER_RETRY_AFTER_MAX_MS        a webhook's Retry-After is honoured up to this (default 3600000)
//   TENANT_CAP_CACHE_MS                per-tenant concurrency caps cached this long (default 60000)
import { hostname } from 'node:os';
import { readRoutingFromEnv } from '@eventpulse/pg';
import type { ReadRoutingConfig } from '@eventpulse/pg';
import { envBool, envInt, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import type { KafkaClientConfig } from '@eventpulse/kafka-config';
import { GROUP_NOTIFIER, GROUP_NOTIFIER_RETRY_PREFIX, TOPICS_ACTIONS_RETRY, TOPIC_ACTIONS_DLQ, TOPIC_ACTIONS_PENDING, envList } from '@eventpulse/kafka-config';
import { validateTierPolicy } from '@eventpulse/retry';
import type { TierPolicy } from '@eventpulse/retry';
import { loadFaultConfig } from '@eventpulse/fault-injector';
import type { FaultConfig } from '@eventpulse/fault-injector';
import { TOPIC_CONFIG_CHANGED } from '@eventpulse/outbox';
import { loadResolver, loadSsrfPolicy } from '@eventpulse/ssrf-guard';
import type { Resolver, SsrfPolicy } from '@eventpulse/ssrf-guard';
import { parseMasterKey } from '@eventpulse/webhook-signing';
import type { MasterKey } from '@eventpulse/webhook-signing';
import { configError } from '@eventpulse/lifecycle';

export interface NotifierConfig {
  databaseUrl: string;
  /** S6-F2: tolerant reads (endpoint lookups, gauges) on the replica when fresh (packages/pg readRoutingFromEnv). */
  readRouting: ReadRoutingConfig;
  /** S6-F5 (step 5c): SHARDING (default true): tenant tables on their shards via the directory. */
  sharding: boolean;
  shardMapPollMs: number;
  port: number;
  topic: string;
  groupId: string;
  partitionsConcurrently: number;
  fetchMaxWaitMs: number;
  configTopic: string;
  configGroupId: string;
  connectTimeoutMs: number;
  maxResponseBytes: number;
  tiers: TierPolicy;
  retryGroupPrefix: string;
  retryAfterMaxMs: number;
  dlqTopic: string;
  maxAgeMs: number;
  breaker: { failures: number; errorRate: number; windowMs: number; minCalls: number; openMs: number; maxOpenMs: number };
  workers: number;
  maxDelayed: number;
  capDeferMs: number;
  tenantConcurrencyDefault: number;
  tenantCapCacheMs: number;
  instance: string;
  goneDisable: number;
  endpointLabelMax: number;
  endpointCacheTtlMs: number;
  registryUrl: string;
  /** S5-F9 */
  webhookSecretKey: MasterKey;
  ssrf: SsrfPolicy;
  resolver: Resolver;
  kafka: KafkaClientConfig;
  logEnabled: boolean;
  faults: FaultConfig;
}

export function loadConfig(env: Record<string, string | undefined> = process.env): NotifierConfig {
  const databaseUrl = env.DATABASE_URL;
  if (!databaseUrl) configError('DATABASE_URL is required');
  return {
    databaseUrl,
    readRouting: readRoutingFromEnv(env),
    sharding: envBool(env, 'SHARDING', true),
    shardMapPollMs: envInt(env, 'SHARD_MAP_POLL_MS', 5_000, 100),
    port: envInt(env, 'PORT', 8070, 0),
    topic: env.ACTIONS_TOPIC || TOPIC_ACTIONS_PENDING,
    groupId: env.NOTIFIER_GROUP_ID || GROUP_NOTIFIER,
    partitionsConcurrently: envInt(env, 'NOTIFIER_PARTITIONS_CONCURRENTLY', 3, 1),
    fetchMaxWaitMs: envInt(env, 'NOTIFIER_FETCH_MAX_WAIT_MS', 100, 1),
    configTopic: env.CONFIG_TOPIC || TOPIC_CONFIG_CHANGED,
    configGroupId: env.NOTIFIER_CONFIG_GROUP_ID || `notifier-config-${hostname()}-${process.pid}`,
    connectTimeoutMs: envInt(env, 'WEBHOOK_CONNECT_TIMEOUT_MS', 2_000, 1),
    maxResponseBytes: envInt(env, 'WEBHOOK_MAX_RESPONSE_BYTES', 65_536, 0),
    tiers: tierPolicy(env),
    retryGroupPrefix: env.NOTIFIER_RETRY_GROUP_PREFIX || GROUP_NOTIFIER_RETRY_PREFIX,
    retryAfterMaxMs: envInt(env, 'NOTIFIER_RETRY_AFTER_MAX_MS', 3_600_000, 0),
    dlqTopic: env.ACTION_DLQ_TOPIC || TOPIC_ACTIONS_DLQ,
    maxAgeMs: envInt(env, 'ACTION_MAX_AGE_MS', 86_400_000, 0),
    breaker: {
      failures: envInt(env, 'BREAKER_FAILURES', 5, 0),
      errorRate: Number(env.BREAKER_ERROR_RATE ?? 0.5),
      windowMs: envInt(env, 'BREAKER_WINDOW_MS', 60_000, 100),
      minCalls: envInt(env, 'BREAKER_MIN_CALLS', 10, 1),
      openMs: envInt(env, 'BREAKER_OPEN_MS', 30_000, 1),
      maxOpenMs: envInt(env, 'BREAKER_MAX_OPEN_MS', 300_000, 1),
    },
    workers: envInt(env, 'NOTIFIER_WORKERS', 32, 1),
    maxDelayed: envInt(env, 'NOTIFIER_MAX_DELAYED', 10_000, 1),
    capDeferMs: envInt(env, 'CAP_DEFER_MS', 1_000, 0),
    tenantConcurrencyDefault: envInt(env, 'TENANT_ACTION_CONCURRENCY_DEFAULT', 4, 1),
    tenantCapCacheMs: envInt(env, 'TENANT_CAP_CACHE_MS', 60_000, 0),
    instance: env.NOTIFIER_INSTANCE || `${hostname()}-${process.pid}`,
    goneDisable: envInt(env, 'ENDPOINT_GONE_DISABLE', 3, 0),
    endpointLabelMax: envInt(env, 'ENDPOINT_LABEL_MAX', 100, 1),
    endpointCacheTtlMs: envInt(env, 'ENDPOINT_CACHE_TTL_MS', 60_000, 0),
    registryUrl: env.SCHEMA_REGISTRY_URL || 'http://localhost:8081',
    webhookSecretKey: parseMasterKey(env.WEBHOOK_SECRET_KEY),
    ssrf: loadSsrfPolicy(env),
    resolver: loadResolver(env),
    kafka: { ...loadKafkaClientConfig(env, 'notifier'), logLevel: (env.KAFKA_LOG_LEVEL as KafkaClientConfig['logLevel']) || 'error' },
    logEnabled: env.LOG_ENABLED === 'true',
    faults: loadFaultConfig(env),
  };
}

function tierPolicy(env: Record<string, string | undefined>): TierPolicy {
  const topics = envList(env, 'ACTION_RETRY_TOPICS', [...TOPICS_ACTIONS_RETRY]);
  const delaysMs = envList(env, 'ACTION_RETRY_DELAYS_MS', ['10000', '60000', '300000']).map(Number);
  const p: TierPolicy = { topics, delaysMs, jitter: 'full' };
  validateTierPolicy(p);
  return p;
}
