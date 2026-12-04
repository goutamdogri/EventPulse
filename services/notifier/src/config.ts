// notifier env (S5-F8, step 9b).
//
//   DATABASE_URL                     action_log, actions, webhook_endpoints, tenants (auto-disable), outbox
//   PORT                             HTTP: /healthz /readyz /metrics /debug/stats /debug/faults (default 8070)
//   ACTIONS_TOPIC / NOTIFIER_GROUP_ID   actions.pending / notifier (manual commits, at least once)
//   NOTIFIER_PARTITIONS_CONCURRENTLY partitions processed at once (default 3); in a partition, one action at a time
//   CONFIG_TOPIC                     config.changed: kind=endpoint invalidates the endpoint cache (own group per process)
//   WEBHOOK_CONNECT_TIMEOUT_MS       TCP / TLS connect timeout (2000); the endpoint's timeout_ms bounds the rest
//   WEBHOOK_MAX_RESPONSE_BYTES       response body read cap (65536), then the request is aborted
//   NOTIFIER_INPROCESS_RETRIES       transient failures retried in process (3) before failed (9c: retry tiers)
//   NOTIFIER_RETRY_BACKOFF_MS        first backoff, doubled each time, with jitter (200); Retry-After wins on 429 / 503
//   NOTIFIER_RETRY_AFTER_MAX_MS      cap of a Retry-After wait (10000)
//   ENDPOINT_GONE_DISABLE            consecutive 410s that disable an endpoint (3; 0 = never)
//   ENDPOINT_LABEL_MAX               distinct endpoint label values per metric, the rest __other__ (100)
//   ENDPOINT_CACHE_TTL_MS            endpoint cache TTL (60000), invalidated earlier by config.changed
//   SCHEMA_REGISTRY_URL, KAFKA_*, LOG_ENABLED, DEBUG_FAULTS / FAULTS (notifier:* crash points)
import { hostname } from 'node:os';
import { envInt, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import type { KafkaClientConfig } from '@eventpulse/kafka-config';
import { GROUP_NOTIFIER, TOPIC_ACTIONS_PENDING } from '@eventpulse/kafka-config';
import { loadFaultConfig } from '@eventpulse/fault-injector';
import type { FaultConfig } from '@eventpulse/fault-injector';
import { TOPIC_CONFIG_CHANGED } from '@eventpulse/outbox';

export interface NotifierConfig {
  databaseUrl: string;
  port: number;
  topic: string;
  groupId: string;
  partitionsConcurrently: number;
  configTopic: string;
  configGroupId: string;
  connectTimeoutMs: number;
  maxResponseBytes: number;
  inProcessRetries: number;
  retryBackoffMs: number;
  retryAfterMaxMs: number;
  goneDisable: number;
  endpointLabelMax: number;
  endpointCacheTtlMs: number;
  registryUrl: string;
  kafka: KafkaClientConfig;
  logEnabled: boolean;
  faults: FaultConfig;
}

export function loadConfig(env: Record<string, string | undefined> = process.env): NotifierConfig {
  const databaseUrl = env.DATABASE_URL;
  if (!databaseUrl) throw new Error('DATABASE_URL is required');
  return {
    databaseUrl,
    port: envInt(env, 'PORT', 8070, 0),
    topic: env.ACTIONS_TOPIC || TOPIC_ACTIONS_PENDING,
    groupId: env.NOTIFIER_GROUP_ID || GROUP_NOTIFIER,
    partitionsConcurrently: envInt(env, 'NOTIFIER_PARTITIONS_CONCURRENTLY', 3, 1),
    configTopic: env.CONFIG_TOPIC || TOPIC_CONFIG_CHANGED,
    configGroupId: env.NOTIFIER_CONFIG_GROUP_ID || `notifier-config-${hostname()}-${process.pid}`,
    connectTimeoutMs: envInt(env, 'WEBHOOK_CONNECT_TIMEOUT_MS', 2_000, 1),
    maxResponseBytes: envInt(env, 'WEBHOOK_MAX_RESPONSE_BYTES', 65_536, 0),
    inProcessRetries: envInt(env, 'NOTIFIER_INPROCESS_RETRIES', 3, 0),
    retryBackoffMs: envInt(env, 'NOTIFIER_RETRY_BACKOFF_MS', 200, 0),
    retryAfterMaxMs: envInt(env, 'NOTIFIER_RETRY_AFTER_MAX_MS', 10_000, 0),
    goneDisable: envInt(env, 'ENDPOINT_GONE_DISABLE', 3, 0),
    endpointLabelMax: envInt(env, 'ENDPOINT_LABEL_MAX', 100, 1),
    endpointCacheTtlMs: envInt(env, 'ENDPOINT_CACHE_TTL_MS', 60_000, 0),
    registryUrl: env.SCHEMA_REGISTRY_URL || 'http://localhost:8081',
    kafka: { ...loadKafkaClientConfig(env, 'notifier'), logLevel: (env.KAFKA_LOG_LEVEL as KafkaClientConfig['logLevel']) || 'error' },
    logEnabled: env.LOG_ENABLED === 'true',
    faults: loadFaultConfig(env),
  };
}
