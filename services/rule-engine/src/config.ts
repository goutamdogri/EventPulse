// rule-engine env (S5-F7, step 8b).
//
//   DATABASE_URL               rules (read), alerts / alert_transitions / rule_engine_offsets (written); through
//                              PgBouncer (transaction mode) since S6-F3
//   PORT                       HTTP: /healthz /readyz /metrics /debug/stats /debug/faults (default 8060)
//   RULE_TOPIC / RULE_GROUP_ID aggregates.out / rule-engine (step 6c: every instance is a group member and owns the
//                              partitions assigned to it; KEDA scales the instances up to the partitions)
//   CONFIG_TOPIC / RULE_CONFIG_GROUP_ID   config.changed / rule-engine-config: the group PREFIX; each instance reads
//                              every change in its own group <prefix>-<owner id> (kind=rule -> reload that rule)
//   RULE_OWNER_ID              this instance in rule_engine_owners and the config group (default <hostname>-<pid>)
//   RULE_START_RETRY_MS        how often a failed start (registry, shard map, database) is retried (default 1000)
//   RULE_SESSION_TIMEOUT_MS    aggregates.out consumer session timeout (librdkafka default 45000): how long a stalled
//                              instance keeps its partitions before the group moves them (step 6c)
//   RULE_HEARTBEAT_INTERVAL_MS  consumer heartbeat interval (default 3000)
//   HOSTNAME                   the pod name (Kubernetes sets it): the default owner id is <HOSTNAME>-<pid>
//   RULE_TX_IDLE_TIMEOUT_MS    idle_in_transaction_session_timeout of the write transactions (default 10000; 0 = off):
//                              a stalled instance in the middle of a write cannot hold its claim rows for ever (a new
//                              owner's claim waits for them)
//   RULE_EVAL_GRACE_MS         a window is closed when eval watermark >= window_end + grace (default 5000)
//   RULE_IDLE_PARTITION_MS     an aggregates.out partition silent this long no longer holds the watermark (60000)
//   RULE_MAX_OPEN_WINDOWS      assembly bound (100000); beyond it new windows are dropped and counted
//   RULE_MAX_GAP_WINDOWS       at most this many windows per rule per tick (1440 = a day of 1m windows)
//   RULE_FULL_RELOAD_MS        full rule reload, the safety net for a lost config.changed (300000)
//   RULE_TICK_MS               evaluation without new records (idle partitions age out) (1000)
//   RULE_TENANTS               only these tenants' rules (comma list; tests). Empty = all
//   RULE_MAX_BATCH             records per consumer batch (js.consumer.max.batch.size, default 500)
//   RULE_REDIS_MIRROR          mirror alert states to Redis alert:{tenant}:{rule_id} (default true); REDIS_*
//   RULE_MIRROR_REFRESH_MS     copy every state from Postgres to the mirror again this often (60000; 0 = only at start)
//   RULE_ACTIONS_TOPIC         S5-F8: FIRING / RESOLVED actions go there through the outbox (actions.pending)
//   RULE_ALERTS_TOPIC          Stage 9: every committed transition goes there through the outbox (alerts.changed);
//                              'off' writes none
//   ACTION_RATE_LIMIT_ENABLED  per-tenant outbound action rate (tenant_limits.action_rate_per_min; default true)
//   LIMITER_FAILURE_POLICY ... the action limiter's failure policy (ADR 0016), default OPEN here; LIMITER_TIMEOUT_MS ...
//   SCHEMA_REGISTRY_URL, KAFKA_*, LOG_ENABLED, DEBUG_FAULTS / FAULTS (rule-engine:* crash points)
//
// Also read (Stage 7 config docs):
//   RULE_TOPIC      input topic (default aggregates.out)
//   RULE_GROUP_ID   consumer group (default rule-engine)
import { hostname } from 'node:os';
import { envBool, envInt, envList, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import type { KafkaClientConfig } from '@eventpulse/kafka-config';
import { GROUP_RULE_ENGINE, GROUP_RULE_ENGINE_CONFIG, TOPIC_ACTIONS_PENDING, TOPIC_AGGREGATES_OUT, TOPIC_ALERTS_CHANGED } from '@eventpulse/kafka-config';
import { resilientConfigFromEnv } from '@eventpulse/ratelimit';
import type { ResilientConfig } from '@eventpulse/ratelimit';
import { loadFaultConfig } from '@eventpulse/fault-injector';
import type { FaultConfig } from '@eventpulse/fault-injector';
import { TOPIC_CONFIG_CHANGED } from '@eventpulse/outbox';
import { redisConfigFromEnv } from '@eventpulse/redis';
import { ringsConfigFromEnv } from '@eventpulse/redis-ring';
import type { RingsEnvConfig } from '@eventpulse/redis-ring';
import { pgUrlsFromEnv } from '@eventpulse/pg';
import type { RedisConfig } from '@eventpulse/redis';

export interface EngineConfig {
  databaseUrl: string;
  port: number;
  topic: string;
  groupId: string;
  configTopic: string;
  configGroupId: string;
  /** Step 6c: this instance (partition claims, config group). */
  ownerId: string;
  startRetryMs: number;
  sessionTimeoutMs: number;
  heartbeatIntervalMs: number;
  txIdleTimeoutMs: number;
  graceMs: number;
  idlePartitionMs: number;
  maxOpenWindows: number;
  maxGapWindows: number;
  fullReloadMs: number;
  tickMs: number;
  tenants: string[];
  maxBatch: number;
  redisMirror: boolean;
  mirrorRefreshMs: number;
  redis: RedisConfig;
  registryUrl: string;
  actionsTopic: string;
  /** null: RULE_ALERTS_TOPIC=off */
  alertsTopic: string | null;
  actionRateLimit: boolean;
  actionLimiter: ResilientConfig;
  /** S6-F5: the action limiter's buckets on the limiter ring (REDIS_RINGS); rule state stays on ep-main. */
  rings: RingsEnvConfig;
  /** S6-F5 (step 5c): SHARDING (default true): tenant tables on their shards via the directory. */
  sharding: boolean;
  /** SHARD_MAP_POLL_MS (default 5000). */
  shardMapPollMs: number;
  kafka: KafkaClientConfig;
  logEnabled: boolean;
  faults: FaultConfig;
}

export function loadConfig(env: Record<string, string | undefined> = process.env): EngineConfig {
  const { url: databaseUrl } = pgUrlsFromEnv(env as NodeJS.ProcessEnv);
  const ownerId = (env.RULE_OWNER_ID || `${env.HOSTNAME || hostname()}-${process.pid}`).replace(/[^A-Za-z0-9._-]/g, '_');
  return {
    databaseUrl,
    port: envInt(env, 'PORT', 8060, 0),
    topic: env.RULE_TOPIC || TOPIC_AGGREGATES_OUT,
    groupId: env.RULE_GROUP_ID || GROUP_RULE_ENGINE,
    configTopic: env.CONFIG_TOPIC || TOPIC_CONFIG_CHANGED,
    configGroupId: `${env.RULE_CONFIG_GROUP_ID || GROUP_RULE_ENGINE_CONFIG}-${ownerId}`,
    ownerId,
    startRetryMs: envInt(env, 'RULE_START_RETRY_MS', 1_000, 10),
    sessionTimeoutMs: envInt(env, 'RULE_SESSION_TIMEOUT_MS', 45_000, 1_000),
    heartbeatIntervalMs: envInt(env, 'RULE_HEARTBEAT_INTERVAL_MS', 3_000, 100),
    txIdleTimeoutMs: envInt(env, 'RULE_TX_IDLE_TIMEOUT_MS', 10_000, 0),
    graceMs: envInt(env, 'RULE_EVAL_GRACE_MS', 5_000, 0),
    idlePartitionMs: envInt(env, 'RULE_IDLE_PARTITION_MS', 60_000, 100),
    maxOpenWindows: envInt(env, 'RULE_MAX_OPEN_WINDOWS', 100_000, 1),
    maxGapWindows: envInt(env, 'RULE_MAX_GAP_WINDOWS', 1_440, 1),
    fullReloadMs: envInt(env, 'RULE_FULL_RELOAD_MS', 300_000, 100),
    tickMs: envInt(env, 'RULE_TICK_MS', 1_000, 10),
    tenants: envList(env, 'RULE_TENANTS', []),
    maxBatch: envInt(env, 'RULE_MAX_BATCH', 500, 1),
    redisMirror: envBool(env, 'RULE_REDIS_MIRROR', true),
    mirrorRefreshMs: envInt(env, 'RULE_MIRROR_REFRESH_MS', 60_000, 0),
    redis: redisConfigFromEnv(env),
    registryUrl: env.SCHEMA_REGISTRY_URL || 'http://localhost:8081',
    actionsTopic: env.RULE_ACTIONS_TOPIC || TOPIC_ACTIONS_PENDING,
    alertsTopic: env.RULE_ALERTS_TOPIC === 'off' ? null : env.RULE_ALERTS_TOPIC || TOPIC_ALERTS_CHANGED,
    actionRateLimit: envBool(env, 'ACTION_RATE_LIMIT_ENABLED', true),
    actionLimiter: resilientConfigFromEnv(env, 'open'),
    rings: ringsConfigFromEnv(env),
    sharding: envBool(env, 'SHARDING', true),
    shardMapPollMs: envInt(env, 'SHARD_MAP_POLL_MS', 5_000, 100),
    kafka: { ...loadKafkaClientConfig(env, 'rule-engine'), logLevel: (env.KAFKA_LOG_LEVEL as KafkaClientConfig['logLevel']) || 'error' },
    logEnabled: env.LOG_ENABLED === 'true',
    faults: loadFaultConfig(env),
  };
}
