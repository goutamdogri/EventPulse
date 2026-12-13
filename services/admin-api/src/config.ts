// admin-api env (S3-F4). Separate service from ingest-api on purpose: the ingest hot path keeps ZERO dependency on
// Postgres, so its failure modes stay the ones measured in Stage 2. See README.md.
//
// Also read (Stage 7 config docs):
//   BODY_LIMIT                max JSON body of a write (default 16kb)
//   DIRECTORY_CONFIG_TOPIC    config.changed topic for directory events (default CONFIG_TOPIC, then config.changed)
//   HEARTBEAT_INTERVAL_MS     replication heartbeat row written every this many ms (S6-F2; default 1000, 0 = off)
//   PG_POOL_MAX               Postgres pool size (default 5)
//   PG_STATEMENT_TIMEOUT_MS   statement_timeout of the pool (default 5000, 0 = none)
import { Global, Module } from '@nestjs/common';
import { envBool, envInt } from '@eventpulse/kafka-config';
import { loadFaultConfig } from '@eventpulse/fault-injector';
import type { FaultConfig } from '@eventpulse/fault-injector';
import { TOPIC_CONFIG_CHANGED } from '@eventpulse/outbox';
import { DEFAULT_TENANT_LIMITS } from '@eventpulse/tenant-config';
import { parseMasterKey } from '@eventpulse/webhook-signing';
import { redisConfigFromEnv } from '@eventpulse/redis';
import { directoryUrlFromEnv, pgUrlsFromEnv, readRoutingFromEnv } from '@eventpulse/pg';
import type { ReadRoutingConfig } from '@eventpulse/pg';
import type { RedisConfig } from '@eventpulse/redis';
import type { MasterKey } from '@eventpulse/webhook-signing';
import { loadResolver, loadSsrfPolicy } from '@eventpulse/ssrf-guard';
import type { Resolver, SsrfPolicy } from '@eventpulse/ssrf-guard';
import { configError } from '@eventpulse/lifecycle';

export const CONFIG = Symbol('CONFIG');

export interface AppConfig {
  port: number;
  /** Authorization: Bearer <ADMIN_API_KEY>. Separate from the tenant keys of ingest-api. */
  adminApiKey: string;
  databaseUrl: string;
  /** S6-F2: tolerant reads: the replica (DATABASE_URL_REPLICA, default PgBouncer <db>_ro; READ_REPLICA=off),
   * REPLICA_MAX_LAG_MS, LAG_PROBE_MS (packages/pg readRoutingFromEnv). */
  readRouting: ReadRoutingConfig;
  /** S6-F2: replication heartbeat write interval on the primary (0 = off). */
  heartbeatIntervalMs: number;
  pgPoolMax: number;
  pgStatementTimeoutMs: number;
  bodyLimit: string;
  logEnabled: boolean;
  /** Topic of the config.changed outbox rows (tests use a throw-away one). */
  configTopic: string;
  /** NOTIFY outbox_new on enqueue so the relay publishes at once. */
  outboxNotify: boolean;
  schema: { registryUrl: string; registryTimeoutMs: number; initRetryMaxMs: number };
  retryAfterS: number;
  faults: FaultConfig;
  /**
   * Stage 5 (S5-F6). WEBHOOK_SECRET_KEY: master key that encrypts endpoint secrets at rest (32 bytes, base64 or
   * hex). Optional so the Stage 3/4 deployments keep starting; without it creating an endpoint is a 503.
   */
  webhookSecretKey: MasterKey | null;
  /** WEBHOOK_ALLOW_HTTP=true allows http:// endpoint URLs (local webhook simulator only; https otherwise). */
  webhookAllowHttp: boolean;
  /**
   * S5-F9: WEBHOOK_ALLOWED_PORTS / WEBHOOK_DENY_CIDRS / WEBHOOK_ALLOW_CIDRS (dev only) / WEBHOOK_ALLOW_HTTP: what an
   * endpoint URL may point at, checked with its DNS answers at create / update (packages/ssrf-guard).
   */
  ssrf: SsrfPolicy;
  /** DNS (or WEBHOOK_FAKE_DNS in tests). */
  resolver: Resolver;
  /** WEBHOOK_SECRET_OVERLAP_S: after a rotate-secret, both secrets sign for this long (86400 = 24 h). */
  secretOverlapS: number;
  /** LIMITS_MAX_PAYLOAD_BYTES: the ingest nodes' BODY_LIMIT; no tenant may be given a larger max_payload_bytes. */
  limitsMaxPayloadBytes: number;
  /** S5-F3: REDIS_* (the main Redis, where ingest-api writes the usage counters). Connected on first use. */
  redis: RedisConfig;
  /**
   * S6-F5 (step 5b): the shard directory. DIRECTORY_URL (default: derived from DATABASE_URL through PgBouncer,
   * "directory" / "directory_test"); unset and not derivable = the /v1/admin/shards and placement endpoints answer
   * 503. SHARD_MAP_POLL_MS: the router's epoch poll (5000). DIRECTORY_CONFIG_TOPIC: topic of the directory's
   * config.changed rows (default CONFIG_TOPIC).
   */
  directory: { url?: string; pollMs: number; topic: string };
  /** S6-F5 (step 5c): SHARDING (default true): tenant rows on their shards via the directory; false = the core database. */
  sharding: boolean;
}

export function loadConfig(env: Record<string, string | undefined> = process.env): AppConfig {
  const adminApiKey = env.ADMIN_API_KEY ?? '';
  if (adminApiKey.length < 16) configError('ADMIN_API_KEY must be set (at least 16 characters)');
  const { url: databaseUrl } = pgUrlsFromEnv(env as NodeJS.ProcessEnv);
  return {
    port: envInt(env, 'PORT', 8020, 0),
    adminApiKey,
    databaseUrl,
    readRouting: readRoutingFromEnv(env),
    heartbeatIntervalMs: envInt(env, 'HEARTBEAT_INTERVAL_MS', 1_000, 0),
    pgPoolMax: envInt(env, 'PG_POOL_MAX', 5, 1),
    pgStatementTimeoutMs: envInt(env, 'PG_STATEMENT_TIMEOUT_MS', 5_000, 0),
    bodyLimit: env.BODY_LIMIT || '16kb',
    logEnabled: env.LOG_ENABLED === 'true',
    configTopic: env.CONFIG_TOPIC || TOPIC_CONFIG_CHANGED,
    outboxNotify: envBool(env, 'OUTBOX_NOTIFY', true),
    schema: {
      registryUrl: env.SCHEMA_REGISTRY_URL || 'http://localhost:8081',
      registryTimeoutMs: envInt(env, 'SCHEMA_REGISTRY_TIMEOUT_MS', 2_000, 1),
      initRetryMaxMs: envInt(env, 'SCHEMA_INIT_RETRY_MAX_MS', 5_000, 1),
    },
    retryAfterS: envInt(env, 'RETRY_AFTER_S', 1, 0),
    faults: loadFaultConfig(env),
    webhookSecretKey: env.WEBHOOK_SECRET_KEY ? parseMasterKey(env.WEBHOOK_SECRET_KEY) : null,
    webhookAllowHttp: envBool(env, 'WEBHOOK_ALLOW_HTTP', false),
    ssrf: loadSsrfPolicy(env),
    resolver: loadResolver(env),
    secretOverlapS: envInt(env, 'WEBHOOK_SECRET_OVERLAP_S', 86_400, 0),
    limitsMaxPayloadBytes: envInt(env, 'LIMITS_MAX_PAYLOAD_BYTES', DEFAULT_TENANT_LIMITS.max_payload_bytes, 256),
    redis: redisConfigFromEnv(env),
    directory: {
      url: directoryUrlFromEnv(env as NodeJS.ProcessEnv),
      pollMs: envInt(env, 'SHARD_MAP_POLL_MS', 5_000, 100),
      topic: env.DIRECTORY_CONFIG_TOPIC || env.CONFIG_TOPIC || TOPIC_CONFIG_CHANGED,
    },
    sharding: envBool(env, 'SHARDING', true),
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
