// query-api env (S4-F8). Read-only HTTP API over ClickHouse, tenant from the API key only.
//
//   PORT                           8050
//   AUTH_SOURCE                    postgres (default: api_keys via DATABASE_URL, cached; API_KEYS as fallback) | env
//   API_KEYS / DATABASE_URL / AUTH_CACHE_TTL_MS (30000)
//   CLICKHOUSE_URL / CLICKHOUSE_DB  the ClickHouse to read
//   CLICKHOUSE_QUERY_USER / CLICKHOUSE_QUERY_PASSWORD   query_api (read-only, row-policied by SQL_tenant_id)
//   QUERY_MAX_EXECUTION_S          5: max_execution_time per query (the profile caps it at 30)
//   QUERY_MAX_RESULT_ROWS          50000
//   MAX_RANGE_1M_HOURS / MAX_RANGE_5M_S1M_HOURS / MAX_RANGE_1H_DAYS / MAX_RAW_RANGE_HOURS   48 / 168 / 90 / 24
//   CURSOR_SECRET                  HMAC key of the /v1/events cursor (>= 16 chars; a random one per process if unset,
//                                  so cursors then do not survive a restart: set it)
//   --- freshness prober (S4-F8) ---
//   FRESHNESS_PROBE                false: true sends a marker event every PROBE_INTERVAL_MS through ingest-api as the
//                                  reserved tenant __probe and measures when it becomes visible per path
//   PROBE_INTERVAL_MS / PROBE_TIMEOUT_MS / PROBE_POLL_MS / PROBE_SAMPLES   5000 / 30000 / 100 / 120
//   PROBE_INGEST_URL / PROBE_API_KEY  http://localhost:8000 and the __probe key (API_KEYS of ingest-api)
//   LOG_ENABLED                    false
//   --- API key cache (S5-F5): packages/cache + packages/config-invalidator ---
//   CACHE_MODE / CACHE_L2 / REDIS_CACHE_URL / CACHE_*        see packages/cache/src/env.ts
//   AUTH_NEG_TTL_MS / AUTH_CACHE_JITTER                      5000 / 0.2
//   CFG_INVALIDATION / CONFIG_TOPIC / CFG_INVAL_MAX_GAP_MS   on / config.changed / 30000
//   KAFKA_BROKERS / SCHEMA_REGISTRY_URL                      the config.changed consumer
//   --- realtime tickets (Stage 9, S9-F5): POST /v1/realtime/ticket, src/realtime ---
//   REALTIME_TICKET_KEYS     kid:<base64 secret>[,kid:<base64 secret>...]; first signs (>= 32-byte secrets). The SAME
//                            ring as the realtime gateway's. Unset = the endpoint answers 503 realtime_not_configured
//   TICKET_TTL_S             ticket lifetime (30; 5-300). Single use is enforced by the gateway
//   TICKET_RATE_PER_S / TICKET_BURST   per-tenant issuance limit (2 / 10), token bucket on the main Redis (REDIS_*)
//                            key rl:tb:{ticket:<tenant>}; TICKET_LIMITER=false disables it
//   TICKET_LIMITER_FAILURE_POLICY      local (default) | open | closed: when that Redis does not answer
//                            (packages/ratelimit ResilientLimiter; LIMITER_TIMEOUT_MS etc. tune it)
//   TICKET_LIMITER           true (default) | false: the per-tenant issuance limit above on or off
//   LIMITER_FAILURE_POLICY   read and validated by packages/ratelimit (resilientConfigFromEnv, with the other LIMITER_*);
//                            for the ticket limiter TICKET_LIMITER_FAILURE_POLICY wins
//   GW_PUBLIC_WS_URL / GW_PUBLIC_SSE_URL   returned with the ticket: where clients connect. The edge
//                            (Stage 9 step 8: ws://localhost:8080/v1/realtime/ws, http://localhost:8080/v1/realtime/sse),
//                            which spreads them over the gateway instances
//   GW_HEARTBEAT_MS          returned with the ticket (15000), informational
//   --- dashboard reads (Stage 9, S9-F7): src/alerts, /v1/types, max_points, CORS ---
//   QUERY_MAX_POINTS         /v1/aggregates: windows x types above this is a 400 with suggested_window (20000)
//   ALERT_HISTORY_MAX_DAYS   /v1/alerts/history widest range (30); page size at most 500
//   REDIS_*                  the main Redis, read only: the rule engine's alert:{tenant}:{rule_id} mirror for
//                            /v1/alerts (Postgres on the tenant's shard when it misses or Redis is down)
//   CORS_ORIGINS             browser origins allowed to call this API (comma list; default
//                            http://localhost:5173,http://localhost:8080 = the dashboard dev server and the edge); "*"
//                            = any; empty = none. Methods GET, POST; headers authorization, content-type, x-request-id;
//                            preflight cached 600 s

import { ringsConfigFromEnv } from '@eventpulse/redis-ring';
import type { RingsEnvConfig } from '@eventpulse/redis-ring';
import { readRoutingFromEnv } from '@eventpulse/pg';
import type { ReadRoutingConfig } from '@eventpulse/pg';
import { Global, Module } from '@nestjs/common';
import { randomBytes } from 'node:crypto';
import { loadChConfig } from '@eventpulse/clickhouse';
import type { ChConfig } from '@eventpulse/clickhouse';
import { cacheConfigFromEnv } from '@eventpulse/cache';
import type { CacheEnvConfig } from '@eventpulse/cache';
import { invalidatorConfigFromEnv } from '@eventpulse/config-invalidator';
import type { InvalidatorEnvConfig } from '@eventpulse/config-invalidator';
import { envBool, envEnum, envInt, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import type { KafkaClientConfig } from '@eventpulse/kafka-config';
import { AUTH_SOURCES, apiKeyCacheConfigFromEnv, parseApiKeys } from '@eventpulse/tenant-auth';
import type { ApiKeyCacheConfig, AuthSource } from '@eventpulse/tenant-auth';
import type { Limits } from './query/range.js';
import { configError } from '@eventpulse/lifecycle';
import { parseKeyRing } from '@eventpulse/realtime-ticket';
import type { KeyRing } from '@eventpulse/realtime-ticket';
import { redisConfigFromEnv } from '@eventpulse/redis';
import type { RedisConfig } from '@eventpulse/redis';
import { FAILURE_POLICIES, resilientConfigFromEnv } from '@eventpulse/ratelimit';
import type { ResilientConfig } from '@eventpulse/ratelimit';

/** Stage 9 (S9-F5): ticket issuance. */
export interface RealtimeConfig {
  /** null: REALTIME_TICKET_KEYS unset, the endpoint answers 503. */
  keys: KeyRing | null;
  ttlS: number;
  limiter: { enabled: boolean; ratePerS: number; burst: number; failure: ResilientConfig; redis: RedisConfig };
  wsUrl: string;
  sseUrl: string;
  heartbeatMs: number;
}

export function realtimeConfigFromEnv(env: Record<string, string | undefined>): RealtimeConfig {
  const ttlS = envInt(env, 'TICKET_TTL_S', 30, 5);
  if (ttlS > 300) throw new Error(`TICKET_TTL_S must be <= 300, got ${ttlS}`);
  const failure = { ...resilientConfigFromEnv(env, 'local'), policy: envEnum(env, 'TICKET_LIMITER_FAILURE_POLICY', FAILURE_POLICIES, 'local') };
  const ratePerS = Number(env.TICKET_RATE_PER_S || 2);
  if (!(ratePerS > 0)) throw new Error(`TICKET_RATE_PER_S must be > 0, got "${env.TICKET_RATE_PER_S}"`);
  return {
    keys: env.REALTIME_TICKET_KEYS ? parseKeyRing(env.REALTIME_TICKET_KEYS) : null,
    ttlS,
    limiter: {
      enabled: envBool(env, 'TICKET_LIMITER', true),
      ratePerS,
      burst: envInt(env, 'TICKET_BURST', 10, 1),
      failure,
      // The limiter's command budget is its Redis client's commandTimeout (hot profile).
      redis: { ...redisConfigFromEnv(env, 'REDIS'), commandTimeoutMs: failure.timeoutMs },
    },
    wsUrl: env.GW_PUBLIC_WS_URL || 'ws://localhost:8080/v1/realtime/ws',
    sseUrl: env.GW_PUBLIC_SSE_URL || 'http://localhost:8080/v1/realtime/sse',
    heartbeatMs: envInt(env, 'GW_HEARTBEAT_MS', 15_000, 1_000),
  };
}

export const CONFIG = Symbol('CONFIG');

export interface AppConfig {
  port: number;
  logEnabled: boolean;
  auth: { source: AuthSource; apiKeys: Map<string, string>; databaseUrl?: string; cacheTtlMs: number; /** S6-F2 */ readRouting: ReadRoutingConfig };
  /** S6-F5: the key cache's L2 on the cache ring (REDIS_RINGS, packages/redis-ring). */
  rings: RingsEnvConfig;
  /** S6-F5 (step 5c): SHARDING (default true): tenant config and API keys read on the tenant's shard (directory). */
  sharding: boolean;
  cache: { shared: CacheEnvConfig; keys: ApiKeyCacheConfig; invalidator: InvalidatorEnvConfig; pgPoolMax: number; kafka: KafkaClientConfig; schemaRegistry: { url: string; timeoutMs: number } };
  clickhouse: ChConfig;
  query: { maxExecutionS: number; maxResultRows: number };
  limits: Limits;
  cursorSecret: string;
  cursorSecretGenerated: boolean;
  probe: { enabled: boolean; intervalMs: number; timeoutMs: number; pollMs: number; samples: number; ingestUrl: string; apiKey?: string };
  realtime: RealtimeConfig;
  /** Stage 9: browser origins (lowercased); ['*'] = any. */
  corsOrigins: string[];
  /** Stage 9: the main Redis for the alert mirror (read only). */
  alertsRedis: RedisConfig;
}

export function loadConfig(env: Record<string, string | undefined> = process.env): AppConfig {
  const source = envEnum(env, 'AUTH_SOURCE', AUTH_SOURCES, 'postgres');
  const apiKeys = parseApiKeys(env.API_KEYS);
  if (source === 'postgres' && !env.DATABASE_URL) configError('AUTH_SOURCE=postgres needs DATABASE_URL (api_keys)');
  if (source === 'env' && apiKeys.size === 0) configError('AUTH_SOURCE=env needs API_KEYS=key:tenant,...');
  const ch = loadChConfig({ ...env, CLICKHOUSE_USER: env.CLICKHOUSE_QUERY_USER || 'query_api', CLICKHOUSE_PASSWORD: env.CLICKHOUSE_QUERY_PASSWORD }, 'query-api');
  const h = 3_600_000;
  const generated = !env.CURSOR_SECRET;
  const cursorSecret = env.CURSOR_SECRET || randomBytes(24).toString('hex');
  const probeEnabled = envBool(env, 'FRESHNESS_PROBE', false);
  if (probeEnabled && !env.PROBE_API_KEY) configError('FRESHNESS_PROBE=true needs PROBE_API_KEY (the __probe key ingest-api knows)');
  return {
    port: envInt(env, 'PORT', 8050, 0),
    logEnabled: env.LOG_ENABLED === 'true',
    auth: { source, apiKeys, databaseUrl: env.DATABASE_URL || undefined, cacheTtlMs: envInt(env, 'AUTH_CACHE_TTL_MS', 30_000, 0), readRouting: readRoutingFromEnv(env) },
    rings: ringsConfigFromEnv(env),
    sharding: envBool(env, 'SHARDING', true),
    cache: {
      shared: cacheConfigFromEnv(env),
      keys: apiKeyCacheConfigFromEnv(env),
      invalidator: invalidatorConfigFromEnv(env),
      pgPoolMax: envInt(env, 'CACHE_PG_POOL_MAX', 4, 1),
      kafka: loadKafkaClientConfig(env, 'query-api'),
      schemaRegistry: { url: env.SCHEMA_REGISTRY_URL || 'http://localhost:8081', timeoutMs: envInt(env, 'SCHEMA_REGISTRY_TIMEOUT_MS', 2_000, 1) },
    },
    clickhouse: ch,
    query: { maxExecutionS: envInt(env, 'QUERY_MAX_EXECUTION_S', 5, 1), maxResultRows: envInt(env, 'QUERY_MAX_RESULT_ROWS', 50_000, 1) },
    limits: {
      maxRangeMs: { '1m': envInt(env, 'MAX_RANGE_1M_HOURS', 48, 1) * h, '5m_s1m': envInt(env, 'MAX_RANGE_5M_S1M_HOURS', 168, 1) * h, '1h': envInt(env, 'MAX_RANGE_1H_DAYS', 90, 1) * 24 * h },
      maxRawRangeMs: envInt(env, 'MAX_RAW_RANGE_HOURS', 24, 1) * h,
      maxRawLimit: 1000,
      maxTopTypes: 100,
      maxPoints: envInt(env, 'QUERY_MAX_POINTS', 20_000, 100),
      maxTypes: 1000,
      maxHistoryLimit: 500,
      maxHistoryRangeMs: envInt(env, 'ALERT_HISTORY_MAX_DAYS', 30, 1) * 24 * h,
    },
    cursorSecret,
    cursorSecretGenerated: generated,
    probe: {
      enabled: probeEnabled,
      intervalMs: envInt(env, 'PROBE_INTERVAL_MS', 5_000, 100),
      timeoutMs: envInt(env, 'PROBE_TIMEOUT_MS', 30_000, 100),
      pollMs: envInt(env, 'PROBE_POLL_MS', 100, 10),
      samples: envInt(env, 'PROBE_SAMPLES', 120, 1),
      ingestUrl: env.PROBE_INGEST_URL || 'http://localhost:8000',
      apiKey: env.PROBE_API_KEY || undefined,
    },
    realtime: realtimeConfigFromEnv(env),
    corsOrigins: (env.CORS_ORIGINS ?? 'http://localhost:5173,http://localhost:8080').split(',').map((o) => o.trim().toLowerCase().replace(/\/$/, '')).filter(Boolean),
    alertsRedis: redisConfigFromEnv(env, 'REDIS'),
  };
}

let preloaded: AppConfig | undefined;
/** main.ts loads the config once (every error collected, exit 78: packages/lifecycle) and hands it to the module. */
export function preloadConfig(c: AppConfig): void {
  preloaded = c;
}

@Global()
@Module({ providers: [{ provide: CONFIG, useFactory: () => preloaded ?? loadConfig() }], exports: [CONFIG] })
export class ConfigModule {}
