// tenant-migrator env (Stage 6, step 6a, S6-F6).
//
//   DATABASE_URL            credentials for the shard DSNs of the directory (through PgBouncer)
//   DIRECTORY_URL           pg-directory (default: derived from DATABASE_URL, packages/pg directoryUrlFromEnv)
//   PORT                    HTTP: /healthz /readyz /metrics /debug/stats /debug/faults, /migrations (default 8100)
//   MIGRATOR_ID             lease owner name (default tenant-migrator-<host>-<pid>)
//   MIGRATOR_CONCURRENCY    migrations worked on at once (default 2)
//   MIGRATOR_ONLY           comma list of migration ids: claim only these (tests)
//   MIGRATOR_ADMIN_KEY      if set, POST /migrations* needs Authorization: Bearer <key>
//   MIGRATION_LEASE_MS      lease length (default 15000; heartbeat every third)
//   MIGRATION_POLL_MS       idle claim poll (default 1000)
//   MIGRATION_BATCH         rows per copy batch / changelog batch (default 500)
//   MIGRATION_ROWS_PER_S    copy rate limit, protects neighbours on the shards (default 0 = unlimited)
//   CATCHUP_MAX_ROWS        changelog lag considered caught up (default 10)
//   CATCHUP_STABLE_MS       caught up for this long = ready for verification (default 2000)
//   MIGRATION_INFLIGHT_WAIT_MS  after capture starts, how long to wait for the write transactions already running
//                           (default 30000; they might have missed the capture row)
//   MIGRATION_RETRY_MS      a failed handler is retried after this (default 5000)
//   MIGRATION_CAPTURE       on (default) | off: EXPERIMENT ONLY: no change capture, so writes made during the copy
//                           are lost on the target (tests/migration proves it)
//   MIGRATION_FENCING       on (default) | off: EXPERIMENT ONLY (step 6b): no freeze and no moved fence at the cutover,
//                           so a router with a stale map keeps writing to the old shard (tests/migration proves it)
//   MIGRATION_HOLD_AT       DUAL_WRITE: keep the target in sync and do not verify / cut over (an operator holding a
//                           migration for a planned window; the 6a tests). Default: none
//   CUTOVER_MAX_FREEZE_MS   longest write freeze of a cutover (default 2000): longer -> unfreeze, back to DUAL_WRITE
//   MIGRATION_SAFETY_PERIOD_MS  the source's copy is deleted this long after the cutover (default 3600000 = 1 h)
//   VERIFY_MAX_RETRIES      verifications that found differences before the migration aborts (default 3)
//   VERIFY_DIFF_BATCH       rows per key range when a checksum mismatch is narrowed to rows (default 5000)
//   SCHEMA_REGISTRY_URL     the config.changed schema (the directory flip announces kind=shard_map; default
//                           http://localhost:8081)
//   DEBUG_FAULTS / FAULTS   crash points migrator:*
// Step 9 (S6-F9) the rebalancer (src/rebalancer.ts; one leader through the directory lease 'rebalancer'):
//   REBALANCER              on (default) | off
//   REBALANCE_TICK_MS       how often the leader looks at the open plans (default 2000)
//   REBALANCE_LEASE_MS      its leader lease (default 15000)
//   REBALANCE_GUARDS        off | JSON [{name, query, max}] replacing the default guard rails (DEFAULT_GUARDS)
//   REBALANCE_GUARD_ON_ERROR  pause (default) | ignore: a guard query that fails
// Step 7a (S6-F7) hot-tenant detection (src/hot-detector.ts; one leader through the directory's leader_lease):
//   HOT_DETECT              on (default) | off
//   HOT_DETECT_INTERVAL_MS  one rate reading and decision round (default 10000)
//   HOT_TENANT_SHARE        a tenant above this share of one partition's capacity is hot (default 0.25; 0 = off)
//   HOT_PARTITION_CAPACITY_EPS  one events.raw partition's measured capacity, events/s (default 2000)
//   HOT_TENANT_EVENTS_PER_S absolute limit, events/s (default 0 = off); the lower enabled limit wins
//   HOT_DETECT_FOR          intervals above the limit before salting (default 3)
//   HOT_UNSALT_FOR          intervals below half the limit before an auto entry is removed (default 12: hysteresis)
//   HOT_DEFAULT_BUCKETS     K for an auto entry (default 8; 1, 2, 4, 8, 16 or 32)
//   HOT_RATE_SOURCE         prometheus (default) | redis (usage counters in REDIS_URL)
//   PROMETHEUS_URL          default http://localhost:9090; HOT_PROM_QUERY: the per-tenant rate vector (label tenant)
//   HOT_DETECT_LEASE_MS     leader lease (default 3 x the interval)
//
// Also read (Stage 7 config docs):
//   ABORT_SETTLE_MS           an aborted migration waits this long before cleaning the target (default 1000)
//   HOT_PROM_QUERY            HOT_RATE_SOURCE=prometheus: the PromQL of per-tenant event rates
//   HOT_TENANT_EVENTS_PER_S   a tenant above this rate is hot (default 0 = detection off)
import { hostname } from 'node:os';
import { envBool, envInt, envList } from '@eventpulse/kafka-config';
import { loadFaultConfig } from '@eventpulse/fault-injector';
import type { FaultConfig } from '@eventpulse/fault-injector';
import { directoryUrlFromEnv } from '@eventpulse/pg';
import { SALT_BUCKETS, isSaltBuckets } from '@eventpulse/shard-router';
import type { HotDetectConfig } from './hot-detector.js';
import { configError } from '@eventpulse/lifecycle';

export interface MigratorConfig {
  port: number;
  databaseUrl: string;
  directoryUrl: string;
  migratorId: string;
  concurrency: number;
  only: string[];
  adminKey: string | null;
  leaseMs: number;
  pollMs: number;
  batch: number;
  rowsPerS: number;
  catchupMaxRows: number;
  catchupStableMs: number;
  inflightWaitMs: number;
  retryMs: number;
  capture: boolean;
  fencing: boolean;
  holdAt: 'DUAL_WRITE' | null;
  maxFreezeMs: number;
  safetyPeriodMs: number;
  verifyMaxRetries: number;
  verifyDiffBatch: number;
  /** ABORTING: wait this long after deleting the target's rows, then delete again (a fenced-out writer's last write) */
  abortSettleMs: number;
  schemaRegistryUrl: string;
  logEnabled: boolean;
  faults: FaultConfig;
  hot: HotDetectConfig;
  rebalance: RebalanceConfig;
}

/** Step 9 (S6-F9): one guard rail of the rebalancer: a PromQL expression whose value must stay <= max. */
export interface GuardRail {
  name: string;
  query: string;
  max: number;
}

export interface RebalanceConfig {
  enabled: boolean;
  tickMs: number;
  leaseMs: number;
  prometheusUrl: string;
  guards: GuardRail[];
  /** Prometheus unreachable or the query failed: pause the plan (default) or go on */
  guardOnError: 'pause' | 'ignore';
}

/**
 * The default guard rails, checked before each batch: ingest p99 and 5xx ratio (job eventpulse-nodejs), the core
 * replica's lag, tenant transaction p99 on the shards (step 8's ep_shard_tx_duration_seconds). An empty answer (no
 * traffic, metric not there) passes.
 */
export const DEFAULT_GUARDS: GuardRail[] = [
  { name: 'ingest_p99_s', query: 'histogram_quantile(0.99, sum by (le) (rate(ep_http_request_duration_seconds_bucket{job="eventpulse-nodejs"}[1m])))', max: 1 },
  { name: 'ingest_error_ratio', query: 'sum(rate(ep_http_request_duration_seconds_count{job="eventpulse-nodejs", status=~"5.."}[1m])) / sum(rate(ep_http_request_duration_seconds_count{job="eventpulse-nodejs"}[1m]))', max: 0.05 },
  { name: 'replica_lag_s', query: 'max(ep:pg_replica_lag_seconds)', max: 5 },
  { name: 'shard_tx_p99_s', query: 'histogram_quantile(0.99, sum by (le) (rate(ep_shard_tx_duration_seconds_bucket{env=""}[1m])))', max: 0.5 },
];

/** REBALANCE_GUARDS: off | a JSON array of {name, query, max} (replaces the defaults) | unset = DEFAULT_GUARDS. */
export function parseGuards(raw: string | undefined): GuardRail[] {
  if (raw === undefined || raw.trim() === '') return DEFAULT_GUARDS;
  if (raw.trim().toLowerCase() === 'off') return [];
  let v: unknown;
  try {
    v = JSON.parse(raw);
  } catch {
    configError('REBALANCE_GUARDS must be off or a JSON array of {name, query, max}');
  }
  if (!Array.isArray(v) || !v.every((g) => g && typeof g.name === 'string' && typeof g.query === 'string' && typeof g.max === 'number')) configError('REBALANCE_GUARDS must be off or a JSON array of {name, query, max}');
  return v as GuardRail[];
}

export function rebalanceConfigFromEnv(env: Record<string, string | undefined>): RebalanceConfig {
  const onError = (env.REBALANCE_GUARD_ON_ERROR ?? 'pause').toLowerCase();
  if (onError !== 'pause' && onError !== 'ignore') configError(`REBALANCE_GUARD_ON_ERROR must be pause or ignore, got "${env.REBALANCE_GUARD_ON_ERROR}"`);
  return {
    enabled: envBool(env, 'REBALANCER', true),
    tickMs: envInt(env, 'REBALANCE_TICK_MS', 2_000, 50),
    leaseMs: envInt(env, 'REBALANCE_LEASE_MS', 15_000, 200),
    prometheusUrl: env.PROMETHEUS_URL || 'http://localhost:9090',
    guards: parseGuards(env.REBALANCE_GUARDS),
    guardOnError: onError,
  };
}

export const DEFAULT_HOT_PROM_QUERY = 'sum by (tenant) (rate(ep_ratelimit_requests_total{decision="allowed"}[30s]))';

function envFloat(env: Record<string, string | undefined>, key: string, def: number, min: number, max = Infinity): number {
  const raw = env[key];
  if (raw === undefined || raw === '') return def;
  const v = Number(raw);
  if (!Number.isFinite(v) || v < min || v > max) configError(`${key} must be a number in [${min}, ${max}], got "${raw}"`);
  return v;
}

export function hotDetectConfigFromEnv(env: Record<string, string | undefined>): HotDetectConfig {
  const onOff = (env.HOT_DETECT ?? 'on').toLowerCase();
  if (!['on', 'off'].includes(onOff)) configError(`HOT_DETECT must be on or off, got "${env.HOT_DETECT}"`);
  const source = (env.HOT_RATE_SOURCE ?? 'prometheus').toLowerCase();
  if (source !== 'prometheus' && source !== 'redis') configError(`HOT_RATE_SOURCE must be prometheus or redis, got "${env.HOT_RATE_SOURCE}"`);
  const buckets = envInt(env, 'HOT_DEFAULT_BUCKETS', 8, 1);
  if (!isSaltBuckets(buckets)) configError(`HOT_DEFAULT_BUCKETS must be one of ${SALT_BUCKETS.join(', ')}, got ${buckets}`);
  const intervalMs = envInt(env, 'HOT_DETECT_INTERVAL_MS', 10_000, 50);
  return {
    enabled: onOff === 'on',
    intervalMs,
    share: envFloat(env, 'HOT_TENANT_SHARE', 0.25, 0, 1),
    partitionCapacityEps: envFloat(env, 'HOT_PARTITION_CAPACITY_EPS', 2_000, 0),
    eventsPerS: envFloat(env, 'HOT_TENANT_EVENTS_PER_S', 0, 0),
    detectFor: envInt(env, 'HOT_DETECT_FOR', 3, 1),
    unsaltFor: envInt(env, 'HOT_UNSALT_FOR', 12, 1),
    defaultBuckets: buckets,
    rateSource: source,
    prometheusUrl: env.PROMETHEUS_URL || 'http://localhost:9090',
    promQuery: env.HOT_PROM_QUERY || DEFAULT_HOT_PROM_QUERY,
    leaseMs: envInt(env, 'HOT_DETECT_LEASE_MS', 3 * intervalMs, 100),
  };
}

export function loadConfig(env: Record<string, string | undefined> = process.env): MigratorConfig {
  const databaseUrl = env.DATABASE_URL;
  if (!databaseUrl) configError('DATABASE_URL is required (credentials for the shards)');
  const directoryUrl = directoryUrlFromEnv(env as NodeJS.ProcessEnv);
  if (!directoryUrl) configError('DIRECTORY_URL is required (or a PgBouncer DATABASE_URL to derive it from)');
  const capture = (env.MIGRATION_CAPTURE ?? 'on').toLowerCase();
  if (!['on', 'off'].includes(capture)) configError(`MIGRATION_CAPTURE must be on or off, got "${env.MIGRATION_CAPTURE}"`);
  const fencing = (env.MIGRATION_FENCING ?? 'on').toLowerCase();
  if (!['on', 'off'].includes(fencing)) configError(`MIGRATION_FENCING must be on or off, got "${env.MIGRATION_FENCING}"`);
  const holdAt = (env.MIGRATION_HOLD_AT ?? '').toUpperCase();
  if (holdAt && holdAt !== 'DUAL_WRITE') configError(`MIGRATION_HOLD_AT must be DUAL_WRITE or empty, got "${env.MIGRATION_HOLD_AT}"`);
  return {
    port: envInt(env, 'PORT', 8100, 0),
    databaseUrl,
    directoryUrl,
    migratorId: env.MIGRATOR_ID || `tenant-migrator-${hostname()}-${process.pid}`,
    concurrency: envInt(env, 'MIGRATOR_CONCURRENCY', 2, 1),
    only: envList(env, 'MIGRATOR_ONLY', []),
    adminKey: env.MIGRATOR_ADMIN_KEY || null,
    leaseMs: envInt(env, 'MIGRATION_LEASE_MS', 15_000, 200),
    pollMs: envInt(env, 'MIGRATION_POLL_MS', 1_000, 10),
    batch: envInt(env, 'MIGRATION_BATCH', 500, 1),
    rowsPerS: envInt(env, 'MIGRATION_ROWS_PER_S', 0, 0),
    catchupMaxRows: envInt(env, 'CATCHUP_MAX_ROWS', 10, 0),
    catchupStableMs: envInt(env, 'CATCHUP_STABLE_MS', 2_000, 0),
    inflightWaitMs: envInt(env, 'MIGRATION_INFLIGHT_WAIT_MS', 30_000, 0),
    retryMs: envInt(env, 'MIGRATION_RETRY_MS', 5_000, 0),
    capture: capture === 'on',
    fencing: fencing === 'on',
    holdAt: holdAt ? 'DUAL_WRITE' : null,
    maxFreezeMs: envInt(env, 'CUTOVER_MAX_FREEZE_MS', 2_000, 1),
    safetyPeriodMs: envInt(env, 'MIGRATION_SAFETY_PERIOD_MS', 3_600_000, 0),
    verifyMaxRetries: envInt(env, 'VERIFY_MAX_RETRIES', 3, 1),
    verifyDiffBatch: envInt(env, 'VERIFY_DIFF_BATCH', 5_000, 1),
    abortSettleMs: envInt(env, 'ABORT_SETTLE_MS', 1_000, 0),
    schemaRegistryUrl: env.SCHEMA_REGISTRY_URL || 'http://localhost:8081',
    logEnabled: envBool(env, 'LOG_ENABLED', true),
    faults: loadFaultConfig(env),
    hot: hotDetectConfigFromEnv(env),
    rebalance: rebalanceConfigFromEnv(env),
  };
}
