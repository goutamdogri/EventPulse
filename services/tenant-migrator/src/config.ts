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
//   DEBUG_FAULTS / FAULTS   crash points migrator:*
import { hostname } from 'node:os';
import { envBool, envInt, envList } from '@eventpulse/kafka-config';
import { loadFaultConfig } from '@eventpulse/fault-injector';
import type { FaultConfig } from '@eventpulse/fault-injector';
import { directoryUrlFromEnv } from '@eventpulse/pg';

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
  logEnabled: boolean;
  faults: FaultConfig;
}

export function loadConfig(env: Record<string, string | undefined> = process.env): MigratorConfig {
  const databaseUrl = env.DATABASE_URL;
  if (!databaseUrl) throw new Error('DATABASE_URL is required (credentials for the shards)');
  const directoryUrl = directoryUrlFromEnv(env as NodeJS.ProcessEnv);
  if (!directoryUrl) throw new Error('DIRECTORY_URL is required (or a PgBouncer DATABASE_URL to derive it from)');
  const capture = (env.MIGRATION_CAPTURE ?? 'on').toLowerCase();
  if (!['on', 'off'].includes(capture)) throw new Error(`MIGRATION_CAPTURE must be on or off, got "${env.MIGRATION_CAPTURE}"`);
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
    logEnabled: envBool(env, 'LOG_ENABLED', true),
    faults: loadFaultConfig(env),
  };
}
