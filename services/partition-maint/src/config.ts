// partition-maint env (Stage 6, step 3b, S6-F1).
//
//   DATABASE_URL                 the core database (shard s1 too): dlq_meta + the tenant tables. Through PgBouncer.
//   PARTITION_MAINT_SHARD_URLS   the other tenant shards: "s2=postgres://...,s3=...,s4=..." (tenant tables only).
//                                From step 5c the shard registry in pg-directory replaces this static list.
//   PARTITION_MAINT_DIRECTORY_URL  pg-directory (step 5b: its outbox). Default DIRECTORY_URL, or derived from
//                                DATABASE_URL through PgBouncer (packages/pg directoryUrlFromEnv); "off" = none.
//   PORT                         HTTP: /healthz /readyz /metrics /debug/stats /debug/run (POST) /debug/faults (8110)
//   PARTITION_MAINT_INTERVAL_MS  one pass over every database and table (default 600000 = 10 min; a pass also runs at
//                                start)
//   PARTITION_MAINT_LOCK_TIMEOUT_MS   SET LOCAL lock_timeout of every DDL transaction (2000)
//   PARTITION_MAINT_SPECS        JSON array replacing the table specs (src/specs.ts): tests, the crash matrix
//   PARTITION_MAINT_NOW          a fixed "now" (ISO time or epoch ms) for the decisions; only with DEBUG_FAULTS=true
//   HEARTBEAT_INTERVAL_MS        replication heartbeat on the core primary (default 1000; 0 = off). admin-api writes it
//                                too: the heartbeat no longer depends on admin-api alone (step 2a).
//   DEBUG_FAULTS / FAULTS        crash points partition-maint:after-detach-before-drop | :mid-default-split

import { envBool, envInt } from '@eventpulse/kafka-config';
import { loadFaultConfig } from '@eventpulse/fault-injector';
import type { FaultConfig } from '@eventpulse/fault-injector';
import { directoryUrlFromEnv } from '@eventpulse/pg';
import { DEFAULT_SPECS, validateSpecs } from './specs.js';
import type { DbRole, TableSpec } from './specs.js';
import { configError } from '@eventpulse/lifecycle';

export interface DbTarget {
  id: string;
  url: string;
  roles: DbRole[];
}

export interface MaintConfig {
  port: number;
  intervalMs: number;
  lockTimeoutMs: number;
  databases: DbTarget[];
  specs: TableSpec[];
  /** Fixed decision time (tests); null = the wall clock. */
  fixedNow: number | null;
  heartbeatIntervalMs: number;
  logEnabled: boolean;
  faults: FaultConfig;
}

export function parseShardUrls(spec: string | undefined): DbTarget[] {
  const out: DbTarget[] = [];
  for (const part of (spec ?? '').split(',').map((s) => s.trim()).filter(Boolean)) {
    const i = part.indexOf('=');
    const id = i > 0 ? part.slice(0, i).trim() : '';
    const url = i > 0 ? part.slice(i + 1).trim() : '';
    if (!/^[a-z0-9_-]{1,32}$/.test(id) || !/^postgres(ql)?:\/\//.test(url)) configError(`PARTITION_MAINT_SHARD_URLS: bad entry "${part}" (id=postgres://...)`);
    if (id === 'core' || out.some((t) => t.id === id)) configError(`PARTITION_MAINT_SHARD_URLS: duplicate id ${id}`);
    out.push({ id, url, roles: ['shard'] });
  }
  return out;
}

function directoryTarget(env: Record<string, string | undefined>): DbTarget[] {
  const v = env.PARTITION_MAINT_DIRECTORY_URL;
  if (v === 'off') return [];
  const url = v || directoryUrlFromEnv(env as NodeJS.ProcessEnv);
  return url ? [{ id: 'directory', url, roles: ['directory'] }] : [];
}

function parseNow(v: string | undefined): number | null {
  if (!v) return null;
  const n = /^\d+$/.test(v) ? Number(v) : Date.parse(v);
  if (!Number.isFinite(n)) configError(`PARTITION_MAINT_NOW: not a time: ${v}`);
  return n;
}

export function loadConfig(env: Record<string, string | undefined> = process.env): MaintConfig {
  const core = env.DATABASE_URL;
  if (!core) configError('DATABASE_URL is required (the core database)');
  const faults = loadFaultConfig(env);
  const fixedNow = parseNow(env.PARTITION_MAINT_NOW);
  if (fixedNow !== null && !envBool(env, 'DEBUG_FAULTS', false)) configError('PARTITION_MAINT_NOW is a test knob: it needs DEBUG_FAULTS=true');
  return {
    port: envInt(env, 'PORT', 8110, 0),
    intervalMs: envInt(env, 'PARTITION_MAINT_INTERVAL_MS', 600_000, 1_000),
    lockTimeoutMs: envInt(env, 'PARTITION_MAINT_LOCK_TIMEOUT_MS', 2_000, 10),
    databases: [{ id: 'core', url: core, roles: ['core', 'shard'] }, ...parseShardUrls(env.PARTITION_MAINT_SHARD_URLS), ...directoryTarget(env)],
    specs: env.PARTITION_MAINT_SPECS ? validateSpecs(JSON.parse(env.PARTITION_MAINT_SPECS)) : [...DEFAULT_SPECS],
    fixedNow,
    heartbeatIntervalMs: envInt(env, 'HEARTBEAT_INTERVAL_MS', 1_000, 0),
    logEnabled: env.LOG_ENABLED === 'true',
    faults,
  };
}
