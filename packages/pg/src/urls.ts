// Also read (Stage 7 config docs):
//   PGBOUNCER_PORT   the port that marks a DATABASE_URL as PgBouncer (default 6432): <db>_session / <db>_ro / directory are derived only then
//   PG_HOST_MAP      from_host:port=to_host:port,... translation of the directory's shard DSNs (a container or pod reaching PgBouncer under another name); empty = none

import { configError } from '@eventpulse/lifecycle';
// Which URL a service uses for what (Stage 6, step 1, S6-F3).
//
//   DATABASE_URL           request traffic: PgBouncer, transaction pool  (postgres://...@localhost:6432/eventpulse)
//   DATABASE_URL_SESSION   session features: PgBouncer <db>_session entry (or Postgres directly). Optional: derived
//                          from DATABASE_URL when it points at PgBouncer (port PGBOUNCER_PORT, default 6432) by
//                          appending "_session" to the database name; a direct Postgres URL is its own session URL.
//   DATABASE_URL_DIRECT    Postgres itself, bypassing PgBouncer: migrations (node-pg-migrate holds a session
//                          advisory lock for the whole run) and admin tools. Defaults to DATABASE_URL.
//   DATABASE_URL_REPLICA   the read replica (S6-F2): tolerant reads and the lag probe. Optional: derived from a
//                          PgBouncer DATABASE_URL as <db>_ro; none for a direct URL (no replica known).

export const DEFAULT_PGBOUNCER_PORT = 6432;
export const SESSION_SUFFIX = '_session';
export const REPLICA_SUFFIX = '_ro';

export function isPgBouncerUrl(url: string, bouncerPort = DEFAULT_PGBOUNCER_PORT): boolean {
  const u = new URL(url);
  return Number(u.port || 5432) === bouncerPort;
}

export function databaseOf(url: string): string {
  return decodeURIComponent(new URL(url).pathname.replace(/^\//, ''));
}

/** The session URL for a request URL: explicit wins; PgBouncer URL -> <db>_session; anything else -> itself. */
export function deriveSessionUrl(url: string, explicit?: string, bouncerPort = DEFAULT_PGBOUNCER_PORT): string {
  if (explicit) return explicit;
  if (!isPgBouncerUrl(url, bouncerPort)) return url;
  const u = new URL(url);
  const db = databaseOf(url);
  if (db.endsWith(SESSION_SUFFIX)) return url;
  u.pathname = `/${encodeURIComponent(db + SESSION_SUFFIX)}`;
  return u.toString();
}

/** The replica URL for a request URL: explicit wins; PgBouncer URL -> <db>_ro; a direct URL has none. */
export function deriveReplicaUrl(url: string, explicit?: string, bouncerPort = DEFAULT_PGBOUNCER_PORT): string | undefined {
  if (explicit) return explicit;
  if (!isPgBouncerUrl(url, bouncerPort)) return undefined;
  const u = new URL(url);
  const db = databaseOf(url).replace(new RegExp(`(${SESSION_SUFFIX}|${REPLICA_SUFFIX})$`), '');
  u.pathname = `/${encodeURIComponent(db + REPLICA_SUFFIX)}`;
  return u.toString();
}

export interface PgUrls {
  url: string;
  sessionUrl: string;
  directUrl: string;
  /** Read replica (tolerant reads, lag probe); undefined when none is configured or derivable. */
  replicaUrl?: string;
  viaPgBouncer: boolean;
}

/** Resolve the three URLs from an environment (DATABASE_URL required). */
export function pgUrlsFromEnv(env: NodeJS.ProcessEnv = process.env, prefix = 'DATABASE_URL'): PgUrls {
  const url = env[prefix];
  if (!url) {
    configError(`${prefix} is required`);
    // collecting (packages/lifecycle): keep loading so every later error is reported too; this value is never used
    return { url: '', sessionUrl: '', directUrl: '', viaPgBouncer: false };
  }
  const bouncerPort = env.PGBOUNCER_PORT ? Number(env.PGBOUNCER_PORT) : DEFAULT_PGBOUNCER_PORT;
  return {
    url,
    sessionUrl: deriveSessionUrl(url, env[`${prefix}_SESSION`] || undefined, bouncerPort),
    directUrl: env[`${prefix}_DIRECT`] || url,
    replicaUrl: deriveReplicaUrl(url, env[`${prefix}_REPLICA`] || undefined, bouncerPort),
    viaPgBouncer: isPgBouncerUrl(url, bouncerPort),
  };
}

/**
 * Stage 6 (step 5b): the shard directory. DIRECTORY_URL wins; otherwise derived from DATABASE_URL when that points at
 * PgBouncer: same host, port and credentials, database "directory" ("directory_test" when the database name contains
 * "test", so a test environment never reaches the dev directory). undefined for a direct URL without DIRECTORY_URL.
 */
export function directoryUrlFromEnv(env: NodeJS.ProcessEnv = process.env): string | undefined {
  if (env.DIRECTORY_URL) return env.DIRECTORY_URL;
  const url = env.DATABASE_URL;
  if (!url) return undefined;
  const bouncerPort = env.PGBOUNCER_PORT ? Number(env.PGBOUNCER_PORT) : DEFAULT_PGBOUNCER_PORT;
  if (!isPgBouncerUrl(url, bouncerPort)) return undefined;
  const u = new URL(url);
  u.pathname = /test/i.test(databaseOf(url)) ? '/directory_test' : '/directory';
  return u.toString();
}

/**
 * PG_HOST_MAP: "from_host:port=to_host:port,..." (Stage 7, step 1a). Directory DSNs name the host as the processes
 * that registered them see it (localhost:6432 in compose); a process elsewhere (a container on the compose network,
 * a pod) reaches the same PgBouncer under another name. Same idea as REDIS_NAT_MAP. Empty: no translation.
 */
export function parsePgHostMap(spec: string | undefined): Map<string, string> {
  const out = new Map<string, string>();
  for (const pair of (spec ?? '').split(',').map((p) => p.trim()).filter(Boolean)) {
    const m = pair.match(/^([A-Za-z0-9_.-]+:\d{1,5})=([A-Za-z0-9_.-]+:\d{1,5})$/);
    if (!m) throw new Error(`PG_HOST_MAP: expected from_host:port=to_host:port, got "${pair}"`);
    out.set(m[1], m[2]);
  }
  return out;
}

/**
 * dsn with the user and password of `from` (directory DSNs carry none: credentials stay in each service's env), and
 * its host:port translated by PG_HOST_MAP.
 */
export function withCredentials(dsn: string, from: string | undefined, env: NodeJS.ProcessEnv = process.env): string {
  const u = new URL(dsn);
  const to = parsePgHostMap(env.PG_HOST_MAP).get(`${u.hostname}:${u.port || 5432}`);
  if (to) u.host = to;
  if (from && !u.username) {
    const f = new URL(from);
    u.username = f.username;
    u.password = f.password;
  }
  return u.toString();
}
