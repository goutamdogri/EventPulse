// Which URL a service uses for what (Stage 6, step 1, S6-F3).
//
//   DATABASE_URL           request traffic: PgBouncer, transaction pool  (postgres://...@localhost:6432/eventpulse)
//   DATABASE_URL_SESSION   session features: PgBouncer <db>_session entry (or Postgres directly). Optional: derived
//                          from DATABASE_URL when it points at PgBouncer (port PGBOUNCER_PORT, default 6432) by
//                          appending "_session" to the database name; a direct Postgres URL is its own session URL.
//   DATABASE_URL_DIRECT    Postgres itself, bypassing PgBouncer: migrations (node-pg-migrate holds a session
//                          advisory lock for the whole run) and admin tools. Defaults to DATABASE_URL.

export const DEFAULT_PGBOUNCER_PORT = 6432;
export const SESSION_SUFFIX = '_session';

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

export interface PgUrls {
  url: string;
  sessionUrl: string;
  directUrl: string;
  viaPgBouncer: boolean;
}

/** Resolve the three URLs from an environment (DATABASE_URL required). */
export function pgUrlsFromEnv(env: NodeJS.ProcessEnv = process.env, prefix = 'DATABASE_URL'): PgUrls {
  const url = env[prefix];
  if (!url) throw new Error(`${prefix} is required`);
  const bouncerPort = env.PGBOUNCER_PORT ? Number(env.PGBOUNCER_PORT) : DEFAULT_PGBOUNCER_PORT;
  return {
    url,
    sessionUrl: deriveSessionUrl(url, env[`${prefix}_SESSION`] || undefined, bouncerPort),
    directUrl: env[`${prefix}_DIRECT`] || url,
    viaPgBouncer: isPgBouncerUrl(url, bouncerPort),
  };
}
