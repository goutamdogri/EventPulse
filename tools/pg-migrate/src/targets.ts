// Stage 6 (step 0): which databases each migration set goes to.
//
//   set        directory                    migrations table          databases
//   core       db/migrations                pgmigrations              the core database: DATABASE_URL_DIRECT (Postgres, never
//                                                                     PgBouncer); package.json scripts, or this CLI (Stage 7 jobs)
//   shards     db/shard-migrations          shard_pgmigrations        EVERY tenant shard: s1 (= core), s2, s3, s4 (spare)
//   directory  db/directory-migrations      directory_pgmigrations    pg-directory
//
// Defaults are the compose host ports (infra/compose/docker-compose.runtime.yml) with POSTGRES_USER / POSTGRES_PASSWORD
// from infra/compose/.env. Overrides: SHARD_URLS="s1=postgres://...,s2=postgres://..." and DIRECTORY_URL (for the dev
// environment), SHARD_URLS_TEST / DIRECTORY_URL_TEST (for the test environment).
// From step 5b on the shard registry lives in pg-directory; this static list stays the bootstrap for migrations (a
// shard must be migrated before it can be registered).

export type MigrationSet = 'core' | 'shards' | 'directory';
export type MigrationEnv = 'dev' | 'test';

export interface Target {
  id: string;
  url: string;
}

export const SET_DIRS: Record<MigrationSet, string> = {
  core: 'db/migrations',
  shards: 'db/shard-migrations',
  directory: 'db/directory-migrations',
};

export const SET_TABLES: Record<MigrationSet, string> = {
  core: 'pgmigrations',
  shards: 'shard_pgmigrations',
  directory: 'directory_pgmigrations',
};

/** Host port of each shard's Postgres. s1 is the core database ("postgres"). */
export const SHARD_PORTS: Record<string, number> = { s1: 5434, s2: 5442, s3: 5443, s4: 5444 };
export const DIRECTORY_PORT = 5437;

/** "s1=url,s2=url" -> targets, in the given order. */
export function parseTargetList(spec: string): Target[] {
  const out: Target[] = [];
  for (const part of spec.split(',').map((p) => p.trim()).filter(Boolean)) {
    const eq = part.indexOf('=');
    if (eq <= 0) throw new Error(`bad target "${part}": expected id=postgres://...`);
    const id = part.slice(0, eq).trim();
    const url = part.slice(eq + 1).trim();
    if (!/^postgres(ql)?:\/\//.test(url)) throw new Error(`bad target "${id}": not a postgres:// URL`);
    if (out.some((t) => t.id === id)) throw new Error(`duplicate target "${id}"`);
    out.push({ id, url });
  }
  if (out.length === 0) throw new Error('empty target list');
  return out;
}

function credentials(env: NodeJS.ProcessEnv): string {
  const user = env.POSTGRES_USER;
  const pass = env.POSTGRES_PASSWORD;
  if (!user || !pass) throw new Error('POSTGRES_USER / POSTGRES_PASSWORD not set (infra/compose/.env)');
  return `${encodeURIComponent(user)}:${encodeURIComponent(pass)}`;
}

export function resolveTargets(set: MigrationSet, menv: MigrationEnv, env: NodeJS.ProcessEnv = process.env): Target[] {
  const suffix = menv === 'test' ? '_TEST' : '';
  if (set === 'core') {
    // Postgres itself (node-pg-migrate holds a session advisory lock for the whole run): never PgBouncer.
    const url = env[`DATABASE_URL_DIRECT${suffix}`];
    if (!url) throw new Error(`core: DATABASE_URL_DIRECT${suffix} not set (the core Postgres, not PgBouncer)`);
    if (menv === 'test' && !databaseName(url).includes('test')) throw new Error('test target core: database name must contain "test"');
    return [{ id: 'core', url }];
  }
  const override = set === 'shards' ? env[`SHARD_URLS${suffix}`] : env[`DIRECTORY_URL${suffix}`];
  let targets: Target[];
  if (override) {
    targets = set === 'shards' ? parseTargetList(override) : [{ id: 'directory', url: override }];
  } else {
    const cred = credentials(env);
    const host = env.PG_HOST ?? 'localhost';
    if (set === 'shards') {
      const db = menv === 'test' ? 'eventpulse_test' : (env.POSTGRES_DB ?? 'eventpulse');
      targets = Object.entries(SHARD_PORTS).map(([id, port]) => ({ id, url: `postgres://${cred}@${host}:${port}/${db}` }));
    } else {
      const db = menv === 'test' ? 'directory_test' : 'directory';
      targets = [{ id: 'directory', url: `postgres://${cred}@${host}:${DIRECTORY_PORT}/${db}` }];
    }
  }
  if (menv === 'test') {
    for (const t of targets) {
      if (!databaseName(t.url).includes('test')) throw new Error(`test target ${t.id}: database name must contain "test"`);
    }
  }
  return targets;
}

export function databaseName(url: string): string {
  return decodeURIComponent(new URL(url).pathname.replace(/^\//, ''));
}

/** The URL without its password, for logs. */
export function redact(url: string): string {
  const u = new URL(url);
  if (u.password) u.password = '***';
  return u.toString();
}
