// Stage 6 (step 0): applies a migration set to every database of that set.
//
//   node src/cli.ts <core|shards|directory> <up|status|down> [--env dev|test] [--target s2]
//
//   core      db/migrations on DATABASE_URL_DIRECT (DATABASE_URL_DIRECT_TEST with --env test): the migration job of
//             the Stage 7 images; on the laptop `make migrate` (package.json scripts) does the same
//
//   up       apply pending migrations to every target, in order; stops at the first failure (later targets untouched)
//   status   applied / pending per target
//   down     roll back the LAST migration of ONE target (--target is required)
//
// Shard s1 is the core database, which already holds the tenant tables (db/migrations 0008-0018). On a target whose
// db/migrations history shows it is the core database, the shard baseline (0001_baseline) is recorded as applied
// without running it (node-pg-migrate fake); every later shard migration runs normally there.

import { readdirSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import pg from 'pg';
import { runner } from 'node-pg-migrate';
import { type MigrationEnv, type MigrationSet, SET_DIRS, SET_TABLES, type Target, databaseName, redact, resolveTargets } from './targets.ts';

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '../../..');
const BASELINE = '0001_baseline';
/** A core database has this db/migrations entry: the last one before Stage 6 split the sets. */
const CORE_MARKER = '0018_webhook_security';

function usage(msg?: string): never {
  if (msg) console.error(msg);
  console.error('usage: node src/cli.ts <core|shards|directory> <up|status|down> [--env dev|test] [--target id]');
  process.exit(2);
}

function parseArgs(argv: string[]) {
  const [set, cmd, ...rest] = argv;
  if (set !== 'core' && set !== 'shards' && set !== 'directory') usage(`unknown set "${set ?? ''}"`);
  if (cmd !== 'up' && cmd !== 'status' && cmd !== 'down') usage(`unknown command "${cmd ?? ''}"`);
  let env: MigrationEnv = 'dev';
  let target: string | undefined;
  for (let i = 0; i < rest.length; i++) {
    if (rest[i] === '--env') {
      const v = rest[++i];
      if (v !== 'dev' && v !== 'test') usage(`--env must be dev or test`);
      env = v;
    } else if (rest[i] === '--target') {
      target = rest[++i];
    } else usage(`unknown argument "${rest[i]}"`);
  }
  return { set: set as MigrationSet, cmd, env, target };
}

function migrationFiles(dir: string): string[] {
  return readdirSync(dir)
    .filter((f) => f.endsWith('.sql'))
    .map((f) => f.replace(/\.sql$/, ''))
    .sort();
}

async function withClient<T>(url: string, fn: (c: pg.Client) => Promise<T>): Promise<T> {
  const c = new pg.Client({ connectionString: url, connectionTimeoutMillis: 5_000 });
  await c.connect();
  try {
    return await fn(c);
  } finally {
    await c.end();
  }
}

async function applied(c: pg.Client, table: string): Promise<string[]> {
  const exists = (await c.query('SELECT to_regclass($1) IS NOT NULL AS ok', [`public.${table}`])).rows[0].ok as boolean;
  if (!exists) return [];
  return (await c.query(`SELECT name FROM public.${table} ORDER BY run_on, id`)).rows.map((r) => r.name as string);
}

async function isCoreDatabase(c: pg.Client): Promise<boolean> {
  const exists = (await c.query("SELECT to_regclass('public.pgmigrations') IS NOT NULL AS ok")).rows[0].ok as boolean;
  if (!exists) return false;
  return (await c.query('SELECT 1 FROM public.pgmigrations WHERE name = $1', [CORE_MARKER])).rowCount === 1;
}

async function run(t: Target, set: MigrationSet, opts: { direction: 'up' | 'down'; count?: number; fake?: boolean }) {
  const prefix = `[${set}:${t.id}]`;
  await runner({
    databaseUrl: t.url,
    dir: resolve(ROOT, SET_DIRS[set]),
    migrationsTable: SET_TABLES[set],
    direction: opts.direction,
    count: opts.count ?? (opts.direction === 'up' ? Infinity : 1),
    fake: opts.fake ?? false,
    checkOrder: true,
    ignorePattern: '(\\..*|.*\\.md)', // dotfiles (the default) and the set's README.md
    singleTransaction: true,
    log: (msg: string) => console.log(`${prefix} ${msg}`),
  });
}

async function main() {
  const { set, cmd, env, target } = parseArgs(process.argv.slice(2));
  const dir = resolve(ROOT, SET_DIRS[set]);
  const files = migrationFiles(dir);
  let targets = resolveTargets(set, env);
  if (target) {
    targets = targets.filter((t) => t.id === target);
    if (targets.length === 0) usage(`no target "${target}" in set ${set}`);
  }
  if (cmd === 'down' && !target) usage('down needs --target (one database at a time)');

  for (const t of targets) {
    const label = `[${set}:${t.id}] ${redact(t.url)}`;
    if (cmd === 'status') {
      const done = await withClient(t.url, (c) => applied(c, SET_TABLES[set]));
      const pending = files.filter((f) => !done.includes(f));
      console.log(`${label}\n  applied: ${done.join(', ') || '(none)'}\n  pending: ${pending.join(', ') || '(none)'}`);
      continue;
    }
    if (files.length === 0) {
      console.log(`${label}: no migrations in ${SET_DIRS[set]}`);
      continue;
    }
    if (cmd === 'down') {
      await run(t, set, { direction: 'down' });
      continue;
    }
    if (set === 'shards' && files[0] === BASELINE) {
      const fakeBaseline = await withClient(t.url, async (c) => {
        const done = await applied(c, SET_TABLES[set]);
        return !done.includes(BASELINE) && (await isCoreDatabase(c));
      });
      if (fakeBaseline) {
        console.log(`${label}: core database (${CORE_MARKER} applied): recording ${BASELINE} without running it`);
        await run(t, set, { direction: 'up', count: 1, fake: true });
      }
    }
    console.log(`${label} (${databaseName(t.url)}): up`);
    await run(t, set, { direction: 'up' });
  }
}

main().catch((e: Error) => {
  console.error(`pg-migrate: ${e.message}`);
  process.exit(1);
});
