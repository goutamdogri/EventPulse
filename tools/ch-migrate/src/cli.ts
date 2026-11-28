// ch-migrate (S4-F1): ClickHouse schema migrations. See packages/clickhouse/src/migrations.ts for the rules.
//
//   ch-migrate up        create the database if missing, apply every pending clickhouse/migrations/*.sql in order
//   ch-migrate status    applied and pending files (fails if an applied file was changed)
//
// Env: CLICKHOUSE_URL, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD, CLICKHOUSE_DB (eventpulse; tests: eventpulse_test),
//      CH_MIGRATIONS_DIR (default <repo>/clickhouse/migrations).
// make ch-migrate / make ch-migrate-test read infra/compose/.env; variables already set in the environment win.
// Exit: 0 ok, 1 a migration failed or was changed, 64 usage.

import { resolve } from 'node:path';
import { Ch, assertIdentifier, applyMigrations, loadChConfig, loadMigrations, migrationPlan } from '@eventpulse/clickhouse';

const cmd = process.argv[2] ?? 'up';
if (!['up', 'status'].includes(cmd)) {
  console.error('usage: ch-migrate up|status');
  process.exit(64);
}

const cfg = loadChConfig(process.env, 'ch-migrate');
const database = assertIdentifier(cfg.database);
const dir = process.env.CH_MIGRATIONS_DIR || resolve(import.meta.dirname, '../../../clickhouse/migrations');

async function main() {
  const migrations = loadMigrations(dir);
  if (cmd === 'up') {
    const admin = new Ch({ ...cfg, database: 'default' });
    try {
      await admin.command(`CREATE DATABASE IF NOT EXISTS ${database}`);
    } finally {
      await admin.close();
    }
  }
  const ch = new Ch(cfg);
  try {
    if (cmd === 'status') {
      const p = await migrationPlan(ch, migrations);
      for (const a of p.applied) console.log(`applied  ${String(a.version).padStart(4, '0')}_${a.name}`);
      for (const m of p.pending) console.log(`pending  ${m.file}`);
      return;
    }
    const done = await applyMigrations(ch, migrations, (l) => console.log(`[ch-migrate] ${database}: ${l}`));
    console.log(`[ch-migrate] ${database}: ${done.length === 0 ? 'up to date' : `${done.length} applied`} (${migrations.length} migration file(s))`);
  } finally {
    await ch.close();
  }
}

main().catch((e) => {
  console.error(`[ch-migrate] ${database}: FAILED: ${(e as Error).message}`);
  process.exit(1);
});
