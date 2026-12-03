// ClickHouse migrations (S4-F1): clickhouse/migrations/NNNN_name.sql, applied in order by tools/ch-migrate.
//
// ClickHouse has no transactional DDL, so a half-applied file cannot be rolled back. The rules that make that safe:
//   - every statement is idempotent (CREATE ... IF NOT EXISTS, ALTER ... IF NOT EXISTS), so a file that failed
//     halfway is simply run again after the fix;
//   - a file is recorded in schema_migrations only after ALL its statements succeeded;
//   - an applied file must never change: its sha256 is stored, and a changed checksum stops the run (write a new
//     migration instead). There are no down migrations: going back is a new forward migration.
//
// File format: SQL statements separated by ";" at the end of a line. Lines starting with "--" are comments (also
// inside the file's "variants" blocks, which are documentation, never executed).

import { createHash } from 'node:crypto';
import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import type { Ch } from './client.js';

export interface Migration {
  version: number;
  name: string;
  file: string;
  checksum: string;
  statements: string[];
}

export interface AppliedMigration {
  version: number;
  name: string;
  checksum: string;
}

export interface MigrationPlan {
  applied: AppliedMigration[];
  pending: Migration[];
}

const FILE_RE = /^(\d{4})_([a-z0-9_]+)\.sql$/;

/** Statements of a migration file: comments dropped, split on ";" at the end of a line. */
export function splitStatements(sql: string): string[] {
  const body = sql
    .split('\n')
    .filter((l) => !l.trim().startsWith('--'))
    .join('\n');
  return body
    .split(/;[ \t]*(?:\n|$)/)
    .map((s) => s.trim())
    .filter((s) => s.length > 0);
}

export function loadMigrations(dir: string): Migration[] {
  const files = readdirSync(dir).filter((f) => f.endsWith('.sql')).sort();
  const out: Migration[] = [];
  for (const f of files) {
    const m = FILE_RE.exec(f);
    if (!m) throw new Error(`migration file name must be NNNN_name.sql: ${f}`);
    const text = readFileSync(join(dir, f), 'utf8');
    const version = Number(m[1]);
    if (out.some((x) => x.version === version)) throw new Error(`two migrations with version ${m[1]}`);
    out.push({ version, name: m[2], file: f, checksum: createHash('sha256').update(text).digest('hex'), statements: splitStatements(text) });
  }
  return out;
}

const HISTORY_DDL = `
CREATE TABLE IF NOT EXISTS schema_migrations (
  version    UInt32,
  name       String,
  checksum   String,
  applied_at DateTime64(3, 'UTC') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(applied_at)
ORDER BY version`;

export async function plan(ch: Ch, migrations: Migration[]): Promise<MigrationPlan> {
  await ch.command(HISTORY_DDL);
  const applied = await ch.query<AppliedMigration>('SELECT version, name, checksum FROM schema_migrations FINAL ORDER BY version');
  const byVersion = new Map(applied.map((a) => [Number(a.version), a]));
  for (const m of migrations) {
    const a = byVersion.get(m.version);
    if (a && a.checksum !== m.checksum) {
      throw new Error(`migration ${m.file} was changed after it was applied (checksum ${a.checksum.slice(0, 12)} -> ${m.checksum.slice(0, 12)}): write a new migration instead`);
    }
  }
  return { applied: applied.map((a) => ({ ...a, version: Number(a.version) })), pending: migrations.filter((m) => !byVersion.has(m.version)) };
}

/** Applies every pending migration in order. Returns the files applied. */
export async function applyMigrations(ch: Ch, migrations: Migration[], log: (s: string) => void = () => undefined): Promise<Migration[]> {
  const { pending } = await plan(ch, migrations);
  for (const m of pending) {
    log(`applying ${m.file} (${m.statements.length} statement${m.statements.length === 1 ? '' : 's'})`);
    for (const s of m.statements) await ch.command(s);
    await ch.insertBatch('schema_migrations', [{ version: m.version, name: m.name, checksum: m.checksum }]);
  }
  return pending;
}
