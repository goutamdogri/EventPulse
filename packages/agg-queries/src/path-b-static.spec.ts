// S4-F6 static guard: Path B tables hold SEVERAL versions of a row until a background merge (ReplacingMergeTree), so a
// read without FINAL or argMax(col, version) double counts. Every committed Path B query must collapse versions.
import { readdirSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { PATH_B_TABLES, queriesDir } from './sources.js';

const dir = resolve(queriesDir(), 'path_b');
const stripComments = (sql: string) => sql.replace(/--.*$/gm, '');

describe('clickhouse/queries/path_b', () => {
  const files = readdirSync(dir).filter((f) => f.endsWith('.sql'));

  it('has the query files the sources use', () => {
    expect(files).toEqual(expect.arrayContaining(['windows.sql', 'windows_argmax.sql', 'top_types.sql']));
  });

  it.each(files)('%s collapses versions with FINAL or argMax (outside comments), or says why it needs none', (f) => {
    const sql = readFileSync(resolve(dir, f), 'utf8');
    if (/^-- .*path_b: no version collapse needed: \S/m.test(sql)) return; // e.g. watermark.sql: max() over versions
    expect(stripComments(sql)).toMatch(/\bFINAL\b|\bargMax\s*\(/);
  });

  it('no query outside path_b reads a Path B table (they would skip the guard)', () => {
    const others = ['reference', 'path_a', 'diagnostics'].flatMap((d) => readdirSync(resolve(queriesDir(), d)).filter((f) => f.endsWith('.sql')).map((f) => resolve(queriesDir(), d, f)));
    for (const p of others) {
      const sql = stripComments(readFileSync(p, 'utf8'));
      for (const t of Object.values(PATH_B_TABLES)) expect(sql, p).not.toMatch(new RegExp(`\\b${t}\\b(?!_mv)`));
    }
  });
});
