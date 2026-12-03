// Guard (S4-F1): values reach ClickHouse SQL only as query parameters ({name:Type}), never interpolated into the
// text. Scans every non-test TypeScript file of the repo's packages, services and tools for a .query(`...${...}...`)
// call. DDL identifiers in .command() go through assertIdentifier() and are not checked here.
import { readdirSync, readFileSync, statSync } from 'node:fs';
import { join, relative, resolve } from 'node:path';

const REPO = resolve(import.meta.dirname, '../../..');
const ROOTS = ['packages', 'services', 'tools'];
const SKIP = new Set(['node_modules', 'dist', 'test']);

function* tsFiles(dir: string): Generator<string> {
  for (const name of readdirSync(dir)) {
    if (SKIP.has(name)) continue;
    const p = join(dir, name);
    if (statSync(p).isDirectory()) yield* tsFiles(p);
    else if (p.endsWith('.ts') && !p.endsWith('.spec.ts') && !p.endsWith('.d.ts')) yield p;
  }
}

// .query(`...`) or .query<T>(`...`): the first argument is a template literal.
const QUERY_TEMPLATE = /\.query\s*(?:<[^>(]*>)?\s*\(\s*`([^`]*)`/g;

describe('ClickHouse SQL is parameterized', () => {
  it('no .query() template literal interpolates a value', () => {
    const offenders: string[] = [];
    for (const root of ROOTS) {
      for (const f of tsFiles(join(REPO, root))) {
        const text = readFileSync(f, 'utf8');
        if (!text.includes('@eventpulse/clickhouse') && !f.includes(join('packages', 'clickhouse'))) continue;
        for (const m of text.matchAll(QUERY_TEMPLATE)) if (m[1].includes('${')) offenders.push(`${relative(REPO, f)}: ${m[1].slice(0, 80).replace(/\s+/g, ' ')}`);
      }
    }
    expect(offenders, 'use query parameters ({name:Type}) instead of ${...}').toEqual([]);
  });

  it('the scan finds parameterized queries (it is not vacuous)', () => {
    const text = readFileSync(join(REPO, 'services/sink-clickhouse/src/dedup-tracker.ts'), 'utf8');
    expect([...text.matchAll(QUERY_TEMPLATE)].length).toBeGreaterThan(0);
  });
});
