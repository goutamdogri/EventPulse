// Stage 6 (step 2b, S6-F2): every routed read in the code is listed, with its class, in docs/postgres-notes.md
// ("Every routed read"), and every listed route still exists. A new read through a ReadRouter therefore cannot ship
// without someone deciding (and writing down) whether it may read the replica. Also: replica pools are only built by
// packages/pg (createReplicaReads), so no code can read the replica without going through the router's checks.

import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';

const ROOT = resolve(import.meta.dirname, '../../..');
const files = execFileSync('git', ['ls-files', '--cached', '--others', '--exclude-standard', '--', ':(glob)services/*/src/**/*.ts', ':(glob)packages/*/src/**/*.ts'], { cwd: ROOT, encoding: 'utf8' })
  .split('\n')
  .filter((f) => f && !/\.(spec|int-spec|e2e-spec)\.ts$/.test(f));

/** route -> class as written in the code: primary | tolerant | admin (adminRead()) | dynamic (an expression) */
function routesInCode(): Map<string, { cls: string; file: string }> {
  const out = new Map<string, { cls: string; file: string }>();
  for (const f of files) {
    const text = readFileSync(resolve(ROOT, f), 'utf8');
    for (const m of text.matchAll(/route:\s*'([a-z0-9_.]+)'\s*,\s*class:\s*([^,}\n]+)/g)) {
      const raw = m[2].trim();
      const cls = raw === "'primary'" ? 'primary' : raw === "'tolerant'" ? 'tolerant' : raw === 'adminRead()' ? 'admin' : 'dynamic';
      if (out.has(m[1]) && out.get(m[1])!.cls !== cls) throw new Error(`route ${m[1]} has two classes`);
      out.set(m[1], { cls, file: f });
    }
  }
  return out;
}

function routesInDocs(): Map<string, string> {
  const md = readFileSync(resolve(ROOT, 'docs/postgres-notes.md'), 'utf8');
  const section = md.split('### Every routed read')[1]?.split('\n### ')[0] ?? '';
  const out = new Map<string, string>();
  for (const line of section.split('\n')) {
    const m = line.match(/^\| `([a-z0-9_.]+)` \| [^|]+ \| ([^|]+) \|/);
    if (m) out.set(m[1], m[2].trim().split(':')[0].trim());
  }
  return out;
}

describe('read routes (S6-F2)', () => {
  const code = routesInCode();
  const docs = routesInDocs();

  it('sees routes on both sides (the check is not vacuous)', () => {
    expect(code.size).toBeGreaterThanOrEqual(20);
    expect(docs.size).toBeGreaterThanOrEqual(20);
    expect(code.get('cfg.snapshot')?.cls).toBe('tolerant');
  });

  it('every route in the code is documented, with the same class', () => {
    const problems: string[] = [];
    for (const [route, { cls, file }] of code) {
      if (!docs.has(route)) problems.push(`${route} (${file}) is not in docs/postgres-notes.md "Every routed read"`);
      else if (docs.get(route) !== cls) problems.push(`${route}: class ${cls} in ${file}, "${docs.get(route)}" in the docs`);
    }
    expect(problems).toEqual([]);
  });

  it('every documented route still exists in the code', () => {
    expect([...docs.keys()].filter((r) => !code.has(r))).toEqual([]);
  });

  it('replica pools are built only by packages/pg (createReplicaReads), never by a service', () => {
    const offenders: string[] = [];
    for (const f of files) {
      if (f.startsWith('packages/pg/')) continue;
      const text = readFileSync(resolve(ROOT, f), 'utf8');
      if (/new ReplicaLagProbe\(|new ReadRouter\(|createPool\([^)]*replicaUrl|DATABASE_URL_REPLICA['"]?\]/.test(text)) offenders.push(f);
    }
    expect(offenders).toEqual([]);
  });
});
