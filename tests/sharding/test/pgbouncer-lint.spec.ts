// Stage 6 (step 1, S6-F3): every service talks to Postgres through PgBouncer in transaction mode, so source code
// must not reintroduce what that mode breaks. Each rule below is one row of the compatibility list in
// docs/postgres-notes.md. Scans the TypeScript sources of services/ and packages/ that git tracks or would track
// (untracked new files included, ignored ones not; tests excluded).

import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';

const ROOT = resolve(import.meta.dirname, '../../..');

const files = execFileSync('git', ['ls-files', '--cached', '--others', '--exclude-standard', '--', ':(glob)services/*/src/**/*.ts', ':(glob)packages/*/src/**/*.ts'], { cwd: ROOT, encoding: 'utf8' })
  .split('\n')
  .filter((f) => f && !/\.(spec|int-spec|e2e-spec)\.ts$/.test(f));

const sources = files.map((f) => ({ file: f, text: readFileSync(resolve(ROOT, f), 'utf8') }));

function hits(re: RegExp, allow: readonly string[] = []): string[] {
  const out: string[] = [];
  for (const { file, text } of sources) {
    if (allow.includes(file)) continue;
    text.split('\n').forEach((line, i) => {
      if (/^\s*(\/\/|\*)/.test(line)) return; // comments explain the rules; only code counts
      if (re.test(line)) out.push(`${file}:${i + 1}: ${line.trim()}`);
    });
  }
  return out;
}

/** The two places that legitimately hold a session (leader lock, LISTEN); both are given a SESSION pool or URL. */
const SESSION_HOLDERS = ['packages/outbox/src/relay.ts', 'services/rule-engine/src/store.ts'];

describe('PgBouncer transaction-mode lint (S6-F3)', () => {
  it('sees the sources (the scan is not vacuous)', () => {
    expect(files.length).toBeGreaterThan(100);
    expect(files).toContain('packages/pg/src/pool.ts');
  });

  it('pools are built only by packages/pg (createPool): no new pg.Pool / new Pool elsewhere', () => {
    expect(hits(/new\s+(pg\.)?Pool\s*\(/, ['packages/pg/src/pool.ts'])).toEqual([]);
  });

  it('no timeout or options as connection (startup) parameters: PgBouncer refuses them', () => {
    expect(hits(/\b(statement_timeout|lock_timeout|idle_in_transaction_session_timeout)\s*:/)).toEqual([]);
    expect(hits(/\boptions\s*:\s*['"`]\s*-c\b/)).toEqual([]);
  });

  it('no session-level SET: only SET LOCAL (inside a transaction)', () => {
    expect(hits(/['"`]\s*SET\s+(?!LOCAL\b)(SESSION\s+)?[a-z_.]+\s*(=|TO\b)/i)).toEqual([]);
    expect(hits(/['"`]\s*RESET\s+/i)).toEqual([]);
  });

  it('session advisory locks and LISTEN only in the two session holders (which use the session pool)', () => {
    expect(hits(/pg_(try_)?advisory_lock(_shared)?\s*\(/, SESSION_HOLDERS)).toEqual([]);
    expect(hits(/['"`]\s*(UN)?LISTEN\b/, SESSION_HOLDERS)).toEqual([]);
  });

  it('the session holders take their session from the session pool / URL', () => {
    const relay = sources.find((s) => s.file === 'packages/outbox/src/relay.ts')!.text;
    // the functions that take the leader lock and LISTEN get their client from sessionPool, never from the request pool
    const body = (name: string) => relay.match(new RegExp(`private async ${name}\\(\\)[\\s\\S]*?\\n  }\\n`))?.[0] ?? '';
    for (const [fn, needle] of [['ensureLeader', 'pg_try_advisory_lock'], ['startListening', 'LISTEN ']] as const) {
      const b = body(fn);
      expect(b, fn).toContain(needle);
      expect(b, fn).toContain('this.sessionPool.connect()');
      expect(b, fn).not.toContain('this.pool.connect()');
    }
    // Stage 7 step 6c: the rule engine holds no session object any more (no leader lock: partition claims in
    // rule_engine_owners, ordinary transactions through the transaction pool)
    const ruleSrc = ['main.ts', 'store.ts', 'engine.ts'].map((f) => readFileSync(resolve(ROOT, 'services/rule-engine/src', f), 'utf8')).join('\n');
    expect(ruleSrc).not.toMatch(/pg_try_advisory_lock|LeaderLock|databaseUrlSession/);
    // S6-F5 (step 5c): one relay per database, built in sources.ts, each with its own session pool
    const relaySources = readFileSync(resolve(ROOT, 'services/outbox-relay/src/sources.ts'), 'utf8');
    expect(relaySources).toMatch(/kind: 'session'/);
  });

  it('no temp tables or WITH HOLD cursors (session objects)', () => {
    expect(hits(/CREATE\s+(LOCAL\s+)?TEMP(ORARY)?\s+TABLE/i)).toEqual([]);
    expect(hits(/WITH\s+HOLD/i)).toEqual([]);
  });
});
