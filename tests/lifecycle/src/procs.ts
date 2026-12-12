// Child processes and environments for the lifecycle suite (Stage 7 step 1b): every service as `node dist/main.js`,
// on its own port, test databases only, optionally through Toxiproxy so a dependency can be cut.
import { execFile, spawn } from 'node:child_process';
import type { ChildProcess } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { promisify } from 'node:util';
import { parse } from 'dotenv';

export const REPO = resolve(import.meta.dirname, '../../..');
export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
let nextPort = 19700 + Math.floor(Math.random() * 200);

export interface Proc {
  name: string;
  proc: ChildProcess;
  port: number;
  log: string[];
  exited: Promise<{ code: number | null; signal: NodeJS.Signals | null }>;
  alive(): boolean;
  url(path: string): string;
  status(path: string): Promise<number>;
  json(path: string): Promise<any>;
  term(): Promise<{ code: number | null; signal: NodeJS.Signals | null }>;
  kill(): Promise<{ code: number | null; signal: NodeJS.Signals | null }>;
}

/** `node dist/main.js` of services/<service> with `env` on top of the test environment; the HTTP port goes to `portVar`. */
export function spawnSvc(service: string, env: Record<string, string>, portVar = 'PORT'): Proc {
  const port = nextPort++;
  const log: string[] = [];
  const proc = spawn(process.execPath, ['dist/main.js'], {
    cwd: resolve(REPO, 'services', service),
    env: { ...process.env, LOG_ENABLED: 'true', KAFKA_LOG_LEVEL: 'error', REDIS_RING_DB: '15', [portVar]: String(port), ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  proc.stdout!.on('data', (d) => log.push(String(d)));
  proc.stderr!.on('data', (d) => log.push(String(d)));
  const exited = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((r) => proc.once('exit', (code, signal) => r({ code, signal })));
  const alive = () => proc.exitCode === null && proc.signalCode === null;
  const url = (p: string) => `http://127.0.0.1:${port}${p}`;
  return {
    name: service,
    proc,
    port,
    log,
    exited,
    alive,
    url,
    status: async (p) => (await fetch(url(p), { signal: AbortSignal.timeout(2_000) })).status,
    json: async (p) => (await fetch(url(p), { signal: AbortSignal.timeout(2_000) })).json(),
    term: async () => {
      if (alive()) proc.kill('SIGTERM');
      return exited;
    },
    kill: async () => {
      if (alive()) proc.kill('SIGKILL');
      return exited;
    },
  };
}

export async function waitFor(cond: () => Promise<boolean> | boolean, timeoutMs: number, what: () => string): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      if (await cond()) return;
    } catch {
      /* not yet */
    }
    await sleep(250);
  }
  throw new Error(`timed out after ${timeoutMs} ms waiting for ${what()}`);
}

export async function waitReady(p: Proc, timeoutMs = 60_000): Promise<void> {
  await waitFor(async () => {
    if (!p.alive()) throw new Error('exited');
    return (await p.status('/readyz')) === 200;
  }, timeoutMs, () => `${p.name} on :${p.port} to be ready (alive=${p.alive()})\n${p.log.join('').slice(-3000)}`);
}

/** Variables of a services/<name>/.env.test file (not applied to process.env). */
export const envTest = (service: string): Record<string, string> => parse(readFileSync(resolve(REPO, 'services', service, '.env.test')));

// ------------------------------------------------------------------------------------------------- Toxiproxy
const TOXI = process.env.TOXI_URL ?? 'http://localhost:8474';
const run = promisify(execFile);

/** Creates the proxies if missing (make toxiproxy, idempotent). */
export async function ensureProxies(): Promise<void> {
  await run('make', ['-s', 'toxiproxy'], { cwd: REPO });
}

export async function setProxy(name: string, enabled: boolean): Promise<void> {
  const r = await fetch(`${TOXI}/proxies/${name}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ enabled }) });
  if (!r.ok) throw new Error(`toxiproxy ${name}: ${r.status} ${await r.text()}`);
}

/** The test DATABASE_URL through Toxiproxy's "pgbouncer" proxy (:16432). */
export const viaPgBouncerProxy = (url: string) => url.replace(/@([^/:]+):6432\//, '@$1:16432/');
/** A ClickHouse URL through Toxiproxy's "ch" proxy (:18123). */
export const viaChProxy = (url: string) => url.replace(/:8123\b/, ':18123');

// ------------------------------------------------------------------------------------------------- logs
export const logHas = (p: Proc, re: RegExp) => re.test(p.log.join(''));
