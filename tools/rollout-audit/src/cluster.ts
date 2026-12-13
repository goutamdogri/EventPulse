// The cluster side of rollout-audit (Stage 7 step 9): kubectl / helm / helmfile on one explicit kube context, the edge
// and Prometheus (host ports locally, port-forwards elsewhere), ClickHouse through its pod, k6 phases. Same patterns
// as tests/autoscaling/src/k8s.ts (step 6), kept separate so this tool has no test-package dependency.
import { type ChildProcess, execFile, spawn } from 'node:child_process';
import { appendFileSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { promisify } from 'node:util';
import type { K6Phase } from './verdict.ts';

export const ROOT = resolve(import.meta.dirname, '../../..');
export const CTX = process.env.EP_KUBE_CONTEXT ?? 'k3d-eventpulse';
const pexec = promisify(execFile);
export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
export const log = (msg: string) => process.stderr.write(`[rollout-audit] ${msg}\n`);

export async function run(cmd: string, args: string[], env: Record<string, string> = {}): Promise<string> {
  const { stdout } = await pexec(cmd, args, { cwd: ROOT, maxBuffer: 256 * 1024 * 1024, env: { ...process.env, ...env } });
  return stdout;
}
export const kubectl = (...args: string[]) => run('kubectl', ['--context', CTX, ...args]);
export async function kjson<T = any>(...args: string[]): Promise<T> { return JSON.parse(await kubectl(...args, '-o', 'json')) as T; }

export async function secret(ns: string, name: string, key: string): Promise<string> {
  const s = await kjson(`-n`, ns, 'get', 'secret', name);
  return Buffer.from(s.data[key], 'base64').toString('utf8');
}

/** a kubectl port-forward to a Service; resolves when the local port answers */
export async function portForward(svc: string, ns: string, local: number, remote: number, probe = '/'): Promise<{ url: string; stop: () => void }> {
  const p = spawn('kubectl', ['--context', CTX, '-n', ns, 'port-forward', `svc/${svc}`, `${local}:${remote}`], { stdio: 'ignore' });
  const url = `http://127.0.0.1:${local}`;
  for (let i = 0; i < 40; i++) {
    try {
      await fetch(url + probe, { signal: AbortSignal.timeout(1000) });
      return { url, stop: () => p.kill() };
    } catch {
      await sleep(250);
    }
  }
  p.kill();
  throw new Error(`port-forward ${ns}/${svc} did not answer`);
}

/** a URL when it answers, else a port-forward (the cloud has no host ports) */
export async function reach(url: string | undefined, svc: string, ns: string, local: number, remote: number, probe: string, stops: (() => void)[]): Promise<string> {
  if (url) {
    try {
      await fetch(url + probe, { signal: AbortSignal.timeout(3000) });
      return url;
    } catch {
      /* fall through */
    }
  }
  const pf = await portForward(svc, ns, local, remote, probe);
  stops.push(pf.stop);
  return pf.url;
}

export class Prom {
  private readonly url: string;
  constructor(url: string) {
    this.url = url;
  }
  async query(q: string): Promise<{ metric: Record<string, string>; value: number }[]> {
    const r = await fetch(`${this.url}/api/v1/query?query=${encodeURIComponent(q)}`);
    const j = (await r.json()) as any;
    if (j.status !== 'success') throw new Error(`prometheus: ${JSON.stringify(j).slice(0, 300)}`);
    return j.data.result.map((x: any) => ({ metric: x.metric, value: Number(x.value[1]) }));
  }
  async one(q: string): Promise<number | null> {
    try {
      return (await this.query(q))[0]?.value ?? null;
    } catch {
      return null;
    }
  }
}

/** clickhouse-client inside the ClickHouse pod (its default user) */
export async function ch(sql: string): Promise<string> {
  return (await kubectl('-n', 'ep-data', 'exec', 'clickhouse-0', '--', 'clickhouse-client', '--database', 'eventpulse', '-q', sql)).trim();
}

/** a run-scoped tenant with high limits and one key, through the edge (admin-api); warmed up until a 202 */
export async function loadTenant(edge: string, prefix: string, ratePerS: number): Promise<{ tenant: string; key: string }> {
  const admin = await secret('ep-app', 'ep-app', 'ADMIN_API_KEY');
  const h = { authorization: `Bearer ${admin}`, 'content-type': 'application/json', 'x-ep-operator': 'rollout-audit' };
  const tenant = `${prefix}-${Date.now().toString(36)}`;
  const c = await fetch(`${edge}/v1/admin/tenants`, { method: 'POST', headers: h, body: JSON.stringify({ tenant_id: tenant, name: 'rollout audit' }) });
  if (c.status !== 201 && c.status !== 200) throw new Error(`tenant: ${c.status} ${await c.text()}`);
  // limits far above the load: a 429 must never come from this tenant's own limit
  const r = Math.max(2_000, ratePerS * 10);
  const limits = { rate_per_s: r, burst: r * 2, max_payload_bytes: 65_536, max_inflight: 10_000, action_rate_per_min: 60, action_concurrency: 4, max_rules: 100 };
  const l = await fetch(`${edge}/v1/admin/tenants/${tenant}/limits`, { method: 'PUT', headers: h, body: JSON.stringify(limits) });
  if (l.status !== 200) throw new Error(`limits: ${l.status} ${await l.text()}`);
  const k = await fetch(`${edge}/v1/admin/tenants/${tenant}/api-keys`, { method: 'POST', headers: h, body: JSON.stringify({ label: 'rollout-audit' }) });
  const key = ((await k.json()) as any).api_key;
  if (!key) throw new Error(`api key: ${k.status}`);
  const until = Date.now() + 30_000;
  while (Date.now() < until) {
    const w = await fetch(`${edge}/v1/events`, { method: 'POST', headers: { authorization: `Bearer ${key}`, 'content-type': 'application/json' }, body: JSON.stringify({ event_id: crypto.randomUUID(), type: 'rollout.warmup', occurred_at: new Date().toISOString(), schema_version: 1, payload: {} }) });
    if (w.status === 202) return { tenant, key };
    await sleep(500);
  }
  throw new Error('the new key never got a 202 within 30 s');
}

/** one k6 phase at a constant rate (loadtests/k6/stage-7/ingest-stages.js); stop() ends it early (SIGINT: the summary is still written) */
export function k6Phase(dir: string, name: string, edge: string, key: string, rate: number, maxSeconds: number): { done: Promise<K6Phase>; stop: () => void } {
  mkdirSync(dir, { recursive: true });
  const summary = resolve(dir, `k6-${name}.json`);
  const logf = resolve(dir, `k6-${name}.log`);
  writeFileSync(logf, '');
  const t0 = Date.now();
  const p: ChildProcess = spawn(
    'k6',
    ['run', '-q', '-e', `BASE_URL=${edge}`, '-e', `API_KEYS=${key}`, '-e', `STAGES=${maxSeconds}s:${rate}`, '-e', `START_RATE=${rate}`, '-e', `MAX_VUS=${Math.max(200, rate * 2)}`, '-e', `SUMMARY=${summary}`, 'loadtests/k6/stage-7/ingest-stages.js'],
    { cwd: ROOT, stdio: ['ignore', 'ignore', 'pipe'] },
  );
  p.stderr?.on('data', (d) => appendFileSync(logf, d));
  const done = new Promise<K6Phase>((res, rej) => {
    p.on('exit', () => {
      try {
        res({ ...(JSON.parse(readFileSync(summary, 'utf8')) as Omit<K6Phase, 'seconds'>), seconds: (Date.now() - t0) / 1000 });
      } catch (e) {
        rej(new Error(`k6 ${name}: no summary (${(e as Error).message}); see ${logf}`));
      }
    });
  });
  return { done, stop: () => p.kill('SIGINT') };
}

/** restart count per pod uid in the namespaces */
export async function restarts(nss: string[]): Promise<Map<string, number>> {
  const m = new Map<string, number>();
  for (const ns of nss) {
    const pods = await kjson('-n', ns, 'get', 'pods');
    for (const p of pods.items) m.set(p.metadata.uid, (p.status.containerStatuses ?? []).reduce((a: number, c: any) => a + (c.restartCount ?? 0), 0));
  }
  return m;
}
/** restarts after `a`: increases on pods seen both times, plus any restart of a pod that is new */
export function restartsBetween(a: Map<string, number>, b: Map<string, number>): number {
  let n = 0;
  for (const [uid, v] of b) n += Math.max(0, v - (a.get(uid) ?? 0));
  return n;
}
