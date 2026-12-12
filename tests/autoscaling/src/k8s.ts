// Helpers of the autoscaling tests (Stage 7 step 6): kubectl on the k3d context, Prometheus (k3d :19090), the edge
// (Envoy :18080), k6 runs, and the timeline a test records while it scales.
import { execFile, execFileSync, spawn } from 'node:child_process';
import { appendFileSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { promisify } from 'node:util';

export const ROOT = resolve(import.meta.dirname, '../../..');
const CTX = process.env.EP_KUBE_CONTEXT ?? 'k3d-eventpulse';
export const NS = 'ep-app';
export const EDGE = process.env.EDGE_URL ?? 'http://localhost:18080';
export const PROM = process.env.PROM_URL ?? 'http://localhost:19090';
const pexec = promisify(execFile);

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** kubectl on the cluster's context (never the current one). */
export async function kubectl(...args: string[]): Promise<string> {
  const { stdout } = await pexec('kubectl', ['--context', CTX, ...args], { maxBuffer: 64 * 1024 * 1024 });
  return stdout;
}
export const kubectlSync = (...args: string[]) => execFileSync('kubectl', ['--context', CTX, ...args], { encoding: 'utf8', maxBuffer: 64 * 1024 * 1024 });
export async function kjson<T = any>(...args: string[]): Promise<T> {
  return JSON.parse(await kubectl(...args, '-o', 'json')) as T;
}

export async function secret(name: string, key: string, ns = NS): Promise<string> {
  const s = await kjson('-n', ns, 'get', 'secret', name);
  return Buffer.from(s.data[key], 'base64').toString('utf8');
}

export interface Replicas {
  spec: number;
  ready: number;
}
export async function deployment(name: string): Promise<Replicas> {
  const d = await kjson('-n', NS, 'get', 'deploy', name);
  return { spec: d.spec.replicas ?? 0, ready: d.status.readyReplicas ?? 0 };
}

export async function hpa(name: string): Promise<{ current: number; desired: number; cpu: number | null; min: number; max: number }> {
  const h = await kjson('-n', NS, 'get', 'hpa', name);
  const m = (h.status.currentMetrics ?? []).find((x: any) => x.type === 'Resource' && x.resource?.name === 'cpu');
  return { current: h.status.currentReplicas ?? 0, desired: h.status.desiredReplicas ?? 0, cpu: m?.resource?.current?.averageUtilization ?? null, min: h.spec.minReplicas, max: h.spec.maxReplicas };
}

/** A counter read from every pod of a Deployment by the pod itself (kubectl exec: the image's node fetches its own
 * /metrics). Prometheus scrapes the apps every 30 s, too coarse for a drain that lasts seconds; the API server's pod
 * proxy is refused by the namespace's NetworkPolicies. -> {pod: value} (pods that do not answer are left out). */
export async function podCounters(selector: string, port: number, metric: string, labels: string): Promise<Record<string, number>> {
  const pods = (await kjson('-n', NS, 'get', 'pods', '-l', selector)).items.filter((p: any) => p.status.phase === 'Running').map((p: any) => p.metadata.name as string);
  const js = `fetch('http://127.0.0.1:${port}/metrics').then(r=>r.text()).then(t=>{let s=0;for(const l of t.split('\\n'))if(l.startsWith(${JSON.stringify(metric + '{')})&&l.includes(${JSON.stringify(labels)}))s+=Number(l.slice(l.lastIndexOf(' ')+1));console.log(s)})`;
  const out: Record<string, number> = {};
  await Promise.all(pods.map(async (p: string) => {
    try {
      out[p] = Number((await kubectl('-n', NS, 'exec', p, '--', '/nodejs/bin/node', '-e', js)).trim());
    } catch {
      /* starting or gone */
    }
  }));
  return out;
}

/** Records consumed between two podCounters readings (a pod new in `b` counts from 0; a restarted pod from 0 again). */
export function consumedBetween(a: Record<string, number>, b: Record<string, number>): { total: number; pods: number } {
  let total = 0;
  let pods = 0;
  for (const [p, v] of Object.entries(b)) {
    const d = v >= (a[p] ?? 0) ? v - (a[p] ?? 0) : v;
    total += d;
    if (d > 0) pods++;
  }
  return { total, pods };
}

/** One Prometheus instant query -> [{labels, value}]. */
export async function prom(query: string): Promise<{ metric: Record<string, string>; value: number }[]> {
  const r = await fetch(`${PROM}/api/v1/query?query=${encodeURIComponent(query)}`);
  const j = (await r.json()) as any;
  if (j.status !== 'success') throw new Error(`prometheus: ${JSON.stringify(j).slice(0, 300)}`);
  return j.data.result.map((x: any) => ({ metric: x.metric, value: Number(x.value[1]) }));
}
export const prom1 = async (q: string) => (await prom(q))[0]?.value ?? null;

/** A tenant through admin-api (via the edge) with high limits and one API key: the load generator's identity. */
export async function loadTenant(prefix: string, ratePerS = 20_000): Promise<{ tenant: string; key: string }> {
  const admin = await secret('ep-app', 'ADMIN_API_KEY');
  const h = { authorization: `Bearer ${admin}`, 'content-type': 'application/json', 'x-ep-operator': 'autoscaling-test' };
  const tenant = `${prefix}-${Date.now().toString(36)}`;
  const c = await fetch(`${EDGE}/v1/admin/tenants`, { method: 'POST', headers: h, body: JSON.stringify({ tenant_id: tenant, name: 'autoscaling test' }) });
  if (c.status !== 201 && c.status !== 200) throw new Error(`tenant: ${c.status} ${await c.text()}`);
  const limits = { rate_per_s: ratePerS, burst: ratePerS * 2, max_payload_bytes: 65_536, max_inflight: 10_000, action_rate_per_min: 60, action_concurrency: 4, max_rules: 100 };
  const l = await fetch(`${EDGE}/v1/admin/tenants/${tenant}/limits`, { method: 'PUT', headers: h, body: JSON.stringify(limits) });
  if (l.status !== 200) throw new Error(`limits: ${l.status} ${await l.text()}`);
  const k = await fetch(`${EDGE}/v1/admin/tenants/${tenant}/api-keys`, { method: 'POST', headers: h, body: JSON.stringify({ label: 'autoscaling' }) });
  const key = ((await k.json()) as any).api_key;
  if (!key) throw new Error(`api key: ${k.status}`);
  // the key and the limits reach ingest-api's caches (config.changed / TTL) before the load
  const until = Date.now() + 30_000;
  while (Date.now() < until) {
    const r = await fetch(`${EDGE}/v1/events`, { method: 'POST', headers: { authorization: `Bearer ${key}`, 'content-type': 'application/json' }, body: JSON.stringify({ event_id: crypto.randomUUID(), type: 'autoscaling.warmup', occurred_at: new Date().toISOString(), schema_version: 1, payload: {} }) });
    if (r.status === 202) break;
    await sleep(500);
  }
  return { tenant, key };
}

export interface K6Summary {
  requests: number;
  failed: number;
  by_status: Record<string, number>;
  latency_ms: Record<string, number> | null;
  dropped_iterations: number;
}

/** k6 loadtests/k6/stage-7/ingest-stages.js in the background; await `done` for its summary. */
export function k6(name: string, stages: string, keys: string[], extra: Record<string, string> = {}): { done: Promise<K6Summary>; stop: () => void } {
  const summary = resolve(ROOT, `.run/autoscaling/k6-${name}.json`);
  mkdirSync(dirname(summary), { recursive: true });
  const p = spawn('k6', ['run', '-q', '-e', `BASE_URL=${EDGE}`, '-e', `API_KEYS=${keys.join(',')}`, '-e', `STAGES=${stages}`, '-e', `SUMMARY=${summary}`, ...Object.entries(extra).flatMap(([k, v]) => ['-e', `${k}=${v}`]), 'loadtests/k6/stage-7/ingest-stages.js'], { cwd: ROOT, stdio: ['ignore', 'pipe', 'pipe'] });
  let err = '';
  const log = resolve(ROOT, `.run/autoscaling/k6-${name}.log`);
  writeFileSync(log, '');
  p.stderr.on('data', (d) => {
    err += d;
    appendFileSync(log, d);
  });
  p.stdout.on('data', () => undefined);
  const done = new Promise<K6Summary>((res, rej) => {
    p.on('exit', () => {
      try {
        res(JSON.parse(readFileSync(summary, 'utf8')) as K6Summary);
      } catch (e) {
        rej(new Error(`k6 ${name}: no summary (${(e as Error).message}) ${err.slice(-1500)}`));
      }
    });
  });
  return { done, stop: () => p.kill('SIGINT') };
}

/** A sampled series while a test runs: {t (s since start), ...fields}. */
export class Timeline<T extends Record<string, unknown>> {
  readonly rows: ({ t: number } & T)[] = [];
  private readonly t0 = Date.now();
  private timer: NodeJS.Timeout | null = null;
  private busy = false;

  constructor(private readonly sample: () => Promise<T>, private readonly everyMs = 2_000) {}

  start(): this {
    this.timer = setInterval(() => {
      if (this.busy) return;
      this.busy = true;
      this.sample()
        .then((s) => this.rows.push({ t: Math.round((Date.now() - this.t0) / 100) / 10, ...s }))
        .catch(() => undefined)
        .finally(() => (this.busy = false));
    }, this.everyMs);
    return this;
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
  }

  get elapsedS(): number {
    return (Date.now() - this.t0) / 1000;
  }
}

/** docs/generated/<name>.json (merged with what is there: one file, several tests). */
export function report(name: string, key: string, value: unknown): void {
  const p = resolve(ROOT, `docs/generated/${name}.json`);
  let cur: Record<string, unknown> = {};
  try {
    cur = JSON.parse(readFileSync(p, 'utf8'));
  } catch {
    /* new */
  }
  cur.generated_at = new Date().toISOString();
  cur.caveat = 'local k3d on one laptop: k6, the cluster and the data plane share one CPU; the scale-up times and CPU numbers must be measured again in the cloud (Appendix A)';
  cur[key] = value;
  writeFileSync(p, `${JSON.stringify(cur, null, 2)}\n`);
}

/** Changes of a value over a timeline: [{t, from, to}] (flapping = an increase after a decrease began). */
export function changes<T>(rows: { t: number }[], get: (r: any) => T): { t: number; from: T; to: T }[] {
  const out: { t: number; from: T; to: T }[] = [];
  for (let i = 1; i < rows.length; i++) {
    const a = get(rows[i - 1]);
    const b = get(rows[i]);
    if (a !== b) out.push({ t: rows[i].t, from: a, to: b });
  }
  return out;
}
