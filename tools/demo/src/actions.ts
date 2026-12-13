// Step 10.3: the local implementation of Actions (runner.ts): k6, agg-flood and `make up` processes, docker, the
// Toxiproxy API, the audit CLI, ingest-api for markers, Grafana for annotations. Stage 7 swaps this file's chaos
// methods (dockerStop, killService, ...) for Kubernetes ones; the scenarios stay as they are.
//
// Secrets: API keys go to k6 and ingest-api in the environment / Authorization header only; nothing here prints one.

import { spawn, spawnSync } from 'node:child_process';
import type { ChildProcess } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { closeSync, existsSync, mkdirSync, openSync, readFileSync, readdirSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import type { Actions } from './runner.ts';
import type { LoadPlan, Scenario } from './scenarios.ts';
import { DEMO_TENANTS, keyVar } from './seed.ts';

export const REPO = resolve(import.meta.dirname, '../../..');
const RUN = resolve(REPO, '.run');

/** `make up` services: .run/<name>.pid, services/<dir>, its HTTP port (scripts/up.sh). */
export function serviceOf(name: string): { dir: string; port: number; env: Record<string, string> } | null {
  const fixed: Record<string, number> = { 'ingest-api': 8000, 'sink-clickhouse': 8030, 'admin-api': 8020, 'outbox-relay': 8021, processor: 8040, 'query-api': 8050, 'rule-engine': 8060, notifier: 8070, 'tenant-migrator': 8100, 'partition-maint': 8110 };
  if (fixed[name]) return { dir: name, port: fixed[name]!, env: {} };
  const m = /^realtime-gateway-([1-4])$/.exec(name);
  if (!m) return null;
  const i = Number(m[1]);
  const port = i === 4 ? 8124 : 8119 + i; // :8123 is ClickHouse
  return { dir: 'realtime-gateway', port, env: { PORT: String(port), GW_INSTANCE_ID: `gw-${i}` } };
}

const sh = (cmd: string, args: string[]) => {
  const r = spawnSync(cmd, args, { encoding: 'utf8' });
  if (r.status !== 0) throw new Error(`${cmd} ${args.join(' ')}: ${(r.stderr || r.stdout || '').trim().slice(0, 300)}`);
  return r.stdout;
};

export interface LocalOptions {
  keys: Record<string, string>;
  ingestUrl?: string;
  toxiUrl?: string;
  grafanaUrl?: string;
  /** Grafana service-account token (GRAFANA_TOKEN); no token = no annotations (logged once) */
  grafanaToken?: string;
  outDir: string;
}

export class LocalActions implements Actions {
  private k6: ChildProcess | null = null;
  private flood: ChildProcess | null = null;
  /** set on Ctrl-C: stopLoad kills at once instead of waiting for k6 to finish */
  aborting = false;
  private readonly runningAtStart: Set<string>;
  private grafanaWarned = false;

  private readonly o: LocalOptions;

  constructor(o: LocalOptions) {
    this.o = o;
    this.runningAtStart = new Set(this.containers());
  }

  log(line: string): void {
    process.stdout.write(`${new Date().toISOString().slice(11, 19)} ${line}\n`);
  }

  private containers(): string[] {
    try {
      return sh('docker', ['ps', '--format', '{{.Names}}']).split('\n').filter((n) => n.startsWith('ep-'));
    } catch {
      return [];
    }
  }

  async startLoad(plan: LoadPlan, seconds: number, runId: string): Promise<void> {
    mkdirSync(this.o.outDir, { recursive: true });
    const env: Record<string, string> = {
      ...process.env as Record<string, string>,
      BASE_URL: this.o.ingestUrl ?? 'http://localhost:8000',
      TENANTS: Object.entries(plan.tenants).map(([t, r]) => `${t}=${r}`).join(','),
      DURATION: String(seconds),
      RUN_ID: runId,
      SUMMARY_PATH: resolve(REPO, 'loadtests/results', runId, 'k6-summary.json'),
    };
    mkdirSync(resolve(REPO, 'loadtests/results', runId), { recursive: true });
    for (const t of DEMO_TENANTS) if (this.o.keys[t]) env[keyVar(t)] = this.o.keys[t]!;
    if (plan.spike) Object.assign(env, { SPIKE_TENANT: plan.spike.tenant, SPIKE_X: String(plan.spike.x), SPIKE_AT: String(plan.spike.atS), SPIKE_FOR: String(plan.spike.forS) });
    if (plan.noisy) Object.assign(env, { NOISY_TENANT: plan.noisy.tenant, NOISY_RATE: String(plan.noisy.rate), NOISY_AT: String(plan.noisy.atS), NOISY_FOR: String(plan.noisy.forS) });
    const out = openSync(resolve(this.o.outDir, 'k6.log'), 'a');
    this.k6 = spawn('k6', ['run', '--quiet', resolve(REPO, 'tools/demo/k6/ingest.js')], { env, stdio: ['ignore', out, out] });
    closeSync(out);
    this.log(`load: k6 for ${seconds} s (${env.TENANTS}${plan.spike ? `, spike ${plan.spike.tenant} x${plan.spike.x}` : ''}${plan.noisy ? `, noisy ${plan.noisy.tenant} ${plan.noisy.rate}/s` : ''}), log ${this.o.outDir}/k6.log`);
  }

  private async end(p: ChildProcess | null, graceMs: number): Promise<void> {
    if (!p || p.exitCode !== null || p.signalCode !== null) return;
    const done = new Promise<void>((r) => p.once('exit', () => r()));
    if (this.aborting) p.kill('SIGINT');
    const t = setTimeout(() => p.kill('SIGINT'), this.aborting ? 0 : graceMs);
    const k = setTimeout(() => p.kill('SIGKILL'), (this.aborting ? 0 : graceMs) + 10_000);
    await done;
    clearTimeout(t);
    clearTimeout(k);
  }

  async stopLoad(): Promise<void> {
    await this.end(this.k6, 60_000);
    this.k6 = null;
  }

  async startFlood(f: NonNullable<Scenario['flood']>, seconds: number): Promise<void> {
    const out = openSync(resolve(this.o.outDir, 'agg-flood.log'), 'a');
    this.flood = spawn('node', ['--env-file-if-exists=infra/compose/.env', 'tools/agg-flood/src/cli.ts', 'run', '--rate', `${f.rate}/s`, '--spike-at', `${f.atS}s`, '--spike-x', String(f.spikeX), '--spike-for', `${f.forS}s`, '--duration', `${seconds}s`], { cwd: REPO, stdio: ['ignore', out, out] });
    closeSync(out);
    this.log(`agg-flood: ${f.rate}/s, x${f.spikeX} at ${f.atS} s (tenants synthetic-*; the gateway needs GW_SYNTHETIC_TOPIC)`);
  }

  async stopFlood(): Promise<void> {
    await this.end(this.flood, 15_000);
    this.flood = null;
  }

  async marker(scenario: string, phase: string, text: string): Promise<void> {
    const url = `${this.o.ingestUrl ?? 'http://localhost:8000'}/v1/events`;
    // event ids NOT of the run's prefix: the audit counts exactly k6's events
    for (const t of DEMO_TENANTS) {
      const key = this.o.keys[t];
      if (!key) continue;
      await fetch(url, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: `Bearer ${key}` },
        body: JSON.stringify({ event_id: randomUUID(), type: 'demo_marker', occurred_at: new Date().toISOString(), schema_version: 1, payload: { scenario, phase } }),
        signal: AbortSignal.timeout(3000),
      }).catch(() => undefined);
    }
    if (!this.o.grafanaToken) {
      if (!this.grafanaWarned) this.log('markers: no GRAFANA_TOKEN, Grafana annotations skipped (demo_marker events are still written)');
      this.grafanaWarned = true;
      return;
    }
    await fetch(`${this.o.grafanaUrl ?? 'http://localhost:3000'}/api/annotations`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${this.o.grafanaToken}` },
      body: JSON.stringify({ time: Date.now(), tags: ['demo', scenario, phase], text: `${scenario}: ${phase} - ${text}` }),
      signal: AbortSignal.timeout(3000),
    });
  }

  async dockerStop(c: string): Promise<void> {
    this.log(`chaos: docker stop ${c}`);
    sh('docker', ['stop', c]);
  }

  async dockerStart(c: string): Promise<void> {
    this.log(`chaos: docker start ${c}`);
    sh('docker', ['start', c]);
  }

  async killService(name: string): Promise<void> {
    const f = resolve(RUN, `${name}.pid`);
    if (!existsSync(f)) throw new Error(`${name} is not running from make up (no ${f})`);
    const pid = Number(readFileSync(f, 'utf8').trim());
    this.log(`chaos: SIGKILL ${name} (pid ${pid})`);
    process.kill(pid, 'SIGKILL');
  }

  async startService(name: string): Promise<void> {
    const s = serviceOf(name);
    if (!s) throw new Error(`unknown service ${name}`);
    // the same command as scripts/up.sh's start(), appending to its log
    const out = openSync(resolve(RUN, `${name}.log`), 'a');
    const p = spawn('node', ['--import', '@eventpulse/telemetry/register', '--env-file=.env', 'dist/main.js'], { cwd: resolve(REPO, 'services', s.dir), env: { ...process.env, ...s.env }, stdio: ['ignore', out, out], detached: true });
    closeSync(out);
    p.unref();
    writeFileSync(resolve(RUN, `${name}.pid`), `${p.pid}\n`);
    this.log(`recover: started ${name} (pid ${p.pid}), waiting for :${s.port}/readyz`);
    for (let i = 0; i < 90; i++) {
      const ok = await fetch(`http://localhost:${s.port}/readyz`, { signal: AbortSignal.timeout(1000) }).then((r) => r.ok, () => false);
      if (ok) return;
      await new Promise((r) => setTimeout(r, 1000));
    }
    throw new Error(`${name} not ready after 90 s (see .run/${name}.log)`);
  }

  private toxi(path: string, init?: RequestInit) {
    return fetch(`${this.o.toxiUrl ?? 'http://localhost:8474'}${path}`, { ...init, signal: AbortSignal.timeout(3000) });
  }

  async toxicAdd(proxy: string, name: string, attributes: Record<string, number>): Promise<void> {
    this.log(`chaos: toxic ${name} on ${proxy} ${JSON.stringify(attributes)}`);
    const r = await this.toxi(`/proxies/${proxy}/toxics`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ name, type: 'latency', stream: 'downstream', toxicity: 1, attributes }) });
    if (!r.ok) throw new Error(`toxiproxy: HTTP ${r.status} (make toxiproxy creates the proxies)`);
  }

  async toxicRemove(proxy: string, name: string): Promise<void> {
    this.log(`recover: toxic ${name} removed`);
    const r = await this.toxi(`/proxies/${proxy}/toxics/${name}`, { method: 'DELETE' });
    if (!r.ok && r.status !== 404) throw new Error(`toxiproxy: HTTP ${r.status}`);
  }

  private audit(args: string[]): number {
    const r = spawnSync('node', ['--env-file-if-exists=infra/compose/.env', 'tools/audit/src/cli.ts', ...args], { cwd: REPO, stdio: 'inherit' });
    return r.status ?? 2;
  }

  async auditStart(runId: string): Promise<void> {
    if (this.audit(['start', runId]) !== 0) throw new Error('audit start failed');
  }

  async auditEnd(runId: string): Promise<number> {
    return this.audit(['end', runId]);
  }

  async health(): Promise<string[]> {
    const problems: string[] = [];
    for (const f of existsSync(RUN) ? readdirSync(RUN).filter((x) => x.endsWith('.pid')) : []) {
      const s = serviceOf(f.slice(0, -4));
      if (!s) continue;
      const ok = await fetch(`http://localhost:${s.port}/readyz`, { signal: AbortSignal.timeout(2000) }).then((r) => r.ok, () => false);
      if (!ok) problems.push(`${f.slice(0, -4)} /readyz not 200`);
    }
    const now = new Set(this.containers());
    for (const c of this.runningAtStart) if (!now.has(c)) problems.push(`container ${c} stopped`);
    const proxies = await this.toxi('/proxies').then((r) => (r.ok ? (r.json() as Promise<Record<string, { toxics?: unknown[] }>>) : null), () => null);
    for (const [name, p] of Object.entries(proxies ?? {})) if (p.toxics?.length) problems.push(`toxics left on proxy ${name}`);
    return problems;
  }

  sleep(ms: number, signal: AbortSignal): Promise<void> {
    return new Promise((res, rej) => {
      if (signal.aborted) return rej(new Error('aborted'));
      const t = setTimeout(res, ms);
      signal.addEventListener('abort', () => (clearTimeout(t), rej(new Error('aborted'))), { once: true });
    });
  }
}
