// rebalance-report (Stage 6, step 9, S6-F9): the measured rebalance. Adds a shard and drains it again under load, on
// the DEV stack, and writes docs/generated/rebalance.json + docs/reports/stage-6-rebalance.md.
//
//   make rebalance-measure [SHORT=1]          (node --env-file=infra/compose/.env tools/rebalance-report/src/cli.ts)
//
//   1. starts admin-api (:8020), ingest-api (:8000, AUTH_SOURCE=postgres) and tenant-migrator (:8100) from their
//      built dist with their .env (the ports must be free: stop your own dev instances first); Prometheus scrapes them
//   2. seeds N tenants through the admin API (placed by the ring over the active shards, an API key each) and gives
//      each Zipf-sized metadata straight on its shard (alerts, alert transitions, actions, endpoints, rules)
//   3. load for the whole run: ingest events and admin config writes, both Zipf over the tenants
//   4. baseline -> add-shard s4 (until DONE) -> steady -> drain-shard s4 with the migrator SIGKILLed when a third
//      of the tenants moved, restarted 3 s later (the plan continues on its own) -> after
//   5. collects per phase (client-side latencies and errors, Prometheus: fenced writes, per-shard routings) and per
//      plan (the directory: moves, rows, freeze, durations), writes the JSON and the report, removes its tenants,
//      puts s4 back to spare
//
// Options: --tenants N, --phase-s S, --ingest-rps R, --admin-rps W, --batch B, --parallel P, --keep (tenants stay),
// SHORT=1 (30 tenants, 20 s phases, smaller tenants). Directory: DIRECTORY_URL or PgBouncer localhost:6432/directory.
// Experiment S9 (defaults = the measured run above):
//   --interrupt kill | pause | abort | none   what happens to the drain at --interrupt-at (default kill):
//       kill   SIGKILL the migrator, restart it --down-s later (the plan continues on its own)
//       pause  pause the plan (no new batch; moving tenants finish), resume it --down-s later
//       abort  abort the plan (moves past their flip are kept, the rest go back), then a second drain plan finishes
//       none   no interruption
//   --interrupt-at F   fraction of the drain's tenants moved before the interruption (default 1/3)
//   --down-s S         seconds the migrator is down / the plan is paused (default 3)
//   --out-json P, --out-md P   where the report goes (default docs/generated/rebalance.json, docs/reports/...)
//   --max-rows R       the biggest tenant's alert transitions (default 20000, SHORT 3000)
// Every run ends with a placement check: each tenant's rows on exactly the shard the directory names.
import { execFileSync, spawn } from 'node:child_process';
import type { ChildProcess } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdirSync, openSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { dirname, resolve } from 'node:path';
import pg from 'pg';
import { ConfigChangedSerde } from '@eventpulse/outbox';
import { RegistryClient } from '@eventpulse/schema';
import { RebalanceStore, ShardRouter, TENANT_TABLES, newMigrationId, openDirectory } from '@eventpulse/shard-router';
import type { DirectoryStore, Migration, RebalancePlan } from '@eventpulse/shard-router';

const ROOT = resolve(import.meta.dirname, '../../..');
const arg = (n: string) => {
  const i = process.argv.indexOf(`--${n}`);
  return i > 0 ? process.argv[i + 1] : undefined;
};
const SHORT = process.env.SHORT === '1' || process.argv.includes('--short');
const N = Number(arg('tenants') ?? (SHORT ? 30 : 120));
const PHASE_S = Number(arg('phase-s') ?? (SHORT ? 20 : 60));
const INGEST_RPS = Number(arg('ingest-rps') ?? (SHORT ? 100 : 300));
const ADMIN_RPS = Number(arg('admin-rps') ?? (SHORT ? 20 : 50));
const BATCH = Number(arg('batch') ?? 5);
const PARALLEL = Number(arg('parallel') ?? 2);
const MAX_ROWS = Number(arg('max-rows') ?? (SHORT ? 3_000 : 20_000)); // the biggest tenant's alert transitions (Zipf s = 1.1 below it)
const INTERRUPT = (arg('interrupt') ?? 'kill') as 'kill' | 'pause' | 'abort' | 'none';
if (!['kill', 'pause', 'abort', 'none'].includes(INTERRUPT)) throw new Error(`--interrupt must be kill, pause, abort or none, got ${INTERRUPT}`);
const INTERRUPT_AT = Number(arg('interrupt-at') ?? 1 / 3);
const DOWN_S = Number(arg('down-s') ?? 3);
const OUT_JSON = arg('out-json');
const OUT_MD = arg('out-md');
const KEEP = process.argv.includes('--keep');
const SPARE = 's4';
const RUN = randomUUID().slice(0, 6);
const PREFIX = `rbm_${RUN}_`;
const PROM = process.env.PROMETHEUS_URL ?? 'http://localhost:9090';
const LOG_DIR = resolve(ROOT, '.run/rebalance-report');
const user = process.env.POSTGRES_USER;
const pass = process.env.POSTGRES_PASSWORD;
if (!user || !pass) throw new Error('POSTGRES_USER / POSTGRES_PASSWORD (infra/compose/.env)');
const cred = `${encodeURIComponent(user)}:${encodeURIComponent(pass)}`;
const CORE = `postgres://${cred}@localhost:6432/eventpulse`;
const DIRECTORY = process.env.DIRECTORY_URL ?? `postgres://${cred}@localhost:6432/directory`;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const log = (s: string) => console.log(`[${new Date().toISOString().slice(11, 19)}] ${s}`);
const q = (xs: number[], p: number) => {
  if (xs.length === 0) return null;
  const s = [...xs].sort((a, b) => a - b);
  return Math.round(s[Math.min(s.length - 1, Math.floor(s.length * p))] * 10) / 10;
};
const zipf = (n: number, s: number) => {
  const w = Array.from({ length: n }, (_, i) => 1 / (i + 1) ** s);
  const sum = w.reduce((a, b) => a + b, 0);
  let acc = 0;
  return w.map((x) => (acc += x / sum));
};
const pick = (cdf: number[]) => {
  const r = Math.random();
  let lo = 0;
  let hi = cdf.length - 1;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (cdf[mid] < r) lo = mid + 1;
    else hi = mid;
  }
  return lo;
};

// ------------------------------------------------------------------------------------------------------ processes
interface Proc {
  name: string;
  port: number;
  env: Record<string, string>;
  child?: ChildProcess;
}
const procs: Proc[] = [];

async function portFree(port: number): Promise<boolean> {
  return new Promise((r) => {
    const s = createServer().once('error', () => r(false)).once('listening', () => s.close(() => r(true)));
    s.listen(port, '0.0.0.0');
  });
}

function startProc(p: Proc): void {
  mkdirSync(LOG_DIR, { recursive: true });
  const out = openSync(resolve(LOG_DIR, `${p.name}.log`), 'a');
  p.child = spawn(process.execPath, ['--env-file-if-exists=.env', 'dist/main.js'], { cwd: resolve(ROOT, 'services', p.name), env: { ...process.env, ...p.env, PORT: String(p.port) }, stdio: ['ignore', out, out] });
}

async function ready(p: Proc, path = '/readyz', timeoutMs = 60_000): Promise<void> {
  const until = Date.now() + timeoutMs;
  for (;;) {
    if (p.child?.exitCode !== null && p.child?.exitCode !== undefined) throw new Error(`${p.name} exited (${p.child.exitCode}): ${LOG_DIR}/${p.name}.log`);
    try {
      if ((await fetch(`http://localhost:${p.port}${path}`)).ok) return;
    } catch {
      /* not yet */
    }
    if (Date.now() > until) throw new Error(`${p.name} not ready on :${p.port} after ${timeoutMs} ms (${LOG_DIR}/${p.name}.log)`);
    await sleep(300);
  }
}

async function stopProc(p: Proc, signal: NodeJS.Signals = 'SIGTERM'): Promise<void> {
  const c = p.child;
  if (!c || c.exitCode !== null || c.signalCode !== null) return;
  const exited = new Promise((r) => c.once('exit', r));
  c.kill(signal);
  await Promise.race([exited, sleep(15_000)]);
}

// ------------------------------------------------------------------------------------------------------ the load
interface Sample {
  t: number;
  ms: number;
  status: number;
}
const samples: { ingest: Sample[]; admin: Sample[] } = { ingest: [], admin: [] };
let loadOn = true;

function loadLoop(rps: number, fire: () => Promise<number>, into: Sample[]): Promise<void> {
  // open loop: one request every 1000 / rps ms whatever the latency (bounded concurrency 200)
  let inflight = 0;
  const tickMs = 50;
  const perTick = rps * (tickMs / 1000);
  let carry = 0;
  return (async () => {
    while (loadOn) {
      carry += perTick;
      for (; carry >= 1; carry--) {
        if (inflight >= 200) {
          into.push({ t: Date.now(), ms: 0, status: -1 }); // shed by the client: counted as an error
          continue;
        }
        inflight++;
        const t0 = performance.now();
        void fire()
          .catch(() => 0)
          .then((status) => into.push({ t: Date.now(), ms: performance.now() - t0, status }))
          .finally(() => inflight--);
      }
      await sleep(tickMs);
    }
  })();
}

// ---------------------------------------------------------------------------------------------------- Prometheus
async function prom(query: string, at?: number): Promise<{ metric: Record<string, string>; value: number }[]> {
  try {
    const u = new URL('/api/v1/query', PROM);
    u.searchParams.set('query', query);
    if (at) u.searchParams.set('time', String(at / 1000));
    const j = (await (await fetch(u)).json()) as { status: string; data?: { result: { metric: Record<string, string>; value: [number, string] }[] } };
    return j.status === 'success' ? j.data!.result.map((r) => ({ metric: r.metric, value: Number(r.value[1]) })) : [];
  } catch {
    return [];
  }
}

// ------------------------------------------------------------------------------------------------------------- run
interface Phase {
  name: string;
  start: number;
  end: number;
}

async function main() {
  const admin: Proc = { name: 'admin-api', port: 8020, env: {} };
  const ingest: Proc = { name: 'ingest-api', port: 8000, env: { AUTH_SOURCE: 'postgres', LOG_ENABLED: 'false' } };
  const migratorEnv: Record<string, string> = { MIGRATOR_CONCURRENCY: String(Math.max(4, PARALLEL * 2)), MIGRATION_SAFETY_PERIOD_MS: '5000', REBALANCE_TICK_MS: '500', HOT_DETECT: 'off', MIGRATION_RETRY_MS: '1000', DATABASE_URL: CORE, LOG_ENABLED: 'true' };
  if (process.env.REBALANCE_GUARDS) migratorEnv.REBALANCE_GUARDS = process.env.REBALANCE_GUARDS;
  const migrator: Proc = { name: 'tenant-migrator', port: 8100, env: migratorEnv };
  procs.push(admin, ingest, migrator);
  for (const p of procs) if (!(await portFree(p.port))) throw new Error(`:${p.port} is in use (${p.name}): stop your own instance first, the run starts its own`);

  const serde = new ConfigChangedSerde(new RegistryClient({ url: process.env.SCHEMA_REGISTRY_URL ?? 'http://localhost:8081', timeoutMs: 3_000 }));
  await serde.init();
  const dir: DirectoryStore = openDirectory({ url: DIRECTORY, name: 'rebalance-report', max: 3, encode: (e) => serde.encode(e) });
  const plans = new RebalanceStore(dir);
  // the shards' pools through the shard router (the registry's DSNs, this tool's credentials)
  const router = new ShardRouter({ directory: dir, service: 'rebalance-report', credentialsFrom: CORE, pollMs: 0, poolMax: 4 });
  await router.start();
  const shardPool = async (id: string): Promise<pg.Pool> => {
    await router.refresh('manual').catch(() => undefined); // a shard registered after the start
    return router.pool(id, 'txn');
  };
  const left = await removeReportTenants(dir, shardPool);
  if (left) log(`removed ${left} tenants left by an interrupted earlier run`);
  // preflight: one plan at a time, the spare really spare
  if ((await plans.list({ states: ['PLANNED', 'RUNNING', 'PAUSED'] })).length) throw new Error('an open rebalance plan exists in the dev directory: finish or abort it (shard-migrator rebalance show)');
  const spare = (await dir.shards()).find((s) => s.shardId === SPARE);
  if (!spare) throw new Error(`no shard ${SPARE} in the directory (make shard-bootstrap)`);
  if (spare.state !== 'spare') {
    const held = (await dir.counts())[SPARE];
    if ((held?.active ?? 0) + (held?.migrating ?? 0) > 0) throw new Error(`${SPARE} is ${spare.state} and holds tenants: drain it first`);
    await dir.updateShard(SPARE, { state: 'spare' }, 'rebalance-report');
  }
  const adminKey = process.env.ADMIN_API_KEY ?? (await import('node:fs')).readFileSync(resolve(ROOT, 'services/admin-api/.env'), 'utf8').match(/^ADMIN_API_KEY=(.+)$/m)?.[1];
  if (!adminKey) throw new Error('ADMIN_API_KEY (services/admin-api/.env)');
  const adminCall = async (method: string, path: string, body?: unknown) => {
    const r = await fetch(`http://localhost:${admin.port}${path}`, { method, headers: { authorization: `Bearer ${adminKey}`, 'content-type': 'application/json' }, body: body === undefined ? undefined : JSON.stringify(body) });
    return r;
  };

  log(`build (pnpm build of admin-api, ingest-api, tenant-migrator)`);
  execFileSync('pnpm', ['--filter', '@eventpulse/admin-api', '--filter', '@eventpulse/ingest-api', '--filter', '@eventpulse/tenant-migrator', 'build'], { cwd: ROOT, stdio: 'ignore' });
  for (const p of procs) startProc(p);
  await Promise.all(procs.map((p) => ready(p)));
  log(`services up (logs in ${LOG_DIR})`);

  // ------------------------------------------------------------------ seed
  const tenants: { id: string; key: string; rows: number }[] = [];
  const sizes = Array.from({ length: N }, (_, i) => Math.max(20, Math.round(MAX_ROWS / (i + 1) ** 1.1)));
  log(`seeding ${N} tenants (${PREFIX}*, metadata ${sizes[0]} .. ${sizes.at(-1)} alert transitions)`);
  for (let i = 0; i < N; i++) {
    const id = `${PREFIX}${String(i).padStart(3, '0')}`;
    const c = await adminCall('POST', '/v1/admin/tenants', { tenant_id: id });
    if (!c.ok) throw new Error(`create ${id}: ${c.status} ${await c.text()}`);
    await adminCall('PUT', `/v1/admin/tenants/${id}/limits`, { rate_per_s: 10_000, burst: 20_000, max_payload_bytes: 4096, max_inflight: 256, action_rate_per_min: 60, action_concurrency: 4, max_rules: 1000 });
    const k = await adminCall('POST', `/v1/admin/tenants/${id}/api-keys`, { label: 'rebalance-report' });
    if (!k.ok) throw new Error(`key ${id}: ${k.status} ${await k.text()}`);
    const key = ((await k.json()) as { api_key: string }).api_key;
    const shard = (await dir.tenant(id)).placement!.shardId;
    await seedRows(await shardPool(shard), id, sizes[i]);
    tenants.push({ id, key, rows: sizes[i] });
  }
  const placementsBefore = await placementOf(dir, tenants.map((t) => t.id));

  // ------------------------------------------------------------------ load
  const ingestCdf = zipf(N, 1.0);
  const adminCdf = zipf(N, 1.0);
  const loops = [
    loadLoop(INGEST_RPS, async () => {
      const t = tenants[pick(ingestCdf)];
      const r = await fetch(`http://localhost:${ingest.port}/v1/events`, { method: 'POST', headers: { authorization: `Bearer ${t.key}`, 'content-type': 'application/json' }, body: JSON.stringify({ event_id: randomUUID(), type: 'rebalance.load', occurred_at: new Date().toISOString(), schema_version: 1, payload: { v: 1 } }) });
      await r.arrayBuffer();
      return r.status;
    }, samples.ingest),
    loadLoop(ADMIN_RPS, async () => {
      const t = tenants[pick(adminCdf)];
      const r = await adminCall('PUT', `/v1/admin/tenants/${t.id}/config`, { config: { retention_days: 1 + Math.floor(Math.random() * 365) } });
      await r.arrayBuffer();
      return r.status;
    }, samples.admin),
  ];
  const phases: Phase[] = [];
  const phase = async (name: string, fn: () => Promise<unknown>) => {
    const p = { name, start: Date.now(), end: 0 };
    log(`phase ${name}`);
    await fn();
    p.end = Date.now();
    phases.push(p);
  };
  const hold = () => sleep(PHASE_S * 1000);

  // ------------------------------------------------------------------ phases
  const results: Record<string, unknown> = {};
  let addPlan: RebalancePlan | undefined;
  let placementsAfterAdd = new Map<string, string>();
  let drainPlan: RebalancePlan | undefined;
  const interruption: Record<string, unknown> = {};
  await sleep(5_000); // load settles (caches warm)
  await phase('baseline', hold);
  await phase('add_shard', async () => {
    addPlan = (await plans.create({ kind: 'add_shard', shardId: SPARE, batchSize: BATCH, maxParallel: PARALLEL, tenantPrefix: PREFIX, createdBy: 'rebalance-report' })).plan;
    log(`add-shard ${SPARE}: plan ${addPlan.planId}, ${addPlan.totals.planned} of ${addPlan.totals.considered} tenants (ring expects ${(addPlan.totals.expected_fraction * 100).toFixed(1)} %)`);
    addPlan = await waitPlan(plans, addPlan.planId);
    placementsAfterAdd = await placementOf(dir, tenants.map((t) => t.id));
  });
  await phase('steady', hold);
  let drainPlan2: RebalancePlan | undefined;
  const movedOf = async (id: string) => (await plans.migrationsOf(id)).filter((m) => m.state === 'CLEANUP' || m.state === 'DONE').length;
  await phase('drain_shard', async () => {
    drainPlan = (await plans.create({ kind: 'drain_shard', shardId: SPARE, batchSize: BATCH, maxParallel: PARALLEL, tenantPrefix: PREFIX, createdBy: 'rebalance-report' })).plan;
    const total = drainPlan.totals.planned as number;
    const at = Math.max(1, Math.ceil(total * INTERRUPT_AT));
    interruption.kind = INTERRUPT;
    log(`drain-shard ${SPARE}: plan ${drainPlan.planId}, ${total} tenants; interruption ${INTERRUPT}${INTERRUPT === 'none' ? '' : ` after ${at} moved`}`);
    if (INTERRUPT === 'none' || total === 0) {
      drainPlan = await waitPlan(plans, drainPlan.planId);
      return;
    }
    while ((await movedOf(drainPlan.planId)) < at) await sleep(200);
    const ms = await plans.migrationsOf(drainPlan.planId);
    interruption.killed_at = new Date().toISOString();
    interruption.at_kill = { moved: ms.filter((m) => ['CLEANUP', 'DONE'].includes(m.state)).length, moving: ms.filter((m) => !m.queued && !['CLEANUP', 'DONE', 'ABORTED'].includes(m.state)).map((m) => `${m.tenantId} ${m.state}`), queued: ms.filter((m) => m.queued).length };
    const movedAtKill = (interruption.at_kill as { moved: number }).moved;
    const killedAt = Date.now();
    if (INTERRUPT === 'abort') {
      const r = await plans.abort(drainPlan.planId, 'rebalance-report', 'S9 abort midway');
      await waitFinal(plans, drainPlan.planId);
      const after = await plans.migrationsOf(drainPlan.planId);
      Object.assign(interruption, { aborted: r.aborted, kept: r.kept, settled_ms: Date.now() - killedAt, moved_after_abort: after.filter((m) => m.state === 'DONE').length, rolled_back: after.filter((m) => m.state === 'ABORTED').length });
      interruption.placement_after_abort = await placementCheck(dir, shardPool, tenants.map((t) => t.id));
      log(`aborted: ${r.aborted} migrations rolled back, ${r.kept} kept; placement check ${JSON.stringify(interruption.placement_after_abort)}`);
      await sleep(DOWN_S * 1000);
      const restartedAt = Date.now();
      drainPlan2 = (await plans.create({ kind: 'drain_shard', shardId: SPARE, batchSize: BATCH, maxParallel: PARALLEL, tenantPrefix: PREFIX, createdBy: 'rebalance-report' })).plan;
      interruption.second_plan_tenants = drainPlan2.totals.planned;
      log(`second drain-shard plan ${drainPlan2.planId}: ${drainPlan2.totals.planned} tenants left on ${SPARE}`);
      drainPlan2 = await waitPlan(plans, drainPlan2.planId);
      interruption.restarted_at = new Date(restartedAt).toISOString();
      interruption.plan_done_after_restart_ms = (drainPlan2.finishedAt?.getTime() ?? Date.now()) - restartedAt;
      interruption.down_ms = restartedAt - killedAt;
      return;
    }
    if (INTERRUPT === 'kill') {
      await stopProc(migrator, 'SIGKILL');
      log('tenant-migrator SIGKILLed');
      await sleep(DOWN_S * 1000);
      startProc(migrator);
      await ready(migrator);
    } else {
      await plans.pause(drainPlan.planId, 'S9 operator pause');
      log('plan paused');
      await sleep(DOWN_S * 1000);
      interruption.moved_while_paused = (await movedOf(drainPlan.planId)) - movedAtKill;
      await plans.resume(drainPlan.planId);
      log('plan resumed');
    }
    const restartedAt = Date.now();
    interruption.restarted_at = new Date(restartedAt).toISOString();
    const movedAtRestart = await movedOf(drainPlan.planId);
    while ((await movedOf(drainPlan.planId)) <= movedAtRestart && movedAtRestart < total) await sleep(200);
    interruption.next_move_after_restart_ms = Date.now() - restartedAt;
    interruption.down_ms = restartedAt - killedAt;
    log(`${INTERRUPT === 'kill' ? 'restarted' : 'resumed'}: the next tenant moved ${interruption.next_move_after_restart_ms} ms later`);
    drainPlan = await waitPlan(plans, drainPlan.planId);
    interruption.plan_done_after_restart_ms = (drainPlan.finishedAt?.getTime() ?? Date.now()) - restartedAt;
  });
  await phase('after', hold);
  loadOn = false;
  await Promise.all(loops);
  await sleep(2_000);

  // the old copies are deleted after the safety period: wait for every migration to be final
  for (const p of [addPlan!, drainPlan!, ...(drainPlan2 ? [drainPlan2] : [])]) await waitFinal(plans, p.planId);

  // ------------------------------------------------------------------ collect
  const placementsAfter = await placementOf(dir, tenants.map((t) => t.id));
  const perPhase = [];
  for (const p of phases) {
    const sec = Math.max(1, Math.round((p.end - p.start) / 1000));
    const fenced = await prom(`sum by (reason) (increase(ep_fenced_writes_total{job="eventpulse-admin-api"}[${sec}s]))`, p.end);
    const routes = await prom(`sum by (shard) (rate(ep_shard_route_total{job="eventpulse-admin-api"}[${sec}s]))`, p.end);
    perPhase.push({
      phase: p.name,
      seconds: sec,
      ingest: stats(samples.ingest, p, (s) => s === 202),
      admin: stats(samples.admin, p, (s) => s === 200),
      fenced_writes: Object.fromEntries(fenced.map((f) => [f.metric.reason ?? 'all', Math.round(f.value)])),
      admin_routings_per_s_by_shard: Object.fromEntries(routes.map((r) => [r.metric.shard, Math.round(r.value * 10) / 10])),
    });
  }
  results.phases = perPhase;
  results.plans = [await planReport(plans, addPlan!, tenants, shardPool), { ...(await planReport(plans, drainPlan!, tenants, shardPool)), interruption }];
  if (drainPlan2) (results.plans as unknown[]).push(await planReport(plans, drainPlan2, tenants, shardPool));
  results.placement_check = await placementCheck(dir, shardPool, tenants.map((t) => t.id));
  results.tenants_by_shard = { before: count(placementsBefore), after_add: count(placementsAfterAdd), after: count(placementsAfter) };

  let commit = 'unknown';
  try {
    commit = execFileSync('git', ['rev-parse', '--short', 'HEAD'], { cwd: ROOT }).toString().trim();
    if (execFileSync('git', ['status', '--porcelain'], { cwd: ROOT }).toString().trim()) commit += '+dirty';
  } catch {
    /* not a checkout */
  }
  const report = {
    caveat: 'Single machine: every Postgres (core + 3 shards + spare + directory), PgBouncer, Kafka and Redis instance and the load generator run on one host (PRD section 2). Numbers show behaviour and relative costs, not production capacity.',
    generated_at: new Date().toISOString(),
    commit,
    short: SHORT,
    setup: { tenants: N, tenant_prefix: PREFIX, interrupt: INTERRUPT, interrupt_at: INTERRUPT_AT, down_s: DOWN_S, metadata: `Zipf s=1.1: ${sizes[0]} .. ${sizes.at(-1)} alert transitions per tenant`, phase_s: PHASE_S, ingest_rps: INGEST_RPS, admin_rps: ADMIN_RPS, load: 'Zipf s=1 over the tenants; ingest POST /v1/events (AUTH_SOURCE=postgres), admin PUT /v1/admin/tenants/:id/config', batch_size: BATCH, max_parallel: PARALLEL, migrator: migratorEnv },
    ...results,
  };
  const json = OUT_JSON ? resolve(OUT_JSON) : resolve(ROOT, 'docs/generated/rebalance.json');
  mkdirSync(dirname(json), { recursive: true });
  writeFileSync(json, `${JSON.stringify(report, null, 2)}\n`);
  const md = OUT_MD ? resolve(OUT_MD) : resolve(ROOT, 'docs/reports/stage-6-rebalance.md');
  mkdirSync(dirname(md), { recursive: true });
  writeFileSync(md, renderReport(report));
  log(`wrote ${json} and ${md}`);

  // ------------------------------------------------------------------ cleanup
  for (const p of procs) await stopProc(p);
  if (!KEEP) log(`removed the ${await removeReportTenants(dir, shardPool)} tenants (--keep to keep them)`);
  if ((await dir.shards()).find((s) => s.shardId === SPARE)?.state !== 'spare') await dir.updateShard(SPARE, { state: 'spare' }, 'rebalance-report');
  await router.stop();
  await dir.o.pool.end();
}

function stats(xs: Sample[], p: Phase, ok: (s: number) => boolean) {
  const inP = xs.filter((s) => s.t >= p.start && s.t < p.end);
  const good = inP.filter((s) => ok(s.status));
  const byStatus: Record<string, number> = {};
  for (const s of inP) byStatus[String(s.status)] = (byStatus[String(s.status)] ?? 0) + 1;
  return { requests: inP.length, p50_ms: q(good.map((s) => s.ms), 0.5), p99_ms: q(good.map((s) => s.ms), 0.99), max_ms: q(good.map((s) => s.ms), 1), error_rate: inP.length ? Math.round(((inP.length - good.length) / inP.length) * 10_000) / 10_000 : 0, by_status: byStatus };
}

async function placementOf(dir: DirectoryStore, ids: string[]): Promise<Map<string, string>> {
  const r = await dir.q<{ tenant_id: string; shard_id: string }>('SELECT tenant_id, shard_id FROM tenant_placement WHERE tenant_id = ANY($1)', [ids]);
  return new Map(r.map((x) => [x.tenant_id, x.shard_id]));
}

function count(m: Map<string, string>): Record<string, number> {
  const out: Record<string, number> = {};
  for (const s of m.values()) out[s] = (out[s] ?? 0) + 1;
  return Object.fromEntries(Object.entries(out).sort());
}

async function waitPlan(plans: RebalanceStore, id: string, timeoutMs = 3_600_000): Promise<RebalancePlan> {
  const until = Date.now() + timeoutMs;
  let last = '';
  for (;;) {
    const p = await plans.get(id);
    if (p.state === 'DONE') return p;
    if (p.state === 'ABORTED') throw new Error(`plan ${id} ABORTED: ${p.pausedReason}`);
    if (p.state === 'PAUSED') throw new Error(`plan ${id} PAUSED (${p.pausedReason}): a guard rail tripped; see GET :8100/rebalancer. Resume with shard-migrator rebalance resume --plan ${id}, or relax REBALANCE_GUARDS`);
    const s = `${p.totals.batch ?? 0}/${p.totals.batches ?? '?'}`;
    if (s !== last) log(`  ${id}: batch ${s}`);
    last = s;
    if (Date.now() > until) throw new Error(`plan ${id} not DONE after ${timeoutMs} ms`);
    await sleep(500);
  }
}

async function waitFinal(plans: RebalanceStore, id: string): Promise<void> {
  const until = Date.now() + 180_000;
  while ((await plans.migrationsOf(id)).some((m) => m.state !== 'DONE' && m.state !== 'ABORTED')) {
    if (Date.now() > until) throw new Error(`plan ${id}: migrations not final after 3 minutes`);
    await sleep(500);
  }
}

async function planReport(plans: RebalanceStore, plan: RebalancePlan, tenants: { id: string; rows: number }[], shardPool: (id: string) => Promise<pg.Pool>) {
  const p = await plans.get(plan.planId);
  const ms: Migration[] = await plans.migrationsOf(plan.planId);
  const moved = ms.filter((m) => m.state === 'DONE' || m.state === 'CLEANUP');
  const ms2 = (m: Migration, a: string, b: string) => {
    const x = Date.parse(m.progress[a] ?? '');
    const y = Date.parse(m.progress[b] ?? '');
    return Number.isFinite(x) && Number.isFinite(y) ? y - x : null;
  };
  const durations = moved.map((m) => ms2(m, 'released_at', 'flipped_at')).filter((x): x is number => x !== null);
  const freezes = moved.map((m) => Number(m.progress.freeze_ms)).filter((x) => Number.isFinite(x));
  // logical size of the moved tenants' rows, measured where they live now
  let bytes = 0;
  const now = await plans.dir.q<{ tenant_id: string; shard_id: string }>('SELECT tenant_id, shard_id FROM tenant_placement WHERE tenant_id = ANY($1)', [moved.map((m) => m.tenantId)]);
  for (const r of now) {
    const pool = await shardPool(r.shard_id);
    for (const t of TENANT_TABLES) bytes += Number((await pool.query(`SELECT coalesce(sum(pg_column_size(x.*)), 0) AS b FROM ${t.table} x WHERE tenant_id = $1`, [r.tenant_id])).rows[0].b);
  }
  const transitions = await Promise.all(moved.map((m) => plans.migrations.transitions(m.migrationId)));
  const verifyBacks = transitions.flat().filter((t) => t.fromState === 'VERIFYING' && t.toState === 'DUAL_WRITE').length;
  const freezeBacks = transitions.flat().filter((t) => t.fromState === 'CUTOVER' && t.toState === 'DUAL_WRITE').length;
  const considered = Number(p.totals.considered ?? tenants.length);
  return {
    plan_id: p.planId,
    kind: p.kind,
    shard: p.shardId,
    state: p.state,
    batch_size: p.batchSize,
    max_parallel: p.maxParallel,
    tenants_considered: considered,
    tenants_planned: Number(p.totals.planned ?? ms.length),
    tenants_moved: moved.length,
    tenants_aborted: ms.filter((m) => m.state === 'ABORTED').length,
    fraction_moved: Math.round((moved.length / Math.max(1, considered)) * 1000) / 1000,
    ring_expected_fraction: p.totals.expected_fraction ?? null,
    rows_moved: moved.reduce((a, m) => a + Number(m.progress.rows_copied ?? 0) + Number(m.progress.applied ?? 0), 0),
    rows_copied: moved.reduce((a, m) => a + Number(m.progress.rows_copied ?? 0), 0),
    changelog_applied: moved.reduce((a, m) => a + Number(m.progress.applied ?? 0), 0),
    bytes_moved_logical: bytes,
    duration_s: p.startedAt && p.finishedAt ? Math.round((p.finishedAt.getTime() - p.startedAt.getTime()) / 100) / 10 : null,
    per_tenant_ms: { p50: q(durations, 0.5), p99: q(durations, 0.99), max: q(durations, 1) },
    freeze_ms: { p50: q(freezes, 0.5), p99: q(freezes, 0.99), max: q(freezes, 1) },
    verify_retries: verifyBacks,
    cutover_backoffs: freezeBacks,
    errors: ms.filter((m) => m.error).map((m) => ({ tenant: m.tenantId, error: m.error!.slice(0, 200) })),
    totals: p.totals,
  };
}

/**
 * S9: where each tenant's rows are. Every shard is scanned for the tenants' `tenants` row; a tenant is placed right when
 * it is on exactly the shard the directory names (a moved tenant's old copy is gone after its CLEANUP).
 */
async function placementCheck(dir: DirectoryStore, shardPool: (id: string) => Promise<pg.Pool>, ids: string[]) {
  const placed = await placementOf(dir, ids);
  const holders = new Map<string, string[]>();
  for (const s of await dir.shards()) {
    const rows = (await (await shardPool(s.shardId)).query<{ tenant_id: string }>('SELECT tenant_id FROM tenants WHERE tenant_id = ANY($1)', [ids])).rows;
    for (const r of rows) holders.set(r.tenant_id, [...(holders.get(r.tenant_id) ?? []), s.shardId]);
  }
  let right = 0;
  let wrong = 0;
  let multiple = 0;
  let none = 0;
  for (const id of ids) {
    const h = holders.get(id) ?? [];
    if (h.length === 0) none++;
    else if (h.length > 1) multiple++;
    else if (h[0] === placed.get(id)) right++;
    else wrong++;
  }
  return { tenants: ids.length, right, wrong_shard: wrong, on_several_shards: multiple, on_no_shard: none };
}

/** Pre-seeded metadata on the tenant's shard, sized like Zipf: alert transitions dominate, plus a few of the rest. */
async function seedRows(p: pg.Pool, t: string, transitions: number): Promise<void> {
  const ulid = () => newMigrationId().slice(2); // the shard tables check ids as prefix + ULID
  const ep = `e_${ulid()}`;
  const rule = `r_${ulid()}`;
  await p.query("INSERT INTO webhook_endpoints (endpoint_id, tenant_id, url, secret_enc) VALUES ($1, $2, 'https://hooks.example.com/x', '\\x00ff10deadbeef'::bytea)", [ep, t]);
  await p.query(`INSERT INTO rules (rule_id, tenant_id, endpoint_id, definition) VALUES ($1, $2, $3, '{"name": "r", "window": "1m"}')`, [rule, t, ep]);
  await p.query("INSERT INTO alerts (rule_id, tenant_id, state, alert_id, rule_version, last_window_start) VALUES ($1, $2, 'FIRING', 'a1', 1, now())", [rule, t]);
  await p.query(
    `INSERT INTO alert_transitions (rule_id, alert_id, seq, transition, tenant_id, window_start, window_end, value, threshold, reason)
     SELECT $1, 'a1', g, 'PENDING', $2, now() - interval '1 day' + g * interval '1 second', now() - interval '1 day' + (g + 60) * interval '1 second', g * 1.5, 100, 'rebalance-report seed'
       FROM generate_series(1, $3::int) g`,
    [rule, t, transitions],
  );
  const actions = Array.from({ length: Math.max(1, Math.floor(transitions / 50)) }, () => `a_${ulid()}`);
  await p.query(
    `INSERT INTO actions (action_id, idempotency_key, tenant_id, rule_id, alert_id, transition, endpoint_id, payload)
     SELECT a, 'k_' || a, $2, $3, 'a1', 'FIRING', $4, '{"x": [1, 2, 3]}' FROM unnest($1::text[]) a`,
    [actions, t, rule, ep],
  );
}

/** Every tenant this tool ever seeded (rbm_*): rows on every shard, API key index, placements. */
async function removeReportTenants(dir: DirectoryStore, shardPool: (id: string) => Promise<pg.Pool>): Promise<number> {
  const ids = (await dir.q<{ tenant_id: string }>("SELECT tenant_id FROM tenant_placement WHERE tenant_id LIKE 'rbm\\_%'")).map((r) => r.tenant_id);
  if (ids.length === 0) return 0;
  for (const s of await dir.shards()) {
    const p = await shardPool(s.shardId);
    for (const t of [...TENANT_TABLES].reverse()) await p.query(`DELETE FROM ${t.table} WHERE tenant_id = ANY($1)`, [ids]).catch(() => undefined);
    for (const t of ['migration_capture', 'migration_changelog', 'tenant_fence']) await p.query(`DELETE FROM ${t} WHERE tenant_id = ANY($1)`, [ids]).catch(() => undefined);
  }
  await dir.q('DELETE FROM api_key_index WHERE tenant_id = ANY($1)', [ids]).catch(() => undefined);
  await dir.change('rebalance-report', 'remove_report_tenants', { tenants: ids.length }, (tx) => tx.query('DELETE FROM tenant_placement WHERE tenant_id = ANY($1)', [ids]));
  return ids.length;
}

function renderReport(r: any): string {
  const fmt = (x: unknown) => (x === null || x === undefined ? '-' : String(x));
  const phaseRows = r.phases.map((p: any) => `| ${p.phase} | ${p.seconds} | ${fmt(p.ingest.p99_ms)} | ${fmt(p.ingest.error_rate)} | ${fmt(p.admin.p50_ms)} | ${fmt(p.admin.p99_ms)} | ${fmt(p.admin.max_ms)} | ${fmt(p.admin.error_rate)} | ${Object.entries(p.fenced_writes).map(([k, v]) => `${k} ${v}`).join(', ') || '0'} |`).join('\n');
  const planRows = r.plans.map((p: any) => `| ${p.kind} ${p.shard} | ${p.tenants_planned} / ${p.tenants_considered} | ${p.fraction_moved} (ring ${fmt(p.ring_expected_fraction === null ? null : Math.round(p.ring_expected_fraction * 1000) / 1000)}) | ${p.tenants_moved} | ${p.tenants_aborted} | ${p.rows_moved} | ${(p.bytes_moved_logical / 1024 / 1024).toFixed(2)} MiB | ${fmt(p.duration_s)} | ${fmt(p.per_tenant_ms.p50)} / ${fmt(p.per_tenant_ms.p99)} | ${fmt(p.freeze_ms.p50)} / ${fmt(p.freeze_ms.p99)} / ${fmt(p.freeze_ms.max)} |`).join('\n');
  const intr = r.plans[1].interruption ?? {};
  const shardRows = r.phases.map((p: any) => `| ${p.phase} | ${Object.entries(p.admin_routings_per_s_by_shard).map(([k, v]) => `${k} ${v}`).join(', ')} |`).join('\n');
  return `# Stage 6: the measured rebalance (S6-F9)

*Generated by \`make rebalance-measure${r.short ? ' SHORT=1' : ''}\` (tools/rebalance-report) on ${r.generated_at.slice(0, 10)}, commit ${r.commit}. Numbers: [docs/generated/rebalance.json](../generated/rebalance.json). Re-run to refresh; the interpretation section is written by hand.*

> ${r.caveat}

## Setup

${r.setup.tenants} tenants (\`${r.setup.tenant_prefix}*\`), created through the admin API (placed by the ring over the active shards), metadata ${r.setup.metadata}. Load for the whole run: ${r.setup.ingest_rps} ingest events/s and ${r.setup.admin_rps} admin config writes/s, ${r.setup.load}. Plans: batches of ${r.setup.batch_size}, ${r.setup.max_parallel} tenants moving at once, guard rails checked before each batch (tenant-migrator defaults). Phases of ${r.setup.phase_s} s: baseline, add-shard s4 (until DONE), steady, drain-shard s4 (the migrator SIGKILLed after a third of the moves and restarted 3 s later), after.

## Plans

| Plan | planned / considered | fraction moved | moved | aborted | rows moved | logical bytes | duration (s) | per tenant p50 / p99 (ms) | freeze p50 / p99 / max (ms) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
${planRows}

Per tenant = released by the rebalancer -> directory flip (copy, catch-up, verification, cutover). Freeze = a cutover's write freeze (fence -> flip): the tenant's writes wait (EP002 retries) for that long.

**Interruption** (drain): killed with ${fmt(intr.at_kill?.moved)} moved, ${fmt(intr.at_kill?.moving?.length)} moving, ${fmt(intr.at_kill?.queued)} queued; down ${fmt(intr.down_ms)} ms; after the restart the next tenant was moved in ${fmt(intr.next_move_after_restart_ms)} ms and the plan was DONE ${fmt(intr.plan_done_after_restart_ms)} ms later. No resume command: the plan stayed RUNNING in the directory and the restarted migrator's rebalancer continued it; the migrations the killed process held were claimed again when their leases expired.

## Load per phase

| Phase | s | ingest p99 (ms) | ingest errors | admin p50 (ms) | admin p99 (ms) | admin max (ms) | admin errors | fenced admin writes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
${phaseRows}

Tenants per shard: before ${JSON.stringify(r.tenants_by_shard.before)}, after the add ${JSON.stringify(r.tenants_by_shard.after_add)}, at the end ${JSON.stringify(r.tenants_by_shard.after)}.

Admin routings per shard (per s, from ep_shard_route_total):

| Phase | by shard |
| --- | --- |
${shardRows}

## Interpretation

*(author: what the numbers say about the cost of a move, where the time goes, what the freeze costs the writers, and what to change: batch size, parallelism, guard rails.)*
`;
}

main().catch(async (e) => {
  console.error((e as Error).stack ?? e);
  loadOn = false;
  for (const p of procs) await stopProc(p).catch(() => undefined);
  process.exit(1);
});
