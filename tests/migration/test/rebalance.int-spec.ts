// Stage 6 (step 9, S6-F9): rebalance plans executed by a real tenant-migrator (its rebalancer and workers) on the test
// shards and directory_test, with writers running.
//
//   add-shard s4      exactly the tenants the candidate ring gives to s4 move (about 1/4), nobody else; s4 active
//   drain-shard s4    the migrator is SIGKILLed midway; restarted, it finishes the plan (nothing done by hand); s4
//                     is empty and retired
//   guard rail        a slow writer (pg_sleep in its transactions) makes ep_shard_tx_duration_seconds p99 cross the
//                     guard: the plan is PAUSED before its first batch; latency gone and resumed, it releases
//   abort             midway: every tenant ends on exactly one shard, the one the directory names (all 4 shards
//                     scanned); the moved ones are kept
//
// Every plan is scoped to this run's tenants (tenant_prefix): directory_test holds other suites' tenants.
import { randomUUID } from 'node:crypto';
import { createServer } from 'node:http';
import type { Server } from 'node:http';
import { Registry } from '@prometheus-io/client';
import { ConfigChangedSerde } from '@eventpulse/outbox';
import { RegistryClient } from '@eventpulse/schema';
import { RebalanceStore, ShardRouter, openDirectory, ringOf } from '@eventpulse/shard-router';
import type { DirectoryStore, RebalancePlan } from '@eventpulse/shard-router';
import { MigrationLab, coreUrl, directoryUrl, sleep } from '../src/harness.js';
import type { NodeProcess } from '../../correctness/src/outbox.js';

const N = 24;
const PREFIX = `rb${randomUUID().slice(0, 6)}_`;
const SHARDS = ['s1', 's2', 's3', 's4'];
const TEST_METRICS_PORT = 18691; // Prometheus job eventpulse-test (env="test")
const PROM = process.env.PROMETHEUS_URL ?? 'http://localhost:9090';

let lab: MigrationLab;
let plans: RebalanceStore;
/** directory changes (shard state) need the config.changed writer schema: a store of its own */
let changes: DirectoryStore;
let migrator: NodeProcess | undefined;
const tenants: string[] = [];
const writers: { stop: () => Promise<void> }[] = [];

const BASE_ENV = {
  MIGRATOR_CONCURRENCY: '4',
  REBALANCE_TICK_MS: '200',
  REBALANCE_LEASE_MS: '2000',
  REBALANCE_GUARDS: 'off',
  HOT_DETECT: 'off',
};

async function startMigrator(env: Record<string, string> = {}): Promise<NodeProcess> {
  migrator = await lab.ready(lab.migrator([], { ...BASE_ENV, ...env }));
  return migrator;
}

async function stopMigrator(): Promise<void> {
  await migrator?.stop();
  migrator = undefined;
}

async function shardState(id: string): Promise<string> {
  return (await lab.dir.shards()).find((s) => s.shardId === id)!.state;
}

async function setShard(id: string, state: 'spare' | 'active'): Promise<void> {
  if ((await shardState(id)) !== state) await changes.updateShard(id, { state }, 'it-rebalance');
}

async function waitPlan(id: string, pred: (p: RebalancePlan) => boolean, timeoutMs = 180_000, what = 'condition'): Promise<RebalancePlan> {
  const until = Date.now() + timeoutMs;
  for (;;) {
    const p = await plans.get(id);
    if (pred(p)) return p;
    if (Date.now() > until) throw new Error(`plan ${id}: ${what} not reached (${p.state}, ${JSON.stringify(p.totals)})\n${migrator?.log.join('').slice(-3000)}`);
    await sleep(200);
  }
}

/** Until every migration of the plan is DONE or ABORTED (the cleanups after the safety period included). */
async function waitMigrationsFinal(id: string, timeoutMs = 120_000): Promise<void> {
  const until = Date.now() + timeoutMs;
  while ((await plans.migrationsOf(id)).some((m) => m.state !== 'DONE' && m.state !== 'ABORTED')) {
    if (Date.now() > until) throw new Error(`plan ${id}: migrations not final\n${migrator?.log.join('').slice(-3000)}`);
    await sleep(250);
  }
}

/** Shards holding rows of the tenant (its tenants row: one per tenant). */
async function shardsWithRows(t: string): Promise<string[]> {
  const out: string[] = [];
  for (const s of SHARDS) if (((await lab.pool(s).query('SELECT 1 FROM tenants WHERE tenant_id = $1', [t])).rowCount ?? 0) > 0) out.push(s);
  return out;
}

/** Every tenant of this run: rows on exactly one shard, the one its placement names. */
async function authoritative(): Promise<{ tenant: string; placement: string | null; rows: string[] }[]> {
  const bad = [];
  for (const t of tenants) {
    const placement = await lab.placement(t);
    const rows = await shardsWithRows(t);
    if (rows.length !== 1 || rows[0] !== placement) bad.push({ tenant: t, placement, rows });
  }
  return bad;
}

beforeAll(async () => {
  lab = await MigrationLab.create();
  plans = new RebalanceStore(lab.dir);
  const serde = new ConfigChangedSerde(new RegistryClient({ url: process.env.SCHEMA_REGISTRY_URL ?? 'http://localhost:8081', timeoutMs: 3_000 }));
  await serde.init();
  changes = openDirectory({ url: directoryUrl(), name: 'it-rebalance-changes', max: 2, encode: (e) => serde.encode(e) });
  // an interrupted earlier run may have left an open plan or s4 in another state
  for (const p of await plans.list({ states: ['PLANNED', 'RUNNING', 'PAUSED'] })) await plans.abort(p.planId, 'it-rebalance', 'left over by an earlier run');
  await setShard('s4', 'spare');
  const ring = ringOf((await lab.dir.shards()).filter((s) => s.state === 'active'))!;
  for (let i = 0; i < N; i++) {
    // seeded where the ring wants it (what a rebalance assumes), with rows in every tenant table
    const id = `${PREFIX}${String(i).padStart(2, '0')}`;
    tenants.push(await lab.seedTenant(ring.lookup(id), 50, '', id));
  }
  await lab.router.refresh('manual');
  // writers on a few tenants through the router for the whole suite: the moves happen under writes
  for (const t of tenants.slice(0, 4)) writers.push(lab.writer(t, { pauseMs: 20 }));
}, 180_000);

afterAll(async () => {
  for (const w of writers) await w.stop();
  await stopMigrator();
  for (const p of await plans.list({ states: ['PLANNED', 'RUNNING', 'PAUSED'] })) await plans.abort(p.planId, 'it-rebalance', 'suite cleanup').catch(() => undefined);
  await lab.dir.q('UPDATE tenant_migrations SET queued = false, state = $2 WHERE tenant_id LIKE $1 || \'%\' AND state NOT IN (\'DONE\', \'ABORTED\')', [PREFIX, 'ABORTED']).catch(() => undefined);
  await setShard('s4', 'spare').catch(() => undefined);
  await lab?.cleanup();
  await changes?.o.pool.end().catch(() => undefined);
}, 120_000);

describe('rebalance plans', () => {
  it('[G33.add-shard] add-shard s4: exactly the tenants the candidate ring gives to s4 move (~1/4), nobody else; s4 becomes active', async () => {
    await startMigrator();
    const shards = await lab.dir.shards();
    const candidate = ringOf([...shards.filter((s) => s.state === 'active'), shards.find((s) => s.shardId === 's4')!])!;
    const expected = tenants.filter((t) => candidate.lookup(t) === 's4').sort();
    const before = new Map(await Promise.all(tenants.map(async (t) => [t, await lab.placement(t)] as const)));

    const { plan, outcome } = await plans.create({ kind: 'add_shard', shardId: 's4', batchSize: 3, maxParallel: 2, tenantPrefix: PREFIX, createdBy: 'it-rebalance' });
    expect(outcome.moves.map((m) => m.tenantId).sort()).toEqual(expected);
    expect(outcome.expectedFraction).toBeCloseTo(0.25, 9);
    expect(expected.length / N).toBeGreaterThan(0.08);
    expect(expected.length / N).toBeLessThan(0.5);

    const done = await waitPlan(plan.planId, (p) => p.state === 'DONE', 240_000, 'DONE');
    expect(done.totals).toMatchObject({ moved: expected.length, aborted: 0, shard_state: 'active' });
    expect(await shardState('s4')).toBe('active');
    for (const t of tenants) expect(await lab.placement(t)).toBe(expected.includes(t) ? 's4' : before.get(t));
    await waitMigrationsFinal(plan.planId);
    expect(await authoritative()).toEqual([]);
  }, 300_000);

  it('[G33.interruption] drain-shard s4 survives a SIGKILL of the migrator midway: restarted, it finishes; s4 empty and retired', async () => {
    const onS4 = (await Promise.all(tenants.map(async (t) => ((await lab.placement(t)) === 's4' ? t : null)))).filter((t): t is string => t !== null);
    expect(onS4.length).toBeGreaterThan(1);
    const { plan, outcome } = await plans.create({ kind: 'drain_shard', shardId: 's4', batchSize: 1, maxParallel: 1, tenantPrefix: PREFIX, createdBy: 'it-rebalance' });
    expect(outcome.moves.map((m) => m.tenantId).sort()).toEqual([...onS4].sort());

    // the first tenant moved, the rest not yet: kill
    for (const until = Date.now() + 120_000; ; await sleep(100)) {
      const ms = await plans.migrationsOf(plan.planId);
      if (ms.some((m) => m.state === 'CLEANUP' || m.state === 'DONE')) break;
      if (Date.now() > until) throw new Error(`no tenant moved\n${migrator?.log.join('').slice(-3000)}`);
    }
    await migrator!.kill();
    const killedAt = Date.now();
    expect((await plans.get(plan.planId)).state).toBe('RUNNING');
    expect((await plans.migrationsOf(plan.planId)).some((m) => m.queued)).toBe(true);

    await startMigrator();
    const done = await waitPlan(plan.planId, (p) => p.state === 'DONE', 240_000, 'DONE after restart');
    expect(done.totals).toMatchObject({ moved: onS4.length, aborted: 0, retired: true, shard_state: 'retired' });
    expect(await shardState('s4')).toBe('retired');
    for (const t of onS4) expect(await lab.placement(t)).not.toBe('s4');
    await waitMigrationsFinal(plan.planId);
    expect(await authoritative()).toEqual([]);
    console.log(`[rebalance] drain finished ${Date.now() - killedAt} ms after the kill`);
    await setShard('s4', 'spare');
  }, 360_000);

  describe('guard rail and abort', () => {
    const registry = new Registry();
    let server: Server;
    let slowRouter: ShardRouter;
    let slow = true;
    let slowLoop: Promise<void>;

    beforeAll(async () => {
      // a writer whose transactions take 300 ms, measured by its router (ep_shard_tx_duration_seconds), scraped
      slowRouter = new ShardRouter({ directory: lab.dir, service: 'it-rb-slow', credentialsFrom: coreUrl(), pollMs: 0, registry, poolMax: 2 });
      await slowRouter.start();
      server = createServer(async (_q, res) => {
        res.setHeader('content-type', registry.contentType); // Prometheus 3 refuses a scrape without one
        res.end(await registry.metrics());
      });
      await new Promise<void>((r) => server.listen(TEST_METRICS_PORT, r));
      slowLoop = (async () => {
        while (slow) await slowRouter.withTenantTx(tenants[5], (c) => c.query('SELECT pg_sleep(0.3)')).catch(() => sleep(100));
      })();
    });

    afterAll(async () => {
      slow = false;
      await slowLoop;
      await slowRouter.stop();
      await new Promise((r) => server.close(r));
    });

    const GUARD = 'histogram_quantile(0.99, sum by (le) (rate(ep_shard_tx_duration_seconds_bucket{env="test"}[10s])))';
    const promValue = async (q: string) => {
      const j = (await (await fetch(`${PROM}/api/v1/query?query=${encodeURIComponent(q)}`)).json()) as { data: { result: { value: [number, string] }[] } };
      return j.data.result.length ? Number(j.data.result[0].value[1]) : null;
    };

    it('[G33.guard-rail] a guard over its bound pauses the plan before its first batch; latency gone and resumed, it releases; aborted, nothing moved', async () => {
      await stopMigrator();
      await startMigrator({ REBALANCE_GUARDS: JSON.stringify([{ name: 'test_tx_p99_s', query: GUARD, max: 0.2 }]) });
      for (const until = Date.now() + 30_000; ((await promValue(GUARD)) ?? 0) <= 0.2; await sleep(500)) {
        if (Date.now() > until) throw new Error('the slow writer never showed in Prometheus (eventpulse-test job on :18691 scraped?)');
      }
      const { plan } = await plans.create({ kind: 'add_shard', shardId: 's4', batchSize: 2, maxParallel: 1, tenantPrefix: PREFIX, createdBy: 'it-rebalance' });
      const paused = await waitPlan(plan.planId, (p) => p.state === 'PAUSED', 20_000, 'PAUSED');
      expect(paused.pausedReason).toBe('guard:test_tx_p99_s');
      expect(paused.totals.last_pause.value).toBeGreaterThan(0.2);
      expect((await plans.migrationsOf(plan.planId)).every((m) => m.queued)).toBe(true);

      slow = false;
      await slowLoop;
      for (const until = Date.now() + 40_000; ((await promValue(GUARD)) ?? 0) > 0.2; await sleep(500)) {
        if (Date.now() > until) throw new Error('latency did not go down');
      }
      await plans.resume(plan.planId);
      for (const until = Date.now() + 20_000; (await plans.migrationsOf(plan.planId)).every((m) => m.queued); await sleep(200)) {
        if (Date.now() > until) throw new Error('nothing released after resume');
      }
      const r = await plans.abort(plan.planId, 'it-rebalance', 'test');
      expect(r.plan.state).toBe('ABORTED');
      await waitMigrationsFinal(plan.planId);
      expect(await authoritative()).toEqual([]);
      await stopMigrator();
    }, 180_000);

    it('[G33.abort] abort midway: every tenant on exactly one authoritative shard (directory and all shards agree); moved ones kept', async () => {
      await startMigrator();
      await setShard('s4', 'spare');
      const { plan, outcome } = await plans.create({ kind: 'add_shard', shardId: 's4', batchSize: 1, maxParallel: 1, tenantPrefix: PREFIX, createdBy: 'it-rebalance' });
      expect(outcome.moves.length).toBeGreaterThan(1);
      for (const until = Date.now() + 120_000; ; await sleep(100)) {
        const ms = await plans.migrationsOf(plan.planId);
        if (ms.some((m) => m.state === 'CLEANUP' || m.state === 'DONE') && ms.some((m) => !m.queued && !['CLEANUP', 'DONE'].includes(m.state))) break;
        if (Date.now() > until) throw new Error(`never one moved and one moving\n${migrator?.log.join('').slice(-3000)}`);
      }
      const r = await plans.abort(plan.planId, 'it-rebalance', 'test abort');
      expect(r.kept).toBeGreaterThanOrEqual(1);
      expect(r.aborted).toBeGreaterThanOrEqual(1);
      await waitMigrationsFinal(plan.planId);
      expect(await authoritative()).toEqual([]);
      expect(await shardState('s4')).toBe('spare'); // an aborted add_shard does not activate it
      const kept = (await plans.migrationsOf(plan.planId)).filter((m) => m.state === 'DONE').map((m) => m.tenantId);
      for (const t of kept) expect(await lab.placement(t)).toBe('s4');

      // the kept tenants go back: draining the spare s4 empties it
      const back = await plans.create({ kind: 'drain_shard', shardId: 's4', batchSize: 5, maxParallel: 3, tenantPrefix: PREFIX, createdBy: 'it-rebalance' });
      expect(back.outcome.moves.map((m) => m.tenantId).sort()).toEqual(kept.sort());
      await waitPlan(back.plan.planId, (p) => p.state === 'DONE', 180_000, 'DONE');
      await waitMigrationsFinal(back.plan.planId);
      expect(await authoritative()).toEqual([]);
    }, 360_000);
  });
});
