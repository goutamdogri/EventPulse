// services/tenant-migrator (Stage 6, step 6a, S6-F6): moves tenants between shards online. Plain node:http.
//
//   GET  /healthz /readyz (directory answers: background epoch read every 2 s) /metrics; /healthz is alive, no check
//                                     (packages/lifecycle); /readyz is 503 as soon as shutdown begins.
//   Shutdown: readiness false -> stop_workers (finish the current batch, release the leases) -> close_clients ->
//   drain_http, time-boxed.
//   GET  /debug/stats                 slots, the migrations being worked on, config
//   GET|POST|DELETE /debug/faults     crash points migrator:* (DEBUG_FAULTS=true)
//   POST /migrations                  { tenant_id, target_shard }: a PLANNED migration (201)
//   GET  /migrations[?state=&tenant=] | /migrations/:id (with its transitions)
//   POST /migrations/:id/abort        { reason }   (ABORTING: a worker cleans the target)
//   POST /migrations/:id/resume       clears the error, frees the lease
//   GET  /hot-detector                step 7a: leader?, threshold, streaks, last run, recent decisions
//   step 9 (S6-F9), rebalance plans (src/rebalancer.ts runs them on the leader):
//   POST /rebalance/plans             { kind: add_shard | drain_shard | rebalance, shard_id?, batch_size?, max_parallel?,
//                                       tenant_prefix?, start? (default true) }: the plan and its moves (201)
//   GET  /rebalance/plans[?open=1]    | /rebalance/plans/:id (with its migrations and progress)
//   POST /rebalance/plans/:id/(start|pause|resume|abort)   { reason? }
//   GET  /rebalancer                  leader?, last tick, guard rails and their last values
// POST needs Authorization: Bearer <MIGRATOR_ADMIN_KEY> when that is set.
import { debugLog, logger, pinoLogger } from './log.js';
import { createServer } from 'node:http';
import { Lifecycle, drainHttpServer, hardenHttpServer, loadConfigOrExit, logHeap } from '@eventpulse/lifecycle';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { timingSafeEqual } from 'node:crypto';
import { FaultConfigError, FaultInjector } from '@eventpulse/fault-injector';
import { DirectoryConflictError, IllegalTransitionError, MIGRATION_STATES, MigrationStore, NotPlacedError, OPEN_PLAN_STATES, PLAN_KINDS, RebalanceStore, ShardRouter, UnknownMigrationError, UnknownPlanError, UnknownShardError, openDirectory, planProgress } from '@eventpulse/shard-router';
import type { MigrationState, PlanKind } from '@eventpulse/shard-router';
import { ConfigChangedSerde, TOPIC_CONFIG_CHANGED } from '@eventpulse/outbox';
import { RegistryClient } from '@eventpulse/schema';
import { loadConfig } from './config.js';
import { MigratorMetrics } from './metrics.js';
import { Worker } from './worker.js';
import { Rebalancer } from './rebalancer.js';
import { HotDetectMetrics, HotDetector, PrometheusRateSource, RedisUsageRateSource } from './hot-detector.js';
import type { RateSource } from './hot-detector.js';
import { createRedis, redisConfigFromEnv } from '@eventpulse/redis';
import { routeMatcher, standardMetrics } from '@eventpulse/metrics';
import { slowRequests } from '@eventpulse/logger';

const cfg = loadConfigOrExit('tenant-migrator', loadConfig);
logHeap('tenant-migrator');
const log = debugLog;
const faults = new FaultInjector(cfg.faults);
const metrics = new MigratorMetrics();
const life = new Lifecycle({ service: 'tenant-migrator', registry: metrics.registry });
// Stage 7 step 2a: ep_build_info, HTTP RED by route template, and (every Kafka client created from here on) the
// standard consumer / producer metrics (packages/metrics, packages/kafka-config instrumentKafkaClients)
const std = standardMetrics(metrics.registry, 'tenant-migrator');
const routeOf = routeMatcher(["/migrations", "/migrations/:id", "/migrations/:id/abort", "/migrations/:id/resume", "/rebalance/plans", "/rebalance/plans/:id", "/rebalance/plans/:id/start", "/rebalance/plans/:id/pause", "/rebalance/plans/:id/resume", "/rebalance/plans/:id/abort", "/rebalancer", "/hot-detector", "/debug/stats", "/debug/faults"]);
// step 6b: the cutover's directory flip announces config.changed kind=shard_map (the writer schema id is needed:
// fetched in the background; a flip before it is known fails and is retried)
const serde = new ConfigChangedSerde(new RegistryClient({ url: cfg.schemaRegistryUrl, timeoutMs: 3_000 }));
const directory = openDirectory({ url: cfg.directoryUrl, name: 'tenant-migrator', max: 4, queryTimeoutMs: 10_000, topic: TOPIC_CONFIG_CHANGED, encode: (e) => serde.encode(e) });
void (async () => {
  for (;;) {
    try {
      await serde.init();
      return;
    } catch (e) {
      log(`[migrator] schema registry: ${(e as Error).message}; retrying (cutovers wait for it)`);
      await new Promise((r) => setTimeout(r, 2_000));
    }
  }
})();
const store = new MigrationStore(directory);
const router = new ShardRouter({ directory, service: 'tenant-migrator', credentialsFrom: cfg.databaseUrl, pollMs: 5_000, registry: metrics.registry, poolMax: 2 * cfg.concurrency + 2, log });
const worker = new Worker(cfg, store, router, faults, metrics, log);
// step 7a (S6-F7): hot-tenant detection, one leader (directory lease 'hot-detector')
let usageRedis: ReturnType<typeof createRedis> | undefined;
let rateSource: RateSource;
if (cfg.hot.rateSource === 'redis') {
  usageRedis = createRedis(redisConfigFromEnv(process.env), { profile: 'background', name: 'hot-detector' });
  usageRedis.on('error', () => undefined);
  rateSource = new RedisUsageRateSource(usageRedis as any);
} else {
  rateSource = new PrometheusRateSource(cfg.hot.prometheusUrl, cfg.hot.promQuery);
}
const plans = new RebalanceStore(directory);
const rebalancer = new Rebalancer(cfg.rebalance, plans, directory, cfg.migratorId, metrics, log);
const hotDetector = new HotDetector(cfg.hot, directory, rateSource, cfg.migratorId, new HotDetectMetrics(metrics.registry), log);

function json(res: ServerResponse, status: number, body: unknown) {
  res.writeHead(status, { 'content-type': 'application/json' });
  res.end(JSON.stringify(body));
}
async function readBody(req: IncomingMessage): Promise<any> {
  let s = '';
  for await (const c of req) {
    s += c;
    if (s.length > 64 * 1024) throw new Error('body too large');
  }
  return s ? JSON.parse(s) : {};
}
function authorized(req: IncomingMessage): boolean {
  if (!cfg.adminKey) return true;
  const m = String(req.headers.authorization ?? '').match(/^Bearer (.+)$/);
  const a = Buffer.from(m?.[1] ?? '');
  const b = Buffer.from(cfg.adminKey);
  return a.length === b.length && timingSafeEqual(a, b);
}
function errorStatus(e: unknown): number {
  if (e instanceof UnknownMigrationError || e instanceof NotPlacedError || e instanceof UnknownShardError || e instanceof UnknownPlanError) return 404;
  if (e instanceof DirectoryConflictError || e instanceof IllegalTransitionError) return 409;
  return 500;
}

async function handle(req: IncomingMessage, res: ServerResponse) {
  const url = new URL(req.url ?? '/', 'http://x');
  const path = url.pathname;
  if (life.handle(req, res)) return;
  if (req.method === 'GET' && path === '/metrics') {
    res.writeHead(200, { 'content-type': metrics.registry.contentType });
    return res.end(await metrics.registry.metrics());
  }
  if (req.method === 'GET' && path === '/debug/stats') {
    return json(res, 200, { migrator: cfg.migratorId, slots: cfg.concurrency, running: Object.fromEntries(worker.running), only: cfg.only, config: { lease_ms: cfg.leaseMs, batch: cfg.batch, rows_per_s: cfg.rowsPerS, catchup_max_rows: cfg.catchupMaxRows, catchup_stable_ms: cfg.catchupStableMs, capture: cfg.capture, fencing: cfg.fencing, hold_at: cfg.holdAt, max_freeze_ms: cfg.maxFreezeMs, safety_period_ms: cfg.safetyPeriodMs, verify_max_retries: cfg.verifyMaxRetries, schema_ready: serde.ready }, faults: faults.describe() });
  }
  if (req.method === 'GET' && path === '/hot-detector') return json(res, 200, hotDetector.describe());
  if (req.method === 'GET' && path === '/rebalancer') return json(res, 200, rebalancer.describe());
  if (path === '/rebalance/plans' || path.startsWith('/rebalance/plans/')) {
    try {
      if (req.method === 'POST' && !authorized(req)) return json(res, 401, { message: 'missing or invalid MIGRATOR_ADMIN_KEY' });
      const operator = String(req.headers['x-ep-operator'] ?? 'http');
      if (req.method === 'POST' && path === '/rebalance/plans') {
        const b = await readBody(req);
        if (!(PLAN_KINDS as readonly string[]).includes(b.kind)) return json(res, 400, { message: `kind: ${PLAN_KINDS.join(' | ')}` });
        const created = await plans.create({ kind: b.kind as PlanKind, shardId: b.shard_id, batchSize: b.batch_size, maxParallel: b.max_parallel, tenantPrefix: b.tenant_prefix ?? null, createdBy: operator, start: b.start !== false });
        void rebalancer.tick();
        return json(res, 201, { plan: created.plan, moves: created.outcome.moves, skipped: created.outcome.skipped });
      }
      if (req.method === 'GET' && path === '/rebalance/plans') return json(res, 200, { plans: await plans.list(url.searchParams.get('open') ? { states: OPEN_PLAN_STATES } : {}) });
      const m = path.match(/^\/rebalance\/plans\/([^/]+)(\/(start|pause|resume|abort))?$/);
      if (m && req.method === 'GET' && !m[3]) {
        const plan = await plans.get(m[1]);
        const ms = await plans.migrationsOf(m[1]);
        return json(res, 200, { plan, progress: planProgress(ms, plan.batchSize, plan.maxParallel), migrations: ms.map((x) => ({ migration_id: x.migrationId, tenant_id: x.tenantId, from: x.sourceShard, to: x.targetShard, state: x.state, queued: x.queued, error: x.error })) });
      }
      if (m && req.method === 'POST' && m[3]) {
        const b = await readBody(req);
        let out: unknown;
        if (m[3] === 'start') out = await plans.start(m[1]);
        else if (m[3] === 'pause') out = await plans.pause(m[1], String(b.reason ?? `operator ${operator}`));
        else if (m[3] === 'resume') out = await plans.resume(m[1]);
        else out = await plans.abort(m[1], operator, String(b.reason ?? 'operator abort'));
        void rebalancer.tick();
        return json(res, 200, out);
      }
    } catch (e) {
      return json(res, errorStatus(e), { message: (e as Error).message });
    }
  }
  if (path === '/debug/faults') {
    if (!faults.enabled) return json(res, 404, { message: 'fault injection is disabled' });
    try {
      if (req.method === 'POST') {
        const b = await readBody(req);
        faults.arm({ faults: b.faults, errors: b.errors });
      } else if (req.method === 'DELETE') faults.disarm();
      return json(res, 200, faults.describe());
    } catch (e) {
      return json(res, e instanceof FaultConfigError ? 400 : 500, { message: (e as Error).message });
    }
  }
  if (path === '/migrations' || path.startsWith('/migrations/')) {
    try {
      if (req.method === 'POST' && !authorized(req)) return json(res, 401, { message: 'missing or invalid MIGRATOR_ADMIN_KEY' });
      const operator = String(req.headers['x-ep-operator'] ?? 'http');
      if (req.method === 'POST' && path === '/migrations') {
        const b = await readBody(req);
        if (typeof b.tenant_id !== 'string' || typeof b.target_shard !== 'string') return json(res, 400, { message: 'tenant_id and target_shard are required' });
        return json(res, 201, await store.plan({ tenantId: b.tenant_id, targetShard: b.target_shard, createdBy: operator }));
      }
      if (req.method === 'GET' && path === '/migrations') {
        const state = url.searchParams.get('state') ?? undefined;
        if (state && !(MIGRATION_STATES as readonly string[]).includes(state)) return json(res, 400, { message: `state: ${MIGRATION_STATES.join(', ')}` });
        return json(res, 200, { migrations: await store.list({ state: state as MigrationState | undefined, tenantId: url.searchParams.get('tenant') ?? undefined }) });
      }
      const m = path.match(/^\/migrations\/([^/]+)(\/(abort|resume))?$/);
      if (m && req.method === 'GET' && !m[3]) return json(res, 200, { migration: await store.get(m[1]), transitions: await store.transitions(m[1]) });
      if (m && req.method === 'POST' && m[3] === 'abort') {
        const b = await readBody(req);
        return json(res, 200, await store.abort(m[1], operator, String(b.reason ?? 'operator abort')));
      }
      if (m && req.method === 'POST' && m[3] === 'resume') return json(res, 200, await store.resume(m[1], operator));
    } catch (e) {
      return json(res, errorStatus(e), { message: (e as Error).message });
    }
  }
  json(res, 404, { message: 'not found' });
}

life.check('directory', () => directory.epoch().then(() => true), { refreshMs: 2_000, timeoutMs: 1_500 });
const server = hardenHttpServer(
  createServer((req, res) => {
    handle(req, res).catch((e) => json(res, 500, { message: (e as Error).message }));
  }),
);
std.http.instrument(server, (req) => routeOf((req.url ?? '/').split('?')[0]), { onFinish: slowRequests(pinoLogger) });

life
  .onShutdown('stop_workers', async () => {
    log('[migrator] finishing the current batch, releasing leases');
    await worker.stop();
    await hotDetector.stop();
    await rebalancer.stop();
  }, { timeoutMs: 15_000 })
  .onShutdown('close_clients', async () => {
    usageRedis?.disconnect();
    await router.stop();
    await directory.o.pool.end().catch(() => undefined);
  }, { timeoutMs: 5_000 })
  .onShutdown('drain_http', () => drainHttpServer(server, 2_000), { timeoutMs: 3_000 })
  .installSignalHandlers();

server.listen(cfg.port, '0.0.0.0', () => {
  logger.info(`tenant-migrator listening on :${cfg.port} pid=${process.pid} id=${cfg.migratorId} slots=${cfg.concurrency} capture=${cfg.capture ? 'on' : 'OFF (experiment)'}${cfg.only.length ? ` only=${cfg.only.join(',')}` : ''}`);
});
void router.start().then(() => {
  worker.start();
  life.started();
});
hotDetector.start();
rebalancer.start();
