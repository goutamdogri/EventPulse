// services/tenant-migrator (Stage 6, step 6a, S6-F6): moves tenants between shards online. Plain node:http.
//
//   GET  /healthz /readyz (directory answers) /metrics
//   GET  /debug/stats                 slots, the migrations being worked on, config
//   GET|POST|DELETE /debug/faults     crash points migrator:* (DEBUG_FAULTS=true)
//   POST /migrations                  { tenant_id, target_shard }: a PLANNED migration (201)
//   GET  /migrations[?state=&tenant=] | /migrations/:id (with its transitions)
//   POST /migrations/:id/abort        { reason }   (ABORTING: a worker cleans the target)
//   POST /migrations/:id/resume       clears the error, frees the lease
//   GET  /hot-detector                step 7a: leader?, threshold, streaks, last run, recent decisions
// POST needs Authorization: Bearer <MIGRATOR_ADMIN_KEY> when that is set.
import { createServer } from 'node:http';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { timingSafeEqual } from 'node:crypto';
import { FaultConfigError, FaultInjector } from '@eventpulse/fault-injector';
import { DirectoryConflictError, IllegalTransitionError, MIGRATION_STATES, MigrationStore, NotPlacedError, ShardRouter, UnknownMigrationError, UnknownShardError, openDirectory } from '@eventpulse/shard-router';
import type { MigrationState } from '@eventpulse/shard-router';
import { ConfigChangedSerde, TOPIC_CONFIG_CHANGED } from '@eventpulse/outbox';
import { RegistryClient } from '@eventpulse/schema';
import { loadConfig } from './config.js';
import { MigratorMetrics } from './metrics.js';
import { Worker } from './worker.js';
import { HotDetectMetrics, HotDetector, PrometheusRateSource, RedisUsageRateSource } from './hot-detector.js';
import type { RateSource } from './hot-detector.js';
import { createRedis, redisConfigFromEnv } from '@eventpulse/redis';

const cfg = loadConfig();
const log = (s: string) => {
  if (cfg.logEnabled) console.log(s);
};
const faults = new FaultInjector(cfg.faults);
const metrics = new MigratorMetrics();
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
  if (e instanceof UnknownMigrationError || e instanceof NotPlacedError || e instanceof UnknownShardError) return 404;
  if (e instanceof DirectoryConflictError || e instanceof IllegalTransitionError) return 409;
  return 500;
}

async function handle(req: IncomingMessage, res: ServerResponse) {
  const url = new URL(req.url ?? '/', 'http://x');
  const path = url.pathname;
  if (req.method === 'GET' && path === '/healthz') return json(res, 200, { status: 'ok' });
  if (req.method === 'GET' && path === '/readyz') {
    try {
      await directory.epoch();
      return json(res, 200, { status: 'ready' });
    } catch (e) {
      return json(res, 503, { status: 'not_ready', error: (e as Error).message });
    }
  }
  if (req.method === 'GET' && path === '/metrics') {
    res.writeHead(200, { 'content-type': 'text/plain; version=0.0.4' });
    return res.end(await metrics.registry.metrics());
  }
  if (req.method === 'GET' && path === '/debug/stats') {
    return json(res, 200, { migrator: cfg.migratorId, slots: cfg.concurrency, running: Object.fromEntries(worker.running), only: cfg.only, config: { lease_ms: cfg.leaseMs, batch: cfg.batch, rows_per_s: cfg.rowsPerS, catchup_max_rows: cfg.catchupMaxRows, catchup_stable_ms: cfg.catchupStableMs, capture: cfg.capture, fencing: cfg.fencing, hold_at: cfg.holdAt, max_freeze_ms: cfg.maxFreezeMs, safety_period_ms: cfg.safetyPeriodMs, verify_max_retries: cfg.verifyMaxRetries, schema_ready: serde.ready }, faults: faults.describe() });
  }
  if (req.method === 'GET' && path === '/hot-detector') return json(res, 200, hotDetector.describe());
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

const server = createServer((req, res) => {
  handle(req, res).catch((e) => json(res, 500, { message: (e as Error).message }));
});

let stopping = false;
async function shutdown(signal: string) {
  if (stopping) return;
  stopping = true;
  log(`[migrator] ${signal}: finishing the current batch, releasing leases`);
  server.close();
  await worker.stop();
  await hotDetector.stop();
  usageRedis?.disconnect();
  await router.stop();
  await directory.o.pool.end().catch(() => undefined);
  process.exit(0);
}
process.on('SIGTERM', () => void shutdown('SIGTERM'));
process.on('SIGINT', () => void shutdown('SIGINT'));

server.listen(cfg.port, '0.0.0.0', () => {
  console.log(`tenant-migrator listening on :${cfg.port} pid=${process.pid} id=${cfg.migratorId} slots=${cfg.concurrency} capture=${cfg.capture ? 'on' : 'OFF (experiment)'}${cfg.only.length ? ` only=${cfg.only.join(',')}` : ''}`);
});
void router.start().then(() => worker.start());
hotDetector.start();
