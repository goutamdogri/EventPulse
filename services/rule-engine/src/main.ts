// services/rule-engine (S5-F7, step 8b): evaluates tenants' alert rules on the closed windows of aggregates.out.
// Plain node:http, like outbox-relay.
//
//   GET  /healthz        process alive (packages/lifecycle: no check, no I/O)
//   GET  /readyz         Postgres answers (background SELECT 1 every 2 s); rules loaded, the consumers running;
//                        503 once shutdown begins
//   Shutdown (packages/lifecycle): readiness false -> stop_engine (stop fetching, finish the in-flight evaluation,
//   commit, leave the group: its partitions go to the others) -> close_clients -> drain_http, time-boxed.
//   GET  /metrics        ep_rule_* + process metrics
//   GET  /debug/stats    owned partitions and claims, open windows, watermark per partition, rules, offsets
//   GET|POST|DELETE /debug/faults   fault injector (only with DEBUG_FAULTS=true)
//   POST /debug/hold     {"ms": n}: the next write with transitions waits n ms first (DEBUG_FAULTS=true; the zombie test)
//
// Stage 7 step 6c (ADR 0032): every instance is active. The consumer group spreads the aggregates.out partitions; an
// instance evaluates the rules of the tenants of its partitions, and its writes are fenced by its partition claims.
// KEDA scales the Deployment on the group's lag, up to the topic's partitions.
import { debugLog, logger, pinoLogger } from './log.js';
import { createServer } from 'node:http';
import { Lifecycle, drainHttpServer, hardenHttpServer, loadConfigOrExit, logHeap } from '@eventpulse/lifecycle';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { createPool } from '@eventpulse/pg';
import { FaultConfigError, FaultInjector, describeCrash } from '@eventpulse/fault-injector';
import { ConfigChangedSerde } from '@eventpulse/outbox';
import { closeRedis, createRedis } from '@eventpulse/redis';
import { LimiterMetrics, ResilientLimiter, createLimiter } from '@eventpulse/ratelimit';
import { openRing } from '@eventpulse/redis-ring';
import { ShardRouter, ShardedTenantDb, SingleTenantDb, openDirectory } from '@eventpulse/shard-router';
import type { TenantDb } from '@eventpulse/shard-router';
import { directoryUrlFromEnv } from '@eventpulse/pg';
import { RecordSerde, RegistryClient, SUBJECT_ACTIONS_PENDING, SUBJECT_AGGREGATES_OUT, SUBJECT_ALERTS_CHANGED, latestSchema } from '@eventpulse/schema';
import { ActionLimiter } from './action-limiter.js';
import type { ActionRecord } from './actions.js';
import type { AggregateRecord } from './assembler.js';
import { loadConfig } from './config.js';
import { RuleEngine } from './engine.js';
import { EngineMetrics } from './metrics.js';
import { RuleStore } from './store.js';
import type { AlertChangedRecord, EngineStore } from './store.js';
import { ShardedRuleStore } from './sharded-store.js';
import { routeMatcher, standardMetrics } from '@eventpulse/metrics';
import { instrumentKafkaClients } from '@eventpulse/kafka-config';
import { slowRequests } from '@eventpulse/logger';

const cfg = loadConfigOrExit('rule-engine', loadConfig);
logHeap('rule-engine');
const log = debugLog;
const faults = new FaultInjector(cfg.faults);
const metrics = new EngineMetrics();
const life = new Lifecycle({ service: 'rule-engine', registry: metrics.registry });
// Stage 7 step 2a: ep_build_info, HTTP RED by route template, and (every Kafka client created from here on) the
// standard consumer / producer metrics (packages/metrics, packages/kafka-config instrumentKafkaClients)
const std = standardMetrics(metrics.registry, 'rule-engine');
instrumentKafkaClients(metrics.registry, std.identity.service);
const routeOf = routeMatcher(["/debug/stats", "/debug/faults", "/debug/hold"]);
const pool = createPool({ url: cfg.databaseUrl, name: 'rule-engine', max: 4 }); // S6-F3: PgBouncer, transaction pool
const onBadRule = (id: string, why: string) => logger.error(`[rule-engine] rule ${id} does not parse (${why}): not evaluated`);
// S6-F5 (step 5c): rules, alerts, transitions, actions and offsets on the tenants' shards (directory placement);
// SHARDING=off or no directory = the core database (Stage 5).
const shardDirectoryUrl = cfg.sharding ? directoryUrlFromEnv(process.env) : undefined;
const shardDirectory = shardDirectoryUrl ? openDirectory({ url: shardDirectoryUrl, name: 'rule-engine-shards', max: 2 }) : undefined;
const shardRouter = shardDirectory ? new ShardRouter({ directory: shardDirectory, service: 'rule-engine', credentialsFrom: cfg.databaseUrl, pollMs: cfg.shardMapPollMs, registry: metrics.registry, log }) : undefined;
const tenantDb: TenantDb = shardRouter ? new ShardedTenantDb(shardRouter) : new SingleTenantDb(pool);
const store: EngineStore = shardRouter ? new ShardedRuleStore(tenantDb, cfg.topic, onBadRule, () => faults.hit('rule-engine:between-shard-commits'), undefined, undefined, cfg.txIdleTimeoutMs) : new RuleStore(pool, cfg.topic, onBadRule, cfg.txIdleTimeoutMs);
const registry = new RegistryClient({ url: cfg.registryUrl, timeoutMs: 3_000 });
const serde = new RecordSerde<AggregateRecord>(registry, { subject: SUBJECT_AGGREGATES_OUT, schema: latestSchema(SUBJECT_AGGREGATES_OUT).parsed });
const configSerde = new ConfigChangedSerde(registry);
const redis = cfg.redisMirror ? createRedis(cfg.redis, { profile: 'background', name: 'rule-engine', lazyConnect: false }) : null;
redis?.on('error', () => undefined);

// S5-F8: actions.pending-value (the writer id is looked up at start; `make schemas` registers it) and the per-tenant
// action rate limiter: its own hot Redis client with the limiter's timeout budget, policy OPEN (ADR 0016).
const actionSerde = new RecordSerde<ActionRecord>(registry, { subject: SUBJECT_ACTIONS_PENDING, schema: latestSchema(SUBJECT_ACTIONS_PENDING).parsed });
// Stage 9 (S9-F7): alerts.changed-value, one record per committed transition (the realtime gateway's alerts channel)
const alertSerde = new RecordSerde<AlertChangedRecord>(registry, { subject: SUBJECT_ALERTS_CHANGED, schema: latestSchema(SUBJECT_ALERTS_CHANGED).parsed });
// S6-F5 (step 5a): with REDIS_RINGS=on the buckets (rl:tb:{act:<tenant>}) live on the limiter ring, one breaker per node.
const limiterRedisCfg = { ...cfg.redis, commandTimeoutMs: cfg.actionLimiter.timeoutMs };
// S6-F5 (step 5b): memberships from pg-directory (RING_SOURCE=directory, DIRECTORY_URL or derived from DATABASE_URL)
const ringDirectoryUrl = cfg.rings.source === 'directory' ? directoryUrlFromEnv(process.env) : undefined;
const ringDirectory = cfg.actionRateLimit && cfg.rings.enabled && ringDirectoryUrl ? openDirectory({ url: ringDirectoryUrl, name: 'rule-engine', max: 1 }) : undefined;
const limiterRing = cfg.actionRateLimit && cfg.rings.enabled
  ? openRing({ ringId: 'limiter', config: cfg.rings, base: limiterRedisCfg, profile: 'hot', clientName: 'rule-engine-actions', registry: metrics.registry, log, directory: ringDirectory })
  : null;
const limiterRedis = cfg.actionRateLimit && !limiterRing ? createRedis(limiterRedisCfg, { profile: 'hot', name: 'rule-engine-actions' }) : null;
limiterRedis?.on('error', () => undefined);
const limiterMetrics = new LimiterMetrics(metrics.registry);
const limiterBackend = limiterRing?.ring ?? limiterRedis;
const actionLimiter = limiterBackend
  ? new ActionLimiter(
      new ResilientLimiter(createLimiter('token', { backend: 'redis', redis: limiterBackend, metrics: limiterMetrics }), {
        ...cfg.actionLimiter,
        name: 'actions',
        metrics: limiterMetrics,
        partitionOf: limiterRing ? (k) => limiterRing.ring.nodeFor(k) : undefined,
      }),
      // S6-F5: tenant_limits on the tenant's shard (an unplaced tenant reads as none: the default rate)
      { query: async (sql: string, params?: unknown[]) => tenantDb.read(String(params?.[0]), sql, params ?? [], { route: 'actions.rate', class: 'tolerant' }).catch((e: unknown) => ((e as Error).name === 'NotPlacedError' ? { rows: [], rowCount: 0 } : Promise.reject(e))) } as never,
    )
  : null;
const engine = new RuleEngine(cfg, {
  ownerId: cfg.ownerId,
  store,
  metrics,
  faults,
  serde,
  configSerde,
  redis,
  actions: { outbox: { topic: cfg.actionsTopic, encode: (a) => actionSerde.encode(a), alerts: cfg.alertsTopic ? { topic: cfg.alertsTopic, encode: (a) => alertSerde.encode(a) } : undefined }, allow: (t) => (actionLimiter ? actionLimiter.allow(t) : Promise.resolve(true)) },
  log,
  onRingChanged: () => void limiterRing?.poll(true),
  onShardMapChanged: (epoch) => void shardRouter?.onEvent(epoch).catch(() => undefined),
});
metrics.assignedPartitions.set(0);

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

async function handle(req: IncomingMessage, res: ServerResponse) {
  const path = (req.url ?? '/').split('?')[0];
  if (life.handle(req, res)) return;
  if (req.method === 'GET' && path === '/metrics') {
    res.writeHead(200, { 'content-type': metrics.registry.contentType });
    return res.end(await metrics.registry.metrics());
  }
  if (req.method === 'GET' && path === '/debug/stats') {
    return json(res, 200, { topic: cfg.topic, group: cfg.groupId, ...engine.stats(), faults: faults.describe() });
  }
  if (path === '/debug/hold' && req.method === 'POST') {
    if (!faults.enabled) return json(res, 404, { message: 'fault injection is disabled' });
    const b = await readBody(req);
    engine.holdUntil = Date.now() + Math.max(0, Math.min(Number(b.ms) || 0, 120_000));
    return json(res, 200, { hold_until: engine.holdUntil });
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
  json(res, 404, { message: 'not found' });
}

const server = hardenHttpServer(
  createServer((req, res) => {
    handle(req, res).catch((e) => json(res, 500, { message: (e as Error).message }));
  }),
);
std.http.instrument(server, (req) => routeOf((req.url ?? '/').split('?')[0]), { onFinish: slowRequests(pinoLogger) });
life
  .check('postgres', () => pool.query('SELECT 1').then(() => true), { refreshMs: 2_000, timeoutMs: 1_500 })
  .check('engine', () => {
    const ok = engine.running && engine.rulesReady && engine.configReady;
    return { ok, detail: ok ? `rules loaded, consumers running, ${engine.ownedPartitions} partition(s) owned` : 'starting the engine' };
  });

/** Start the engine; a failure before it runs is retried (the registry or a database not there yet). */
async function startEngine() {
  while (!life.draining) {
    try {
      await actionSerde.init(); // the writer schema id of actions.pending-value (throws if not registered)
      if (cfg.alertsTopic) await alertSerde.init(); // alerts.changed-value (make schemas)
      await shardRouter?.start(); // S6-F5: the shard map before the first rule load (retried by its poll)
      await engine.start();
      return;
    } catch (e) {
      logger.error(`[rule-engine] start failed: ${(e as Error).message}`);
      if (engine.running) throw e; // half started: let the supervisor restart the process
    }
    await new Promise((r) => setTimeout(r, cfg.startRetryMs));
  }
}

life
  .onShutdown('stop_engine', () => engine.stop(), { timeoutMs: 15_000 })
  .onShutdown('close_clients', async () => {
    if (redis) await closeRedis(redis).catch(() => undefined);
    if (limiterRedis) await closeRedis(limiterRedis).catch(() => undefined);
    limiterRing?.stop();
    await limiterRing?.ring.close();
    await ringDirectory?.o.pool.end().catch(() => undefined);
    await shardRouter?.stop();
    await shardDirectory?.o.pool.end().catch(() => undefined);
    await pool.end().catch(() => undefined);
  }, { timeoutMs: 5_000 })
  .onShutdown('drain_http', () => drainHttpServer(server, 2_000), { timeoutMs: 3_000 })
  .installSignalHandlers();

server.listen(cfg.port, '0.0.0.0', () => {
  life.started(); // the checks decide readiness
  logger.info(`rule-engine listening on :${cfg.port} pid=${process.pid} topic=${cfg.topic} group=${cfg.groupId} owner=${engine.ownerId} grace=${cfg.graceMs}ms`);
  if (cfg.faults.crashes.length > 0) logger.warn(`DEBUG FAULTS ARMED: ${cfg.faults.crashes.map(describeCrash).join(', ')}`);
});
void startEngine().catch((e) => {
  logger.error(`[rule-engine] cannot start: ${(e as Error).stack ?? e}`);
  process.exit(1);
});
