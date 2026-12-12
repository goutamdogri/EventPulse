// services/notifier (S5-F8, step 9b): delivers actions.pending to webhook endpoints. Plain node:http.
//
//   GET  /healthz        process alive (packages/lifecycle: no check, no I/O)
//   GET  /readyz         Postgres answers (background SELECT 1 every 2 s), the consumers are running, the endpoint
//                        config is loaded; 503 as soon as shutdown begins
//   Shutdown (packages/lifecycle): readiness false -> stop_consumers (stop fetching, finish in-flight deliveries,
//   bounded by the delivery timeout; commit; leave the groups) -> close_clients -> drain_http, time-boxed.
//   GET  /metrics        ep_notifier_* + process metrics
//   GET  /debug/stats    counts, gone counters, config
//   GET|POST|DELETE /debug/faults   fault injector (only with DEBUG_FAULTS=true)
import { debugLog, logger, pinoLogger } from './log.js';
import { createServer } from 'node:http';
import { Lifecycle, drainHttpServer, hardenHttpServer, loadConfigOrExit, logHeap } from '@eventpulse/lifecycle';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { createPool, createReplicaReads } from '@eventpulse/pg';
import { CacheAside } from '@eventpulse/cache';
import { FaultConfigError, FaultInjector, describeCrash } from '@eventpulse/fault-injector';
import { createKafka } from '@eventpulse/kafka-config';
import { ConfigChangedSerde } from '@eventpulse/outbox';
import { DlqMetaStore, DlqPublisher } from '@eventpulse/sink-common';
import { RecordSerde, RegistryClient, SUBJECT_ACTIONS_PENDING, latestSchema } from '@eventpulse/schema';
import type { ActionRecord } from './body.js';
import { loadConfig } from './config.js';
import { Deliverer } from './deliver.js';
import { NotifierMetrics } from './metrics.js';
import { Notifier } from './notifier.js';
import { NotifierStore } from './store.js';
import { ShardRouter, ShardedTenantDb, openDirectory } from '@eventpulse/shard-router';
import { directoryUrlFromEnv } from '@eventpulse/pg';
import type { EndpointRow } from './store.js';
import { routeMatcher, standardMetrics } from '@eventpulse/metrics';
import { instrumentKafkaClients } from '@eventpulse/kafka-config';
import { slowRequests } from '@eventpulse/logger';

const cfg = loadConfigOrExit('notifier', loadConfig);
logHeap('notifier');
const log = debugLog;
const faults = new FaultInjector(cfg.faults);
const metrics = new NotifierMetrics(cfg.endpointLabelMax);
const life = new Lifecycle({ service: 'notifier', registry: metrics.registry });
// Stage 7 step 2a: ep_build_info, HTTP RED by route template, and (every Kafka client created from here on) the
// standard consumer / producer metrics (packages/metrics, packages/kafka-config instrumentKafkaClients)
const std = standardMetrics(metrics.registry, 'notifier');
instrumentKafkaClients(metrics.registry, std.identity.service);
const routeOf = routeMatcher(["/debug/stats", "/debug/faults"]);
const pool = createPool({ url: cfg.databaseUrl, name: 'notifier', max: 16 }); // S6-F3: PgBouncer, transaction pool
pool.on('error', (e) => logger.error('[pg idle client error]', e.message));
const registry = new RegistryClient({ url: cfg.registryUrl, timeoutMs: 3_000 });
const serde = new RecordSerde<ActionRecord>(registry, { subject: SUBJECT_ACTIONS_PENDING, schema: latestSchema(SUBJECT_ACTIONS_PENDING).parsed });
const configSerde = new ConfigChangedSerde(registry);
// S6-F2: tolerant reads (endpoint lookups, gauges) on the replica when fresh; every write on the primary pool
const replicaReads = createReplicaReads({ service: 'notifier', primary: pool, config: cfg.readRouting, registry: metrics.registry });
// S6-F5 (step 5c): tenant tables on the tenants' shards (directory placement); dlq_meta stays on the core database
const shardDirectoryUrl = cfg.sharding ? directoryUrlFromEnv(process.env) : undefined;
const shardDirectory = shardDirectoryUrl ? openDirectory({ url: shardDirectoryUrl, name: 'notifier', max: 2 }) : undefined;
const shardRouter = shardDirectory
  ? new ShardRouter({ directory: shardDirectory, service: 'notifier', credentialsFrom: cfg.databaseUrl, pollMs: cfg.shardMapPollMs, registry: metrics.registry, poolMax: 8, readRouting: { maxLagMs: cfg.readRouting.maxLagMs, probeMs: cfg.readRouting.probeMs }, log })
  : undefined;
const tenantDb = shardRouter ? new ShardedTenantDb(shardRouter) : undefined;
const store = new NotifierStore(pool, cfg.configTopic, configSerde, cfg.webhookSecretKey, replicaReads.router, tenantDb);
// The endpoint cache: in process (L1 only), ep:{endpoint_id}, versioned by webhook_endpoints.version.
const endpoints = new CacheAside<EndpointRow>({
  name: 'ep',
  l1: { maxEntries: 10_000, ttlMs: cfg.endpointCacheTtlMs },
  ttlMs: cfg.endpointCacheTtlMs,
  jitter: 0.1,
  negativeTtlMs: 5_000,
  staleMaxAgeMs: 0,
  refreshAhead: false,
  singleFlight: true,
  crossNodeLease: false,
  originConcurrency: 8,
  originQueueTimeoutMs: 2_000,
  originTimeoutMs: 2_000,
  staleRetryMs: 1_000,
  load: async (id, ctx) => {
    const r = await store.loadEndpoint(id, ctx.minVersion);
    return r ? { value: r, version: r.version } : null;
  },
});
// 9c: retry tiers (one idempotent producer, acks=all) and the actions DLQ (packages/sink-common: dead letters with
// the original bytes + dlq.* headers, one dlq_meta row per source record).
const tierProducer = createKafka(cfg.kafka).producer({ kafkaJS: { acks: -1, idempotent: true, allowAutoTopicCreation: false }, 'linger.ms': 2, 'message.timeout.ms': 15_000 } as any);
const dlqSink = new DlqPublisher(cfg.kafka, cfg.dlqTopic, { sourceTopic: cfg.topic, groupId: cfg.groupId });
const notifier = new Notifier(cfg, {
  store,
  metrics,
  faults,
  serde,
  configSerde,
  deliverer: new Deliverer(cfg.connectTimeoutMs, cfg.maxResponseBytes, { policy: cfg.ssrf, resolver: cfg.resolver }),
  endpoints,
  tiers: { send: async (topic, m) => void (await tierProducer.send({ topic, messages: [m] as any })) },
  dlq: { sink: dlqSink, recorder: new DlqMetaStore(pool) },
  log,
  onShardMapChanged: (epoch) => void shardRouter?.onEvent(epoch).catch(() => undefined),
});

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
    return json(res, 200, { ...notifier.stats(), topic: cfg.topic, group: cfg.groupId, config: { connect_timeout_ms: cfg.connectTimeoutMs, max_response_bytes: cfg.maxResponseBytes, tiers: cfg.tiers, dlq_topic: cfg.dlqTopic, max_age_ms: cfg.maxAgeMs, breaker: cfg.breaker, workers: cfg.workers, cap_defer_ms: cfg.capDeferMs, gone_disable: cfg.goneDisable }, faults: faults.describe() });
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
  .check('consumer', () => notifier.running)
  .check('config', () => notifier.configReady);

life
  .onShutdown('stop_consumers', () => notifier.stop(), { timeoutMs: Math.max(15_000, cfg.connectTimeoutMs + 5_000) })
  .onShutdown('close_clients', async () => {
    await Promise.all([tierProducer.disconnect().catch(() => undefined), dlqSink.disconnect().catch(() => undefined)]);
    await replicaReads.stop();
    await shardRouter?.stop();
    await shardDirectory?.o.pool.end().catch(() => undefined);
    await pool.end().catch(() => undefined);
  }, { timeoutMs: 5_000 })
  .onShutdown('drain_http', () => drainHttpServer(server, 2_000), { timeoutMs: 3_000 })
  .installSignalHandlers();

server.listen(cfg.port, '0.0.0.0', () => {
  logger.info(`notifier listening on :${cfg.port} pid=${process.pid} topic=${cfg.topic} group=${cfg.groupId}`);
  if (cfg.faults.crashes.length > 0) logger.warn(`DEBUG FAULTS ARMED: ${cfg.faults.crashes.map(describeCrash).join(', ')}`);
});
void (async () => {
  await configSerde.init().catch(() => undefined); // only needed to emit (auto-disable); decode works without it
  await Promise.all([tierProducer.connect(), dlqSink.connect()]);
  replicaReads.start();
  await shardRouter?.start(); // S6-F5: the shard map (retried by its poll while the directory is down)
  await notifier.start();
  life.started();
  log('[notifier] consuming');
})().catch((e) => {
  logger.error(`[notifier] cannot start: ${(e as Error).stack ?? e}`);
  process.exit(1);
});
