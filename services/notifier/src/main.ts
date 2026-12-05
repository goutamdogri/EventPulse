// services/notifier (S5-F8, step 9b): delivers actions.pending to webhook endpoints. Plain node:http.
//
//   GET  /healthz        process alive
//   GET  /readyz         Postgres answers, the consumers are running
//   GET  /metrics        ep_notifier_* + process metrics
//   GET  /debug/stats    counts, gone counters, config
//   GET|POST|DELETE /debug/faults   fault injector (only with DEBUG_FAULTS=true)
import { createServer } from 'node:http';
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

const cfg = loadConfig();
const log = (s: string) => {
  if (cfg.logEnabled) console.log(s);
};
const faults = new FaultInjector(cfg.faults);
const metrics = new NotifierMetrics(cfg.endpointLabelMax);
const pool = createPool({ url: cfg.databaseUrl, name: 'notifier', max: 16 }); // S6-F3: PgBouncer, transaction pool
pool.on('error', (e) => console.error('[pg idle client error]', e.message));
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
  if (req.method === 'GET' && path === '/healthz') return json(res, 200, { status: 'ok' });
  if (req.method === 'GET' && path === '/readyz') {
    let postgres = false;
    try {
      await pool.query('SELECT 1');
      postgres = true;
    } catch {
      /* not ready */
    }
    const ok = postgres && notifier.running && notifier.configReady;
    return json(res, ok ? 200 : 503, { status: ok ? 'ready' : 'not_ready', checks: { postgres, consumer: notifier.running, config: notifier.configReady } });
  }
  if (req.method === 'GET' && path === '/metrics') {
    res.writeHead(200, { 'content-type': 'text/plain; version=0.0.4' });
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

const server = createServer((req, res) => {
  handle(req, res).catch((e) => json(res, 500, { message: (e as Error).message }));
});

let stopping = false;
async function shutdown(signal: string) {
  if (stopping) return;
  stopping = true;
  console.log(`[notifier] ${signal}: stopping`);
  server.close();
  await notifier.stop();
  await Promise.all([tierProducer.disconnect().catch(() => undefined), dlqSink.disconnect().catch(() => undefined)]);
  await replicaReads.stop();
  await shardRouter?.stop();
  await shardDirectory?.o.pool.end().catch(() => undefined);
  await pool.end().catch(() => undefined);
  process.exit(0);
}
process.on('SIGTERM', () => void shutdown('SIGTERM'));
process.on('SIGINT', () => void shutdown('SIGINT'));

server.listen(cfg.port, '0.0.0.0', () => {
  console.log(`notifier listening on :${cfg.port} pid=${process.pid} topic=${cfg.topic} group=${cfg.groupId}`);
  if (cfg.faults.crashes.length > 0) console.warn(`DEBUG FAULTS ARMED: ${cfg.faults.crashes.map(describeCrash).join(', ')}`);
});
void (async () => {
  await configSerde.init().catch(() => undefined); // only needed to emit (auto-disable); decode works without it
  await Promise.all([tierProducer.connect(), dlqSink.connect()]);
  replicaReads.start();
  await shardRouter?.start(); // S6-F5: the shard map (retried by its poll while the directory is down)
  await notifier.start();
  log('[notifier] consuming');
})().catch((e) => {
  console.error(`[notifier] cannot start: ${(e as Error).stack ?? e}`);
  process.exit(1);
});
