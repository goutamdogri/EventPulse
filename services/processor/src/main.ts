// services/processor (S4-F2 windows, S4-F3 watermarks + side output, S4-F4/F6 emission, S4-F5 checkpoints). node:http:
//
//   GET /healthz       process alive (packages/lifecycle: no check, no I/O)
//   GET /readyz        joined the consumer group and every assigned partition restored (checkpoints read back);
//                      503 as soon as shutdown begins
//   GET /metrics       ep_processor_* + process metrics
//   GET /debug/stats   per-partition state size, events, position, dead letters
//   GET /debug/state   ?tenant=&type=&window=  read-only snapshot of the window state (only with DEBUG_STATE=true:
//                      it can be large, and it exposes every tenant's numbers)
//   POST /debug/flush  ?watermark=inf|<ms>  advance every window to the watermark, emit and publish (DEBUG_FLUSH=true;
//                      end of input in tests and backfills)
//
// Shutdown (SIGTERM/SIGINT, packages/lifecycle): readiness false, then leave_group (stop fetching, finish the batch;
// the revoke takes a final checkpoint of every partition, bounded by REVOKE_CHECKPOINT_TIMEOUT_MS) -> close_clients
// -> drain_http, time-boxed. A fatal error (corrupt checkpoint, refused config change) exits with code 1.
import { debugLog, logger, pinoLogger } from './log.js';
import { createServer } from 'node:http';
import { Lifecycle, drainHttpServer, hardenHttpServer, loadConfigOrExit, logHeap } from '@eventpulse/lifecycle';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { createPool } from '@eventpulse/pg';
import { EventSerde, RegistryClient, latestSchema } from '@eventpulse/schema';
import { DlqMetaStore, DlqPublisher } from '@eventpulse/sink-common';
import { loadConfig } from './config.js';
import { FaultInjector, describeCrash } from '@eventpulse/fault-injector';
import { CheckpointStore } from './checkpoint/store.js';
import { ProcessorMetrics } from './metrics.js';
import { Processor } from './processor.js';
import { LatePublisher } from './side-output.js';
import { AggregatePublisher } from './emit.js';
import { routeMatcher, standardMetrics } from '@eventpulse/metrics';
import { instrumentKafkaClients } from '@eventpulse/kafka-config';
import { slowRequests } from '@eventpulse/logger';

const cfg = loadConfigOrExit('processor', loadConfig);
logHeap('processor');
const log = debugLog;
const metrics = new ProcessorMetrics();
const life = new Lifecycle({ service: 'processor', registry: metrics.registry });
// Stage 7 step 2a: ep_build_info, HTTP RED by route template, and (every Kafka client created from here on) the
// standard consumer / producer metrics (packages/metrics, packages/kafka-config instrumentKafkaClients)
const std = standardMetrics(metrics.registry, 'processor');
instrumentKafkaClients(metrics.registry, std.identity.service);
const routeOf = routeMatcher(["/debug/stats", "/debug/state", "/debug/flush"]);
const shutdown = (reason: string, code = 0) => life.shutdown(reason, code);
const pool = cfg.databaseUrl ? createPool({ url: cfg.databaseUrl, name: `processor:${cfg.processorId}`, max: 4 }) : undefined; // S6-F3: PgBouncer
pool?.on('error', (e) => logger.error('[pg idle client error]', e.message));
const dlqPublisher = cfg.dlq.enabled ? new DlqPublisher(cfg.kafka, cfg.dlq.topic, { sourceTopic: cfg.consumer.topic, groupId: cfg.consumer.groupId }) : undefined;
const reader = latestSchema(cfg.schema.subject);
const serde = new EventSerde(new RegistryClient({ url: cfg.schema.registryUrl, timeoutMs: cfg.schema.registryTimeoutMs }), { subject: cfg.schema.subject, schema: reader.parsed });
const late = new LatePublisher(cfg.kafka, cfg.late.topic, cfg.late.subject, cfg.schema.registryUrl, cfg.schema.registryTimeoutMs);
const agg = new AggregatePublisher(cfg.kafka, cfg.emit.topic, cfg.emit.subject, cfg.schema.registryUrl, cfg.schema.registryTimeoutMs, cfg.processorId, cfg.emit.sendTimeoutMs, cfg.emit.partitioning);
const faults = new FaultInjector(cfg.faults);
const store =
  cfg.checkpoint.enabled && pool
    ? new CheckpointStore(pool, cfg.processorId, async () => {
        faults.hit('processor:during-checkpoint');
        if (cfg.checkpoint.txDelayMs > 0) await new Promise((r) => setTimeout(r, cfg.checkpoint.txDelayMs));
      })
    : undefined;
const processor = new Processor(cfg, {
  store,
  faults,
  // From inside the rebalance callback a clean disconnect can wait on that same callback: exit after 5 s regardless.
  onFatal: () => {
    setTimeout(() => process.exit(1), 5_000).unref();
    setImmediate(() => void shutdown('fatal', 1));
  },
  serde,
  dlq: dlqPublisher && pool ? { sink: dlqPublisher, recorder: new DlqMetaStore(pool) } : undefined,
  late,
  agg,
  metrics,
  log,
  onBackfillDone: () => void shutdown('backfill done'),
});

let lastLag: Record<string, number> = {};
const lagTimer =
  cfg.lagPollMs > 0
    ? setInterval(() => {
        processor
          .lag()
          .then((m) => {
            lastLag = {};
            for (const [p, n] of m) {
              metrics.consumerLag.labels(String(p)).set(n);
              lastLag[p] = n;
            }
          })
          .catch(() => undefined);
      }, cfg.lagPollMs)
    : undefined;

function json(res: ServerResponse, status: number, body: unknown) {
  res.writeHead(status, { 'content-type': 'application/json' });
  res.end(JSON.stringify(body));
}

async function handle(req: IncomingMessage, res: ServerResponse) {
  const url = new URL(req.url ?? '/', 'http://localhost');
  if (url.pathname === '/debug/flush') {
    if (!cfg.debugFlush) return json(res, 404, { message: 'flush is disabled (DEBUG_FLUSH is not true)' });
    if (req.method !== 'POST') return json(res, 405, { message: 'POST /debug/flush?watermark=inf|<epoch ms>' });
    const w = url.searchParams.get('watermark') ?? 'inf';
    const wm = w === 'inf' || w === '+inf' ? Number.POSITIVE_INFINITY : Number(w);
    if (!Number.isFinite(wm) && wm !== Number.POSITIVE_INFINITY) return json(res, 400, { message: 'watermark must be inf or epoch ms' });
    const r = await processor.flushAll(wm);
    json(res, 200, r);
    processor.checkBackfillDone(wm); // a backfill over an idle stream ends with a flush to its exit watermark
    return;
  }
  if (req.method !== 'GET') return json(res, 405, { message: 'method not allowed' });
  if (life.handle(req, res)) return;
  if (url.pathname === '/metrics') {
    res.writeHead(200, { 'content-type': metrics.registry.contentType });
    return res.end(await metrics.registry.metrics());
  }
  if (url.pathname === '/debug/stats') {
    return json(res, 200, {
      ...processor.stats(),
      lag: lastLag,
      config: { windows: cfg.windows, value_field: cfg.valueField, max_keys_per_partition: cfg.maxKeysPerPartition, watermark: cfg.watermark, allowed_lateness_ms: cfg.allowedLatenessMs, timer_tick_ms: cfg.timerTickMs, late: cfg.late, emit: cfg.emit, checkpoint: cfg.checkpoint, start: cfg.start, start_at_ms: cfg.startAtMs, backfill: cfg.backfill, dedup: cfg.dedup, dedup_horizon_ms: cfg.dedupHorizonMs, dedup_max_ids: cfg.dedupMaxIds, consumer: cfg.consumer, dlq: cfg.dlq },
    });
  }
  if (url.pathname === '/debug/state') {
    if (!cfg.debugState) return json(res, 404, { message: 'state snapshots are disabled (DEBUG_STATE is not true)' });
    const q = url.searchParams;
    const rows = processor.snapshot({ tenantId: q.get('tenant') ?? undefined, type: q.get('type') ?? undefined, window: q.get('window') ?? undefined });
    return json(res, 200, { processorId: cfg.processorId, rows });
  }
  json(res, 404, { message: 'not found' });
}

const server = hardenHttpServer(
  createServer((req, res) => {
    handle(req, res).catch((e) => json(res, 500, { message: (e as Error).message }));
  }),
);
std.http.instrument(server, (req) => routeOf((req.url ?? '/').split('?')[0]), { onFinish: slowRequests(pinoLogger) });
life.check('consumer_joined', () => ({ ok: processor.ready, detail: processor.ready ? 'joined, partitions restored' : 'joining the group or restoring checkpoints' }));

life
  .onShutdown('leave_group', async () => {
    if (lagTimer) clearInterval(lagTimer);
    await processor.stop().catch((e) => logger.error(`[processor] stop: ${(e as Error).message}`));
    logger.info(`[processor] left group ${cfg.consumer.groupId} (final checkpoints taken on revoke)`);
  }, { timeoutMs: 15_000 })
  .onShutdown('close_clients', async () => {
    await late.stop().catch(() => undefined);
    await agg.stop().catch(() => undefined);
    await dlqPublisher?.disconnect().catch(() => undefined);
    await pool?.end().catch(() => undefined);
  }, { timeoutMs: 5_000 })
  .onShutdown('drain_http', () => drainHttpServer(server, 2_000), { timeoutMs: 3_000 })
  .installSignalHandlers();

async function main() {
  if (!cfg.dlq.enabled) logger.warn('SINK_DLQ_ENABLED=false: undecodable records are skipped (counted), not dead-lettered');
  if (!cfg.checkpoint.enabled) logger.warn('CHECKPOINT_ENABLED=false: state is in memory only; every assigned partition is rebuilt from PROCESSOR_START');
  if (cfg.faults.crashes.length > 0) logger.warn(`DEBUG FAULTS ARMED: ${cfg.faults.crashes.map(describeCrash).join(', ')}`);
  if (cfg.debugState) logger.warn('DEBUG_STATE=true: GET /debug/state exposes every tenant\'s window state');
  await new Promise<void>((r) => server.listen(cfg.port, '0.0.0.0', r));
  logger.info(`processor listening on :${cfg.port} pid=${process.pid} id=${cfg.processorId} group=${cfg.consumer.groupId} topic=${cfg.consumer.topic}`);
  if (dlqPublisher) await dlqPublisher.connect();
  try {
    await late.start();
  } catch (e) {
    throw new Error(`side output ${cfg.late.topic}: cannot look up schema ${cfg.late.subject} (run make schemas; is the registry up?): ${(e as Error).message}`);
  }
  try {
    await agg.start();
  } catch (e) {
    throw new Error(`aggregate output ${cfg.emit.topic}: cannot look up schema ${cfg.emit.subject} (run make schemas; is the registry up?): ${(e as Error).message}`);
  }
  await processor.start();
  life.started();
}

main().catch((e) => {
  logger.error(`[processor] startup failed: ${(e as Error).stack}`);
  process.exit(1);
});
