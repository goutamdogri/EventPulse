// services/processor (S4-F2 windows, S4-F3 watermarks + side output, S4-F4/F6 emission, S4-F5 checkpoints). node:http:
//
//   GET /healthz       process alive
//   GET /readyz        joined the consumer group and every assigned partition restored (checkpoints)
//   GET /metrics       ep_processor_* + process metrics
//   GET /debug/stats   per-partition state size, events, position, dead letters
//   GET /debug/state   ?tenant=&type=&window=  read-only snapshot of the window state (only with DEBUG_STATE=true:
//                      it can be large, and it exposes every tenant's numbers)
//   GET|POST /debug/faults  ?faults=<point>[@N][,...]  show / re-arm the crash points at runtime (DEBUG_FAULTS=true; W2
//                      arms a crash at a chosen moment: hit counters restart from 0, so @1 = the next hit). POST with no
//                      faults disarms
//   POST /debug/flush  ?watermark=inf|<ms>  advance every window to the watermark, emit and publish (DEBUG_FLUSH=true;
//                      end of input in tests and backfills)
//
// Shutdown (SIGTERM/SIGINT): leave the group; the revoke takes a final checkpoint of every partition (bounded by
// REVOKE_CHECKPOINT_TIMEOUT_MS). A fatal error (corrupt checkpoint, refused config change) exits with code 1.
import { createServer } from 'node:http';
import type { IncomingMessage, ServerResponse } from 'node:http';
import pg from 'pg';
import { EventSerde, RegistryClient, latestSchema } from '@eventpulse/schema';
import { DlqMetaStore, DlqPublisher } from '@eventpulse/sink-common';
import { loadConfig } from './config.js';
import { FaultInjector, describeCrash } from '@eventpulse/fault-injector';
import { CheckpointStore } from './checkpoint/store.js';
import { ProcessorMetrics } from './metrics.js';
import { Processor } from './processor.js';
import { LatePublisher } from './side-output.js';
import { AggregatePublisher } from './emit.js';

const cfg = loadConfig();
const log = (s: string) => {
  if (cfg.logEnabled) console.log(s);
};
const metrics = new ProcessorMetrics();
const pool = cfg.databaseUrl ? new pg.Pool({ connectionString: cfg.databaseUrl, max: 4, connectionTimeoutMillis: 3_000, idleTimeoutMillis: 30_000, application_name: `processor:${cfg.processorId}`.slice(0, 63) }) : undefined;
pool?.on('error', (e) => console.error('[pg idle client error]', e.message));
const dlqPublisher = cfg.dlq.enabled ? new DlqPublisher(cfg.kafka, cfg.dlq.topic, { sourceTopic: cfg.consumer.topic, groupId: cfg.consumer.groupId }) : undefined;
const reader = latestSchema(cfg.schema.subject);
const serde = new EventSerde(new RegistryClient({ url: cfg.schema.registryUrl, timeoutMs: cfg.schema.registryTimeoutMs }), { subject: cfg.schema.subject, schema: reader.parsed });
const late = new LatePublisher(cfg.kafka, cfg.late.topic, cfg.late.subject, cfg.schema.registryUrl, cfg.schema.registryTimeoutMs);
const agg = new AggregatePublisher(cfg.kafka, cfg.emit.topic, cfg.emit.subject, cfg.schema.registryUrl, cfg.schema.registryTimeoutMs, cfg.processorId, cfg.emit.sendTimeoutMs);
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
  if (url.pathname === '/debug/faults') {
    if (!cfg.faults.enabled) return json(res, 404, { message: 'fault injection is disabled (DEBUG_FAULTS is not true)' });
    if (req.method === 'POST') {
      const spec = url.searchParams.get('faults') ?? '';
      try {
        if (spec) faults.arm({ faults: spec });
        else faults.disarm();
      } catch (e) {
        return json(res, 400, { message: (e as Error).message });
      }
      console.warn(spec ? `DEBUG FAULTS ARMED at runtime: ${spec}` : 'DEBUG FAULTS disarmed at runtime');
    } else if (req.method !== 'GET') return json(res, 405, { message: 'GET or POST /debug/faults?faults=<point>[@N][,...]' });
    return json(res, 200, faults.describe());
  }
  if (req.method !== 'GET') return json(res, 405, { message: 'method not allowed' });
  if (url.pathname === '/healthz') return json(res, 200, { status: 'ok' });
  if (url.pathname === '/readyz') return json(res, processor.ready ? 200 : 503, { status: processor.ready ? 'ready' : 'not_ready', checks: { consumer_joined: processor.ready } });
  if (url.pathname === '/metrics') {
    res.writeHead(200, { 'content-type': 'text/plain; version=0.0.4' });
    return res.end(await metrics.registry.metrics());
  }
  if (url.pathname === '/debug/stats') {
    return json(res, 200, {
      ...processor.stats(),
      lag: lastLag,
      config: { windows: cfg.windows, value_field: cfg.valueField, max_keys_per_partition: cfg.maxKeysPerPartition, watermark: cfg.watermark, allowed_lateness_ms: cfg.allowedLatenessMs, timer_tick_ms: cfg.timerTickMs, late: cfg.late, emit: cfg.emit, checkpoint: cfg.checkpoint, start: cfg.start, start_at_ms: cfg.startAtMs, backfill: cfg.backfill, dedup: cfg.dedup, consumer: cfg.consumer, dlq: cfg.dlq },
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

const server = createServer((req, res) => {
  handle(req, res).catch((e) => json(res, 500, { message: (e as Error).message }));
});

let stopping = false;
async function shutdown(signal: string, code = 0) {
  if (stopping) return;
  stopping = true;
  console.log(`[processor] ${signal}: leaving the group`);
  if (lagTimer) clearInterval(lagTimer);
  server.close();
  await processor.stop().catch((e) => console.error(`[processor] stop: ${(e as Error).message}`));
  await late.stop().catch(() => undefined);
  await agg.stop().catch(() => undefined);
  await dlqPublisher?.disconnect().catch(() => undefined);
  await pool?.end().catch(() => undefined);
  process.exit(code);
}
process.on('SIGTERM', () => void shutdown('SIGTERM'));
process.on('SIGINT', () => void shutdown('SIGINT'));

async function main() {
  if (!cfg.dlq.enabled) console.warn('SINK_DLQ_ENABLED=false: undecodable records are skipped (counted), not dead-lettered');
  if (!cfg.checkpoint.enabled) console.warn('CHECKPOINT_ENABLED=false: state is in memory only; every assigned partition is rebuilt from PROCESSOR_START');
  if (cfg.faults.crashes.length > 0) console.warn(`DEBUG FAULTS ARMED: ${cfg.faults.crashes.map(describeCrash).join(', ')}`);
  if (cfg.debugState) console.warn('DEBUG_STATE=true: GET /debug/state exposes every tenant\'s window state');
  await new Promise<void>((r) => server.listen(cfg.port, '0.0.0.0', r));
  console.log(`processor listening on :${cfg.port} pid=${process.pid} id=${cfg.processorId} group=${cfg.consumer.groupId} topic=${cfg.consumer.topic}`);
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
}

main().catch((e) => {
  console.error(`[processor] startup failed: ${(e as Error).stack}`);
  process.exit(1);
});
