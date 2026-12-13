// services/sink-clickhouse (S4-F1 raw, S4-F3 late, S4-F6 agg). One consumer group per role in SINK_ROLES. Plain node:http:
//
//   GET  /healthz        process alive (packages/lifecycle: no check, no I/O)
//   GET  /readyz         joined the group, ClickHouse answers (background ping every 2 s, never in the request), no
//                        partition failing for > CH_UNHEALTHY_AFTER_MS; 503 as soon as shutdown begins
//   GET  /metrics        ep_ch_sink_* + process metrics
//   GET  /debug/stats    per role: per-partition buffers, last token, last error, counters, dedup hits, lag; config
//   GET|POST|DELETE /debug/faults   fault injector (only with DEBUG_FAULTS=true)
//
// Shutdown (SIGTERM/SIGINT, packages/lifecycle): readiness false, then the phases stop_pollers -> flush_and_leave (flush
// every buffered batch, commit, leave the group, per role) -> close_clients -> drain_http, each time-boxed, within
// SHUTDOWN_DEADLINE_MS.
import { debugLog, logger, pinoLogger } from './log.js';
import { createServer } from 'node:http';
import { Lifecycle, drainHttpServer, hardenHttpServer, loadConfigOrExit, logHeap } from '@eventpulse/lifecycle';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { createPool } from '@eventpulse/pg';
import { Ch } from '@eventpulse/clickhouse';
import { FaultConfigError, FaultInjector, describeCrash, describeError } from '@eventpulse/fault-injector';
import { DlqMetaStore, DlqPublisher } from '@eventpulse/sink-common';
import { EventSerde, RecordSerde, RegistryClient, latestSchema } from '@eventpulse/schema';
import { loadConfig } from './config.js';
import type { Role } from './config.js';
import { DedupTracker } from './dedup-tracker.js';
import { aggDecoder } from './agg/decoder.js';
import type { AggRow, AggregateRecordV1 } from './agg/decoder.js';
import { lateDecoder } from './late/decoder.js';
import type { LateRecord } from './late/decoder.js';
import { SinkMetrics } from './metrics.js';
import { AGG_POINTS, RAW_POINTS, RawSink } from './raw/raw-sink.js';
import type { SinkBinding, Writer } from './raw/raw-sink.js';
import { BatchWriter, RawBatchWriter } from './raw/writer.js';
import { routeMatcher, standardMetrics } from '@eventpulse/metrics';
import { instrumentKafkaClients } from '@eventpulse/kafka-config';
import { slowRequests } from '@eventpulse/logger';

const cfg = loadConfigOrExit('sink-clickhouse', loadConfig);
logHeap('sink-clickhouse');
const log = debugLog;
const faults = new FaultInjector(cfg.faults);
const metrics = new SinkMetrics();
const life = new Lifecycle({ service: 'sink-clickhouse', registry: metrics.registry });
// Stage 7 step 2a: ep_build_info, HTTP RED by route template, and (every Kafka client created from here on) the
// standard consumer / producer metrics (packages/metrics, packages/kafka-config instrumentKafkaClients)
const std = standardMetrics(metrics.registry, 'sink-clickhouse');
instrumentKafkaClients(metrics.registry, std.identity.service);
const routeOf = routeMatcher(["/debug/stats", "/debug/faults"]);
const ch = new Ch(cfg.clickhouse);

const pool = cfg.databaseUrl ? createPool({ url: cfg.databaseUrl, name: 'sink-clickhouse', max: 2 }) : undefined; // S6-F3: PgBouncer
pool?.on('error', (e) => logger.error('[pg idle client error]', e.message));
const registry = new RegistryClient({ url: cfg.schema.registryUrl, timeoutMs: cfg.schema.registryTimeoutMs });
const insertSettings = cfg.batch.asyncInsert ? ({ async_insert: 1, wait_for_async_insert: 1 } as const) : undefined;

interface RoleRuntime {
  sink: RawSink;
  dedup: DedupTracker;
  dlq?: DlqPublisher;
  lag: Record<string, number>;
}

/** One consumer + writer + DLQ publisher + dedup tracker per role in SINK_ROLES. */
function buildRole(role: Role): RoleRuntime {
  const binding: SinkBinding =
    role === 'raw'
      ? { role, topic: cfg.consumer.topic, groupId: cfg.consumer.groupId, table: cfg.batch.table, points: RAW_POINTS }
      : role === 'late'
        ? { role, topic: cfg.late.topic, groupId: cfg.late.groupId, table: cfg.late.table }
        : { role, topic: cfg.agg.topic, groupId: cfg.agg.groupId, table: Object.values(cfg.agg.tables).join('+'), points: AGG_POINTS };
  const dlq = cfg.dlq.enabled ? new DlqPublisher(cfg.kafka, cfg.dlq.topic, { sourceTopic: binding.topic, groupId: binding.groupId }) : undefined;
  const dlqDeps = dlq && pool ? { sink: dlq, recorder: new DlqMetaStore(pool) } : undefined;
  const dedup = new DedupTracker(ch, metrics, role, cfg.dedupPollMs);
  let writer: Writer;
  if (role === 'raw') {
    const serde = new EventSerde(registry, { subject: cfg.schema.subject, schema: latestSchema(cfg.schema.subject).parsed });
    writer = new RawBatchWriter({ ch, table: binding.table, serde, acceptJson: cfg.schema.acceptJson, valuePath: cfg.valuePath, dlq: dlqDeps, faults, insertSettings, insertDelayMs: cfg.batch.insertDelayMs, queryId: dedup.nextQueryId });
  } else if (role === 'late') {
    const serde = new RecordSerde<LateRecord>(registry, { subject: cfg.late.subject, schema: latestSchema(cfg.late.subject).parsed });
    writer = new BatchWriter({ ch, table: binding.table, decoder: lateDecoder(serde), dlq: dlqDeps, insertSettings, insertDelayMs: cfg.batch.insertDelayMs, queryId: dedup.nextQueryId });
  } else {
    const serde = new RecordSerde<AggregateRecordV1>(registry, { subject: cfg.agg.subject, schema: latestSchema(cfg.agg.subject).parsed });
    const onInserted = (table: string, rows: readonly AggRow[]) => {
      const now = Date.now();
      for (const r of rows) {
        metrics.aggRowsByKind.labels(r.kind, table).inc();
        metrics.aggVisibilityLag.labels(table).observe(Math.max(0, (now - Date.parse(`${r.max_received_at.replace(' ', 'T')}Z`)) / 1000));
      }
    };
    // `table` is only the fallback: every agg row names its own (routed per record).
    writer = new BatchWriter({ ch, table: Object.values(cfg.agg.tables)[0], decoder: aggDecoder(serde, cfg.agg.tables), dlq: dlqDeps, insertSettings, insertDelayMs: cfg.batch.insertDelayMs, queryId: dedup.nextQueryId, onInserted });
  }
  // Crash points belong to the raw (raw-sink:*) and agg (agg-sink:*) roles; the late role hits none.
  const sink = new RawSink(cfg, binding, writer, metrics, faults, log);
  return { sink, dedup, dlq, lag: {} };
}

const roles = new Map<Role, RoleRuntime>(cfg.roles.map((r) => [r, buildRole(r)]));
const runtimes = () => [...roles.values()];

let chUp = false;
async function pingClickHouse() {
  try {
    chUp = await ch.ping();
  } catch {
    chUp = false;
  }
  if (runtimes().every((r) => !r.sink.lastInsertFailureAt)) metrics.clickhouseUp.set(chUp ? 1 : 0);
}
// Readiness: the ping runs in the background (also feeds ep_ch_sink_clickhouse_up); /readyz reads the results.
life
  .check('consumer_joined', () => runtimes().every((r) => r.sink.ready))
  .check('clickhouse', async () => {
    await pingClickHouse();
    return chUp;
  }, { refreshMs: 2_000, timeoutMs: 1_500 })
  .check('inserts_healthy', () => runtimes().every((r) => !r.sink.unhealthy()));

async function pollLag() {
  for (const r of runtimes()) {
    try {
      const lag = await r.sink.lag();
      r.lag = {};
      for (const [p, n] of lag) {
        metrics.consumerLag.labels(r.sink.role, String(p)).set(n);
        r.lag[p] = n;
      }
    } catch {
      /* Kafka unreachable: keep the last values */
    }
  }
}
const lagTimer = cfg.lagPollMs > 0 ? setInterval(() => void pollLag(), cfg.lagPollMs) : undefined;

// ep_dlq_size / ep_dlq_oldest_unreplayed_age_seconds (S4-F9: consumer-sink exported them until it was retired).
const dlqStore = pool ? new DlqMetaStore(pool) : undefined;
async function pollDlqSize() {
  try {
    const s = await dlqStore!.sizes();
    metrics.dlqSize.set(s.unreplayed);
    metrics.dlqOldest.set(s.oldestAgeS ?? 0);
  } catch {
    /* Postgres unreachable: keep the last values */
  }
}
const dlqSizeTimer = dlqStore && cfg.dlqSizePollMs > 0 ? setInterval(() => void pollDlqSize(), cfg.dlqSizePollMs) : undefined;
if (dlqSizeTimer) void pollDlqSize();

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
    if ((req.url ?? '').includes('fresh=1')) for (const r of runtimes()) await r.dedup.poll();
    const byRole = Object.fromEntries(
      runtimes().map((r) => [r.sink.role, { ...r.sink.stats(), binding: r.sink.binding, dedup: { query_id_prefix: r.dedup.prefix, ...r.dedup.totals }, lag: r.lag }]),
    );
    const raw = roles.get('raw');
    return json(res, 200, {
      roles: cfg.roles,
      // S4-F9: tools/audit uses it to tell a restarted process (its counters reset) from one that ran the whole run.
      uptime_s: Math.round(process.uptime()),
      ...byRole,
      // step 1 shape (raw role), kept for its tools and tests
      dedup: raw ? { query_id_prefix: raw.dedup.prefix, ...raw.dedup.totals } : null,
      lag: raw?.lag ?? {},
      clickhouse_up: chUp,
      config: { consumer: cfg.consumer, batch: cfg.batch, late: cfg.late, agg: cfg.agg, dlq: cfg.dlq, value_field: cfg.valueField, clickhouse: { url: cfg.clickhouse.url, database: cfg.clickhouse.database, user: cfg.clickhouse.username } },
      faults: faults.describe(),
    });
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

// The HTTP server stays up to the end: probes see the 503 and /metrics can be scraped while the batches flush.
life
  .onShutdown('stop_pollers', () => {
    if (lagTimer) clearInterval(lagTimer);
    if (dlqSizeTimer) clearInterval(dlqSizeTimer);
    for (const r of runtimes()) r.dedup.stop();
  })
  .onShutdown('flush_and_leave', () =>
    Promise.all(
      runtimes().map(async (r) => {
        await r.sink.stop().catch((e) => logger.error(`[sink-clickhouse] ${r.sink.role} stop: ${(e as Error).message}`));
        logger.info(`[sink-clickhouse] ${r.sink.role}: flushed, committed, left group ${r.sink.binding.groupId}`);
      }),
    ), { timeoutMs: 15_000 })
  .onShutdown('close_clients', async () => {
    await Promise.all(runtimes().map((r) => r.dlq?.disconnect().catch(() => undefined)));
    await pool?.end().catch(() => undefined);
    await ch.close().catch(() => undefined);
  }, { timeoutMs: 3_000 })
  .onShutdown('drain_http', () => drainHttpServer(server, 2_000), { timeoutMs: 3_000 })
  .installSignalHandlers();

async function main() {
  if (cfg.faults.crashes.length > 0 || cfg.faults.errors.length > 0) {
    logger.warn(`DEBUG FAULTS ARMED: ${[...cfg.faults.crashes.map(describeCrash), ...cfg.faults.errors.map(describeError)].join(', ')}`);
  } else if (cfg.faults.enabled) logger.warn('DEBUG_FAULTS=true: faults can be armed at runtime through POST /debug/faults');
  if (!cfg.dlq.enabled) logger.warn('SINK_DLQ_ENABLED=false: a poison record blocks its partition');

  await new Promise<void>((r) => server.listen(cfg.port, '0.0.0.0', r));
  logger.info(
    `sink-clickhouse listening on :${cfg.port} pid=${process.pid} roles: ${runtimes().map((r) => `${r.sink.role} (${r.sink.binding.groupId}: ${r.sink.topic} -> ${cfg.clickhouse.database}.${r.sink.binding.table})`).join(', ')}`,
  );
  for (const r of runtimes()) {
    if (r.dlq) await r.dlq.connect();
    await r.sink.start();
    r.dedup.start();
  }
  void pollLag();
  life.started();
}

main().catch((e) => {
  logger.error(`[sink-clickhouse] startup failed: ${(e as Error).stack}`);
  process.exit(1);
});
