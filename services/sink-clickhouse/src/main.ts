// services/sink-clickhouse (S4-F1). Plain node:http like outbox-relay:
//
//   GET  /healthz        process alive
//   GET  /readyz         joined the group, ClickHouse answers, no partition failing for > CH_UNHEALTHY_AFTER_MS
//   GET  /metrics        ep_ch_sink_* + process metrics
//   GET  /debug/stats    per-partition buffers, last token, last error, counters, config
//   GET|POST|DELETE /debug/faults   fault injector (only with DEBUG_FAULTS=true)
//
// Shutdown (SIGTERM/SIGINT): stop the flush timer, flush every buffered batch and commit, leave the group.
import { createServer } from 'node:http';
import type { IncomingMessage, ServerResponse } from 'node:http';
import pg from 'pg';
import { Ch } from '@eventpulse/clickhouse';
import { FaultConfigError, FaultInjector, describeCrash, describeError } from '@eventpulse/fault-injector';
import { DlqMetaStore, DlqPublisher } from '@eventpulse/sink-common';
import { EventSerde, RegistryClient, latestSchema } from '@eventpulse/schema';
import { loadConfig } from './config.js';
import { DedupTracker } from './dedup-tracker.js';
import { SinkMetrics } from './metrics.js';
import { RawSink } from './raw/raw-sink.js';
import { RawBatchWriter } from './raw/writer.js';

const cfg = loadConfig();
const log = (s: string) => {
  if (cfg.logEnabled) console.log(s);
};
const faults = new FaultInjector(cfg.faults);
const metrics = new SinkMetrics();
const ch = new Ch(cfg.clickhouse);

const pool = cfg.databaseUrl ? new pg.Pool({ connectionString: cfg.databaseUrl, max: 2, connectionTimeoutMillis: 3_000, idleTimeoutMillis: 30_000, application_name: 'sink-clickhouse' }) : undefined;
pool?.on('error', (e) => console.error('[pg idle client error]', e.message));
const dlqPublisher = cfg.dlq.enabled ? new DlqPublisher(cfg.kafka, cfg.dlq.topic, { sourceTopic: cfg.consumer.topic, groupId: cfg.consumer.groupId }) : undefined;

const reader = latestSchema(cfg.schema.subject);
const serde = new EventSerde(new RegistryClient({ url: cfg.schema.registryUrl, timeoutMs: cfg.schema.registryTimeoutMs }), { subject: cfg.schema.subject, schema: reader.parsed });

const dedup = new DedupTracker(ch, metrics, 'raw', cfg.dedupPollMs);
const writer = new RawBatchWriter({
  ch,
  table: cfg.batch.table,
  serde,
  acceptJson: cfg.schema.acceptJson,
  valuePath: cfg.valuePath,
  dlq: dlqPublisher && pool ? { sink: dlqPublisher, recorder: new DlqMetaStore(pool) } : undefined,
  faults,
  insertSettings: cfg.batch.asyncInsert ? { async_insert: 1, wait_for_async_insert: 1 } : undefined,
  insertDelayMs: cfg.batch.insertDelayMs,
  queryId: dedup.nextQueryId,
});
const raw = new RawSink(cfg, writer, metrics, faults, log);

let chUp = false;
async function pingClickHouse() {
  try {
    chUp = await ch.ping();
  } catch {
    chUp = false;
  }
  if (!raw.lastInsertFailureAt) metrics.clickhouseUp.set(chUp ? 1 : 0);
}
const pingTimer = setInterval(() => void pingClickHouse(), 5_000);

let lastLag: Record<string, number> = {};
async function pollLag() {
  try {
    const lag = await raw.lag();
    lastLag = {};
    for (const [p, n] of lag) {
      metrics.consumerLag.labels('raw', String(p)).set(n);
      lastLag[p] = n;
    }
  } catch {
    /* Kafka unreachable: keep the last values */
  }
}
const lagTimer = cfg.lagPollMs > 0 ? setInterval(() => void pollLag(), cfg.lagPollMs) : undefined;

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
    await pingClickHouse();
    const checks = { consumer_joined: raw.ready, clickhouse: chUp, inserts_healthy: !raw.unhealthy() };
    const ok = Object.values(checks).every(Boolean);
    return json(res, ok ? 200 : 503, { status: ok ? 'ready' : 'not_ready', checks });
  }
  if (req.method === 'GET' && path === '/metrics') {
    res.writeHead(200, { 'content-type': 'text/plain; version=0.0.4' });
    return res.end(await metrics.registry.metrics());
  }
  if (req.method === 'GET' && path === '/debug/stats') {
    if ((req.url ?? '').includes('fresh=1')) await dedup.poll();
    return json(res, 200, {
      roles: cfg.roles,
      raw: raw.stats(),
      dedup: { query_id_prefix: dedup.prefix, ...dedup.totals },
      lag: lastLag,
      clickhouse_up: chUp,
      config: { consumer: cfg.consumer, batch: cfg.batch, dlq: cfg.dlq, value_field: cfg.valueField, clickhouse: { url: cfg.clickhouse.url, database: cfg.clickhouse.database, user: cfg.clickhouse.username } },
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

const server = createServer((req, res) => {
  handle(req, res).catch((e) => json(res, 500, { message: (e as Error).message }));
});

let stopping = false;
async function shutdown(signal: string) {
  if (stopping) return;
  stopping = true;
  console.log(`[sink-clickhouse] ${signal}: flushing buffered batches`);
  clearInterval(pingTimer);
  if (lagTimer) clearInterval(lagTimer);
  dedup.stop();
  server.close();
  await raw.stop().catch((e) => console.error(`[sink-clickhouse] stop: ${(e as Error).message}`));
  await dlqPublisher?.disconnect().catch(() => undefined);
  await pool?.end().catch(() => undefined);
  await ch.close().catch(() => undefined);
  process.exit(0);
}
process.on('SIGTERM', () => void shutdown('SIGTERM'));
process.on('SIGINT', () => void shutdown('SIGINT'));

async function main() {
  if (cfg.faults.crashes.length > 0 || cfg.faults.errors.length > 0) {
    console.warn(`DEBUG FAULTS ARMED: ${[...cfg.faults.crashes.map(describeCrash), ...cfg.faults.errors.map(describeError)].join(', ')}`);
  } else if (cfg.faults.enabled) console.warn('DEBUG_FAULTS=true: faults can be armed at runtime through POST /debug/faults');
  if (!cfg.dlq.enabled) console.warn('SINK_DLQ_ENABLED=false: a poison record blocks its partition');

  await new Promise<void>((r) => server.listen(cfg.port, '0.0.0.0', r));
  console.log(`sink-clickhouse listening on :${cfg.port} pid=${process.pid} roles=${cfg.roles.join(',')} group=${cfg.consumer.groupId} topic=${cfg.consumer.topic} table=${cfg.clickhouse.database}.${cfg.batch.table}`);
  await pingClickHouse();
  if (dlqPublisher) await dlqPublisher.connect();
  await raw.start();
  dedup.start();
  void pollLag();
}

main().catch((e) => {
  console.error(`[sink-clickhouse] startup failed: ${(e as Error).stack}`);
  process.exit(1);
});
