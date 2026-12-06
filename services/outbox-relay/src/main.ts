// services/outbox-relay (S3-F4): a small process around packages/outbox PollingRelay. Plain node:http (no Nest):
// four read-only endpoints and one debug one do not need a framework.
//
//   GET  /healthz        process alive (packages/lifecycle: no check, no I/O)
//   GET  /readyz         Postgres answers (background SELECT 1 every 2 s) and the producer is connected (a standby is
//                        ready too: it can take over); 503 as soon as shutdown begins
//   GET  /metrics        ep_outbox_* + process metrics
//   GET  /debug/stats    relay counters, leader, backlog, config, faults
//   GET|POST|DELETE /debug/faults   fault injector (only with DEBUG_FAULTS=true)
//
// Shutdown (SIGTERM/SIGINT, packages/lifecycle): readiness false, then stop_relays (stop polling, finish the in-flight
// batch, release the advisory lock: a standby takes over at once) -> close_clients -> drain_http, time-boxed.
//
// S6-F5 (step 5c): one PollingRelay per database (sources.ts): the directory and every shard of the map, each with its
// own leader lock on that database; RELAY_SOURCES=single relays DATABASE_URL only.
import { debugLog, logger, pinoLogger } from './log.js';
import { createServer } from 'node:http';
import { Lifecycle, drainHttpServer, hardenHttpServer, loadConfigOrExit, logHeap } from '@eventpulse/lifecycle';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { PgPoolMetrics, createPool } from '@eventpulse/pg';
import { openDirectory } from '@eventpulse/shard-router';
import { FaultConfigError, FaultInjector } from '@eventpulse/fault-injector';
import { createKafka } from '@eventpulse/kafka-config';
import type { RelayProducer } from '@eventpulse/outbox';
import { backoffMs } from '@eventpulse/retry';
import { loadConfig } from './config.js';
import { RelayMetrics } from './metrics.js';
import { RelaySources, specsFromMap } from './sources.js';
import { routeMatcher, standardMetrics } from '@eventpulse/metrics';
import { instrumentKafkaClients } from '@eventpulse/kafka-config';
import { slowRequests } from '@eventpulse/logger';

const cfg = loadConfigOrExit('outbox-relay', loadConfig);
logHeap('outbox-relay');
const log = debugLog;
const faults = new FaultInjector(cfg.faults);
const metrics = new RelayMetrics();
const life = new Lifecycle({ service: 'outbox-relay', registry: metrics.registry });
// Stage 7 step 2a: ep_build_info, HTTP RED by route template, and (every Kafka client created from here on) the
// standard consumer / producer metrics (packages/metrics, packages/kafka-config instrumentKafkaClients)
const std = standardMetrics(metrics.registry, 'outbox-relay');
instrumentKafkaClients(metrics.registry, std.identity.service);
const routeOf = routeMatcher(["/debug/stats", "/debug/faults"]);
// S6-F3: request traffic through PgBouncer (transaction pool); the leader lock and LISTEN need a session.
const pgMetrics = new PgPoolMetrics(metrics.registry);
// readiness: the process's own database answers (the core one, or the directory in directory mode)
const pool = pgMetrics.track('outbox-relay', createPool({ url: cfg.directoryUrl ?? cfg.databaseUrl, name: 'outbox-relay', max: 1 }));

const kafkaProducer = createKafka(cfg.kafka).producer({
  kafkaJS: { acks: -1, idempotent: true, allowAutoTopicCreation: false },
  'linger.ms': 5,
  'message.timeout.ms': cfg.sendTimeoutMs,
} as any);
let producerConnected = false;
const producer: RelayProducer = {
  async send(topic, messages) {
    await kafkaProducer.send({ topic, messages: messages as any });
  },
};

const sources = new RelaySources({ producer, options: cfg.relay, faults, metrics, pgMetrics, log: (l) => logger.error(l) });
const directory = cfg.directoryUrl ? openDirectory({ url: cfg.directoryUrl, name: 'outbox-relay', max: 1 }) : null;
let mapEpoch = -1;
let mapError: string | null = null;
/** directory mode: re-read the map when its epoch moved; add / remove sources. Single mode: DATABASE_URL. */
async function followMap(): Promise<void> {
  if (!directory) {
    if (sources.sources.size === 0) await sources.reconcile([{ db: 'core', url: cfg.databaseUrl, sessionUrl: cfg.databaseUrlSession }]);
    return;
  }
  try {
    const epoch = await directory.epoch();
    if (epoch === mapEpoch) return;
    const shards = await directory.shards();
    await sources.reconcile(specsFromMap(cfg.directoryUrl!, shards, cfg.databaseUrl));
    if (mapEpoch !== -1) log(`[relay] shard map epoch ${mapEpoch} -> ${epoch}: relaying ${[...sources.sources.keys()].join(', ')}`);
    mapEpoch = epoch;
    mapError = null;
  } catch (e) {
    const msg = (e as Error).message;
    if (msg !== mapError) logger.error(`[relay] shard map not read (${msg}); relaying ${[...sources.sources.keys()].join(', ') || 'nothing yet'}`);
    mapError = msg;
  }
}
const mapTimer = setInterval(() => void followMap(), cfg.shardMapPollMs);
const pollBacklog = () => sources.pollBacklogs();
const gaugeTimer = setInterval(() => void pollBacklog(), cfg.gaugePollMs);

life
  .check('postgres', () => pool.query('SELECT 1').then(() => true), { refreshMs: 2_000, timeoutMs: 1_500 })
  .check('kafka_producer', () => producerConnected || !cfg.enabled);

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
    await pollBacklog();
    const per = Object.fromEntries([...sources.sources.values()].map((x) => [x.db, { relay: x.relay.stats, is_leader: x.relay.isLeader, backlog: x.backlog }]));
    const all = [...sources.sources.values()];
    // the Stage 3-5 top-level fields, summed over the sources (tests and scripts/lag.sh read them)
    const relay = { mode: cfg.relay.mode, leader: all.some((x) => x.relay.isLeader), cycles: 0, published: 0, republished: 0, failedCycles: 0, consecutiveFailures: 0, lastError: null as string | null, retentionDeleted: 0 };
    for (const x of all) {
      relay.cycles += x.relay.stats.cycles;
      relay.published += x.relay.stats.published;
      relay.republished += x.relay.stats.republished;
      relay.failedCycles += x.relay.stats.failedCycles;
      relay.consecutiveFailures = Math.max(relay.consecutiveFailures, x.relay.stats.consecutiveFailures);
      relay.lastError = relay.lastError ?? x.relay.stats.lastError;
      relay.retentionDeleted += x.relay.stats.retentionDeleted;
    }
    const backlog = { unpublished: all.reduce((n, x) => n + (x.backlog?.unpublished ?? 0), 0), oldestAgeS: all.reduce<number | null>((m, x) => (x.backlog?.oldestAgeS == null ? m : Math.max(m ?? 0, x.backlog.oldestAgeS)), null) };
    return json(res, 200, { enabled: cfg.enabled, relay, is_leader: relay.leader, backlog, sources: per, shard_map: directory ? { epoch: mapEpoch, error: mapError } : null, config: { relay: cfg.relay, brokers: cfg.kafka.brokers, send_timeout_ms: cfg.sendTimeoutMs, sources: directory ? 'directory' : 'single' }, faults: faults.describe() });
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

async function connectProducer() {
  for (let attempt = 1; !life.draining; attempt++) {
    try {
      await kafkaProducer.connect();
      producerConnected = true;
      return;
    } catch (e) {
      logger.error(`[relay] Kafka producer connect failed (attempt ${attempt}): ${(e as Error).message}`);
      await new Promise((r) => setTimeout(r, backoffMs(attempt, 500, 10_000)));
    }
  }
}

life
  .onShutdown('stop_relays', async () => {
    clearInterval(gaugeTimer);
    clearInterval(mapTimer);
    await sources.stop(); // the in-flight batch, then every leader lock released
  }, { timeoutMs: 15_000 })
  .onShutdown('close_clients', async () => {
    if (producerConnected) await kafkaProducer.disconnect().catch(() => undefined);
    await pool.end().catch(() => undefined);
    await directory?.o.pool.end().catch(() => undefined);
  }, { timeoutMs: 5_000 })
  .onShutdown('drain_http', () => drainHttpServer(server, 2_000), { timeoutMs: 3_000 })
  .installSignalHandlers();

server.listen(cfg.port, '0.0.0.0', () => {
  life.started(); // leader or standby: both ready (the checks decide)
  logger.info(`outbox-relay listening on :${cfg.port} pid=${process.pid} mode=${cfg.relay.mode} enabled=${cfg.enabled} topics=${cfg.relay.topics.join(',') || '(all)'} sources=${directory ? 'directory + every shard' : 'DATABASE_URL'}`);
});
void followMap().then(() => pollBacklog());
if (cfg.enabled) {
  void connectProducer().then(async () => {
    if (life.draining) return;
    await followMap();
    sources.start();
    log(`[relay] started: ${[...sources.sources.keys()].join(', ')}`);
  });
}
