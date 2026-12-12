// services/partition-maint (Stage 6, step 3b, S6-F1): keeps the time partitions of the growing tables (step 3a)
// ahead of time, drops expired ones, repairs the DEFAULT partition; writes the replication heartbeat on the core
// primary (step 2a). docs/runbooks/partition-maint.md. HTTP :8110.
//
//   GET  /healthz /readyz /metrics /debug/stats      POST /debug/run (a pass now; returns its report)
//   /healthz: alive, no check (packages/lifecycle). /readyz: every database answers (background SELECT 1 every 2 s);
//   503 as soon as shutdown begins. Shutdown: readiness false -> finish_pass (the in-flight pass, then the pools)
//   -> drain_http, time-boxed.
//   POST|DELETE /debug/faults (DEBUG_FAULTS=true)

import { debugLog, logger, pinoLogger } from './log.js';
import { createServer } from 'node:http';
import { Lifecycle, drainHttpServer, hardenHttpServer, loadConfigOrExit, logHeap } from '@eventpulse/lifecycle';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { FaultConfigError, FaultInjector } from '@eventpulse/fault-injector';
import { HeartbeatWriter, lagMetricsFor } from '@eventpulse/pg';
import { loadConfig } from './config.js';
import { MaintMetrics } from './metrics.js';
import { Runner } from './runner.js';
import { routeMatcher, standardMetrics } from '@eventpulse/metrics';
import { slowRequests } from '@eventpulse/logger';

const cfg = loadConfigOrExit('partition-maint', loadConfig);
logHeap('partition-maint');
const log = debugLog;
const faults = new FaultInjector(cfg.faults);
const metrics = new MaintMetrics();
const life = new Lifecycle({ service: 'partition-maint', registry: metrics.registry });
// Stage 7 step 2a: ep_build_info, HTTP RED by route template, and (every Kafka client created from here on) the
// standard consumer / producer metrics (packages/metrics, packages/kafka-config instrumentKafkaClients)
const std = standardMetrics(metrics.registry, 'partition-maint');
const routeOf = routeMatcher(["/debug/stats", "/debug/run", "/debug/faults"]);
const runner = new Runner(cfg, metrics, faults, (l) => logger.info(l));
const core = runner.pools.get('core')!;
const heartbeat = new HeartbeatWriter(core, 'partition-maint', cfg.heartbeatIntervalMs, lagMetricsFor(metrics.registry));
for (const [id, p] of runner.pools) life.check(`postgres:${id}`, () => p.query('SELECT 1').then(() => true), { refreshMs: 2_000, timeoutMs: 1_500 });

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
    return json(res, 200, {
      now: new Date(runner.now()).toISOString(),
      fixed_now: cfg.fixedNow !== null,
      interval_ms: cfg.intervalMs,
      databases: cfg.databases.map((d) => ({ id: d.id, roles: d.roles })),
      specs: cfg.specs,
      last: runner.last,
      heartbeat: { interval_ms: cfg.heartbeatIntervalMs, last_ok_at: heartbeat.lastOkAt, last_error: heartbeat.lastError },
      faults: faults.describe(),
    });
  }
  if (req.method === 'POST' && path === '/debug/run') return json(res, 200, await runner.runOnce());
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
  .onShutdown('finish_pass', async () => {
    log('[partition-maint] finishing the pass');
    heartbeat.stop();
    await runner.stop();
  }, { timeoutMs: 15_000 })
  .onShutdown('drain_http', () => drainHttpServer(server, 2_000), { timeoutMs: 3_000 })
  .installSignalHandlers();

server.listen(cfg.port, () => {
  logger.info(`partition-maint listening on :${cfg.port} pid=${process.pid} databases=${cfg.databases.map((d) => d.id).join(',')} every ${cfg.intervalMs} ms${cfg.fixedNow !== null ? ` now=${new Date(cfg.fixedNow).toISOString()} (fixed)` : ''}`);
  heartbeat.start();
  runner.start();
  life.started();
});
