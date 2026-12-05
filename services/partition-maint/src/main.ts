// services/partition-maint (Stage 6, step 3b, S6-F1): keeps the time partitions of the growing tables (step 3a)
// ahead of time, drops expired ones, repairs the DEFAULT partition; writes the replication heartbeat on the core
// primary (step 2a). docs/runbooks/partition-maint.md. HTTP :8110.
//
//   GET  /healthz /readyz /metrics /debug/stats      POST /debug/run (a pass now; returns its report)
//   POST|DELETE /debug/faults (DEBUG_FAULTS=true)

import { createServer } from 'node:http';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { FaultConfigError, FaultInjector } from '@eventpulse/fault-injector';
import { HeartbeatWriter, lagMetricsFor } from '@eventpulse/pg';
import { loadConfig } from './config.js';
import { MaintMetrics } from './metrics.js';
import { Runner } from './runner.js';

const cfg = loadConfig();
const log = (s: string) => {
  if (cfg.logEnabled) console.log(s);
};
const faults = new FaultInjector(cfg.faults);
const metrics = new MaintMetrics();
const runner = new Runner(cfg, metrics, faults, (l) => console.log(l));
const core = runner.pools.get('core')!;
const heartbeat = new HeartbeatWriter(core, 'partition-maint', cfg.heartbeatIntervalMs, lagMetricsFor(metrics.registry));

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
    const checks: Record<string, boolean> = {};
    for (const [id, p] of runner.pools) {
      checks[id] = await p.query('SELECT 1').then(() => true, () => false);
    }
    const ok = Object.values(checks).every(Boolean);
    return json(res, ok ? 200 : 503, { status: ok ? 'ready' : 'not_ready', checks });
  }
  if (req.method === 'GET' && path === '/metrics') {
    res.writeHead(200, { 'content-type': 'text/plain; version=0.0.4' });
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

const server = createServer((req, res) => {
  handle(req, res).catch((e) => json(res, 500, { message: (e as Error).message }));
});

let stopping = false;
async function shutdown(signal: string) {
  if (stopping) return;
  stopping = true;
  log(`[partition-maint] ${signal}: finishing the pass`);
  server.close();
  heartbeat.stop();
  await runner.stop();
  process.exit(0);
}
process.on('SIGTERM', () => void shutdown('SIGTERM'));
process.on('SIGINT', () => void shutdown('SIGINT'));

server.listen(cfg.port, () => {
  console.log(`partition-maint listening on :${cfg.port} pid=${process.pid} databases=${cfg.databases.map((d) => d.id).join(',')} every ${cfg.intervalMs} ms${cfg.fixedNow !== null ? ` now=${new Date(cfg.fixedNow).toISOString()} (fixed)` : ''}`);
  heartbeat.start();
  runner.start();
});
