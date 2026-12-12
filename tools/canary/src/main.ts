// tools/canary entry (Stage 7 steps 4a / 4b): MODE=canary or MODE=deadman (src/config.ts). HTTP on PORT:
//   GET /healthz /readyz (packages/lifecycle)   GET /metrics   GET /debug/stats
//   POST /heartbeat (deadman): Alertmanager's webhook for the Watchdog alert
import { createServer } from 'node:http';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { Lifecycle, drainHttpServer, hardenHttpServer, loadConfigOrExit } from '@eventpulse/lifecycle';
import { createLogger } from '@eventpulse/logger';
import { newRegistry, routeMatcher, standardMetrics } from '@eventpulse/metrics';
import { collectDefaultMetrics } from '@prometheus-io/client';
import { Canary, canaryMetrics, clickhouseLookup, ingestSend } from './canary.ts';
import { loadConfig } from './config.ts';
import { Deadman, deadmanMetrics } from './deadman.ts';
import type { DeadmanEvent } from './deadman.ts';

const cfg = loadConfigOrExit('canary', loadConfig);
const service = process.env.SERVICE_NAME || (cfg.mode === 'deadman' ? 'deadman' : 'canary');
const logger = createLogger({ service });
const registry = newRegistry();
collectDefaultMetrics({ register: registry });
const std = standardMetrics(registry, service);
const life = new Lifecycle({ service, registry });
const routeOf = routeMatcher(['/heartbeat', '/debug/stats']);
const timers: NodeJS.Timeout[] = [];

function json(res: ServerResponse, status: number, body: unknown) {
  res.writeHead(status, { 'content-type': 'application/json' });
  res.end(JSON.stringify(body));
}

let stats: () => unknown = () => ({});
let heartbeat: ((req: IncomingMessage) => Promise<void>) | null = null;

if (cfg.mode === 'canary') {
  const c = cfg.canary;
  const canary = new Canary({
    send: ingestSend({ url: c.ingestUrl, apiKey: c.apiKey }),
    lookup: clickhouseLookup({ ...c.clickhouse, tenant: c.tenant }),
    now: Date.now,
    metrics: canaryMetrics([registry]),
    graceMs: c.graceMs,
    maxPending: c.maxPending,
    onLost: (id, at) => logger.error({ event_id: id, acked_at: new Date(at).toISOString(), grace_ms: c.graceMs }, 'canary: an ACKNOWLEDGED event is not in ClickHouse after the grace period (AcknowledgedEventLost)'),
  });
  let running = false;
  const round = async () => {
    if (running) return; // one round at a time: a slow ingest delays the next send, never piles them up
    running = true;
    try {
      await canary.sendOne();
      await canary.verify();
    } catch (e) {
      logger.warn({ err: e }, 'canary round failed');
    } finally {
      running = false;
    }
  };
  timers.push(setInterval(round, c.intervalMs));
  stats = () => ({ mode: 'canary', ingest: c.ingestUrl, tenant: c.tenant, interval_ms: c.intervalMs, grace_ms: c.graceMs, pending: canary.pending.size });
  life.onShutdown('stop_rounds', () => timers.forEach(clearInterval), { timeoutMs: 1_000 });
} else {
  const d = cfg.deadman;
  const dmm = deadmanMetrics([registry]);
  const dm = new Deadman({ silenceMs: d.silenceMs, now: Date.now, startedAt: Date.now(), metrics: dmm });
  const notify = async (ev: DeadmanEvent) => {
    if (ev.kind === 'alarm') logger.error({ silent_for_s: Math.round(ev.silentForMs / 1000), last_heartbeat: ev.lastBeatAt ? new Date(ev.lastBeatAt).toISOString() : null }, 'DEADMAN: no Watchdog heartbeat from Alertmanager: the alerting pipeline is down (no page can reach anyone)');
    else logger.info({ silent_for_s: Math.round(ev.silentForMs / 1000) }, 'deadman: Watchdog heartbeats are back');
    if (!d.alertUrl) return;
    const body = { status: ev.kind === 'alarm' ? 'firing' : 'resolved', alertname: 'AlertingPipelineDown', severity: 'page', source: 'deadman', silent_for_s: Math.round(ev.silentForMs / 1000), at: new Date().toISOString() };
    try {
      const r = await fetch(d.alertUrl, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body), signal: AbortSignal.timeout(5_000) });
      dmm.notifications.labels(ev.kind, r.ok ? 'ok' : `http_${r.status}`).inc();
    } catch (e) {
      dmm.notifications.labels(ev.kind, 'error').inc();
      logger.error({ err: e, url: d.alertUrl }, 'deadman: could not deliver the notification');
    }
  };
  heartbeat = async (req) => {
    for await (const _ of req) void _; // the Alertmanager payload itself does not matter: its arrival does
    const ev = dm.beat();
    if (ev) await notify(ev);
  };
  timers.push(setInterval(() => { const ev = dm.check(); if (ev) void notify(ev); }, d.checkMs));
  stats = () => ({ mode: 'deadman', silence_ms: d.silenceMs, alert_url: d.alertUrl || null, ...dm.state });
  life.onShutdown('stop_checks', () => timers.forEach(clearInterval), { timeoutMs: 1_000 });
}

async function handle(req: IncomingMessage, res: ServerResponse) {
  const path = (req.url ?? '/').split('?')[0];
  if (life.handle(req, res)) return;
  if (req.method === 'GET' && path === '/metrics') {
    res.writeHead(200, { 'content-type': registry.contentType });
    return res.end(await registry.metrics());
  }
  if (req.method === 'GET' && path === '/debug/stats') return json(res, 200, stats());
  if (req.method === 'POST' && path === '/heartbeat' && heartbeat) {
    await heartbeat(req);
    return json(res, 200, { ok: true });
  }
  json(res, 404, { message: 'not found' });
}

const server = hardenHttpServer(createServer((req, res) => void handle(req, res).catch((e) => json(res, 500, { message: (e as Error).message }))));
std.http.instrument(server, (req) => routeOf((req.url ?? '/').split('?')[0]));
life.onShutdown('drain_http', () => drainHttpServer(server, 2_000), { timeoutMs: 3_000 }).installSignalHandlers();
server.listen(cfg.port, () => {
  logger.info(`${service} (MODE=${cfg.mode}) listening on :${cfg.port}`);
  life.started();
});
