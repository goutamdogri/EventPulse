// The gateway process without its signal handlers (main.ts adds them), so tests can start and stop it in-process.
//
//   GET /healthz             200 while the process runs (liveness never depends on dependencies)
//   GET /readyz              200 when every readiness check passes and the instance is not draining, else 503
//   GET /metrics             Prometheus text
//   GET /debug/stats         instance, uptime, readiness, sessions, memory (no tenant data)
//   GET /v1/realtime/ws      WebSocket upgrade, ?ticket=  (step 1: handshake, frames, limits; step 2: data)
//   GET /v1/realtime/sse     Server-Sent Events, ?ticket=&subs=  (same; subscriptions fixed by the URL)
//
// Data path (step 2): the source (aggregates.out, every partition) -> SeriesStore -> SubscriptionIndex -> Scheduler ->
// Session.send -> Transport. Readiness `warmup` waits for the source's start replay.
//   (later steps)            /v1/realtime/status
//
// Sessions (step 1): a heartbeat sweep (every GW_HEARTBEAT_MS) pings WS clients and terminates one silent for 2
// heartbeats, writes an SSE comment, and closes a session older than GW_MAX_SESSION_AGE_MS with error reauth + 4012.
//
// Shutdown (cloud-readiness rule 5): readiness 503 at once, stop accepting connections, close what is idle, and exit
// within GW_SHUTDOWN_TIMEOUT_MS whatever is still open. Step 8 adds the goaway frames and the spread-out closes.

import { createServer } from 'node:http';
import type { IncomingMessage, Server, ServerResponse } from 'node:http';
import type { Duplex } from 'node:stream';
import type { AddressInfo } from 'node:net';
import { randomBytes } from 'node:crypto';
import type { WebSocketServer } from 'ws';
import { CloseCode, MAX_TYPES_PER_SUB, PATH_SSE, PATH_WS, PROTOCOL_VERSION, parseClientFrame } from '@eventpulse/realtime-protocol';
import type { HelloFrame, SubscribeFrame } from '@eventpulse/realtime-protocol';
import { Handshake } from './auth/handshake.js';
import type { Admission } from './auth/handshake.js';
import type { ReplayGuard } from './auth/replay-guard.js';
import type { Revocation } from './auth/revocation.js';
import type { GatewayConfig } from './config.js';
import { FrameHandler } from './core/frames.js';
import { SessionRegistry } from './core/registry.js';
import { Session } from './core/session.js';
import { SubscriptionIndex } from './core/subscriptions.js';
import { SeriesStore } from './state/series-store.js';
import type { Logger } from './log.js';
import { Backpressure } from './core/backpressure.js';
import type { SlowReason } from './core/backpressure.js';
import { GatewayMetrics } from './metrics.js';
import { Readiness } from './readiness.js';
import { SseTransport } from './transport/sse.js';
import { WsTransport, createWsServer, peerIp, refuseUpgrade } from './transport/ws.js';

/** The longest `subs` query parameter accepted on SSE (20 subscriptions of 50 types fit). */
export const MAX_SSE_SUBS_CHARS = 64 * 1024;

/** The data source (aggregates.out in production; none in unit tests, which feed the store directly). */
export interface DataSource {
  readonly warmedUp: boolean;
  start(): Promise<void>;
  stop(): Promise<void>;
  stats(): unknown;
}

export interface GatewayDeps {
  source?: (store: SeriesStore, metrics: GatewayMetrics) => DataSource;
  /** Or a factory, given the gateway's metrics (so a Redis client can put ep_redis_* on the same registry). */
  replay: ReplayGuard | ((m: GatewayMetrics) => ReplayGuard);
  now?: () => number;
}

export class Gateway {
  readonly metrics: GatewayMetrics;
  readonly readiness = new Readiness();
  /** Random id of this process run: a resume is only possible on the same boot (step 5). */
  readonly boot = randomBytes(6).toString('hex');
  readonly startedAt = Date.now();
  readonly sessions: SessionRegistry;
  readonly handshake: Handshake;
  readonly store: SeriesStore;
  readonly index: SubscriptionIndex;
  readonly backpressure: Backpressure;
  readonly source: DataSource | null;
  private readonly frames: FrameHandler;
  private readonly server: Server;
  private readonly wss: WebSocketServer;
  private readonly replay: ReplayGuard;
  private readonly now: () => number;
  private sweepTimer?: NodeJS.Timeout;
  private stopping: Promise<void> | null = null;

  constructor(
    readonly cfg: GatewayConfig,
    readonly log: Logger,
    deps: GatewayDeps,
  ) {
    this.now = deps.now ?? Date.now;
    this.metrics = new GatewayMetrics(cfg.instanceId, cfg.tenantLabelMax);
    this.replay = typeof deps.replay === 'function' ? deps.replay(this.metrics) : deps.replay;
    this.sessions = new SessionRegistry(this.metrics);
    this.handshake = new Handshake(cfg, this.replay, this.sessions, () => this.draining, this.now);
    this.store = new SeriesStore(cfg.windowSpecs, cfg.source.maxTypesPerTenant, this.now);
    const m = this.metrics;
    this.index = new SubscriptionIndex(this.store, {
      rateHz: cfg.rateHz,
      tickMs: cfg.tickMs,
      now: this.now,
      hooks: {
        onIn: () => m.updatesIn.inc(),
        onConflated: () => m.conflated.inc(),
        onSent: (cells, since, delay) => {
          m.updatesSent.inc();
          m.cellsSent.inc(cells);
          m.sendDelay.observe(delay / 1000);
          if (since !== null) m.subSendInterval.observe(since / 1000);
        },
        onTick: (ms, overrun) => {
          m.tickSeconds.observe(ms / 1000);
          if (overrun) m.tickOverruns.inc();
        },
      },
    }, {
      onSnapshot: (x) => {
        this.metrics.snapshotCells.observe(x.cells);
        this.metrics.snapshotSeconds.observe(x.ms / 1000);
      },
    });
    this.backpressure = new Backpressure(cfg.backpressure, {
      now: this.now,
      sessions: () => this.sessions.all(),
      subsOf: (s) => this.index.subsOf(s),
      resume: (s) => this.index.resume(s),
      slow: (s, reason) => this.slowClose(s, reason),
      hooks: {
        onPaused: () => m.pauses.inc(),
        onOverflow: () => m.pendingOverflow.inc(),
        onSample: (x) => {
          m.totalBuffered.set(x.total);
          m.pausedConnections.set(x.paused);
          m.pendingCells.set(x.pendingCells);
          for (const b of x.perConnection) m.connBuffered.observe(b);
        },
      },
    });
    this.index.backpressure = this.backpressure;
    this.frames = new FrameHandler(cfg, this.metrics, log, this.index, this.now);
    this.source = deps.source ? deps.source(this.store, this.metrics) : null;
    // No client connects before the start replay is done: a half-built snapshot would look like missing data.
    this.readiness.register('warmup', () => this.source?.warmedUp ?? true);
    // Single use is a security property: with the closed policy a node that cannot reach Redis takes no new connections.
    if (cfg.tickets.singleUse && cfg.tickets.replayPolicy === 'closed') this.readiness.register('ticket_store', () => this.replay.healthy());
    this.wss = createWsServer(cfg.limits.maxClientFrameBytes);
    this.server = createServer((req, res) => {
      this.handle(req, res).catch((e) => {
        this.log.error('request failed', { path: pathOf(req), error: (e as Error).message });
        if (!res.headersSent) json(res, 500, { message: 'internal error' });
        else res.destroy();
      });
    });
    this.server.on('upgrade', (req, socket, head) => {
      this.upgrade(req, socket, head).catch((e) => {
        this.log.error('upgrade failed', { error: (e as Error).message });
        socket.destroy();
      });
    });
    // Slowloris guard for plain HTTP; streams (SSE, upgraded WS) are not affected by these.
    this.server.headersTimeout = 10_000;
    this.server.requestTimeout = 30_000;
  }

  /** Resolves with the port actually bound (PORT=0 in tests). */
  start(): Promise<number> {
    return new Promise((resolve, reject) => {
      this.server.once('error', reject);
      this.server.listen(this.cfg.port, () => {
        const port = (this.server.address() as AddressInfo).port;
        this.log.info('listening', { port, pid: process.pid, boot: this.boot });
        this.sweepTimer = setInterval(() => this.sweep(), Math.min(this.cfg.heartbeatMs, 1_000));
        this.sweepTimer.unref();
        this.index.start();
        this.backpressure.start();
        resolve(port);
      });
    });
  }

  get draining(): boolean {
    return this.readiness.draining;
  }

  /** Idempotent. Resolves when the server is closed (or the timeout forced it). */
  stop(signal = 'stop'): Promise<void> {
    this.stopping ??= this.doStop(signal);
    return this.stopping;
  }

  /** A key was revoked: close every session opened with it (4010). Returns how many. */
  revoke(r: Revocation): number {
    const hit = this.sessions.byKeyHash(r.keyHash);
    for (const s of hit) this.closeSession(s, CloseCode.REVOKED, 'api key revoked');
    this.metrics.revocations.labels(hit.length ? 'closed' : 'none').inc();
    if (hit.length) this.log.info('api key revoked: sessions closed', { tenant: r.tenant, sessions: hit.length });
    return hit.length;
  }

  private async doStop(signal: string): Promise<void> {
    const t0 = Date.now();
    this.readiness.startDraining(t0);
    this.metrics.draining.set(1);
    this.metrics.ready.set(0);
    this.log.info('draining', { signal, timeout_ms: this.cfg.shutdownTimeoutMs, sessions: this.sessions.size });
    if (this.sweepTimer) clearInterval(this.sweepTimer);
    this.index.stop();
    this.backpressure.stop();
    const sourceStopped = this.source?.stop().catch((e) => this.log.warn('source stop failed', { error: (e as Error).message }));
    // Step 1: close the sessions now (1001 going away); step 8 replaces this with goaway + spread-out closes.
    for (const s of [...this.sessions.all()]) this.closeSession(s, CloseCode.GOING_AWAY, 'server shutting down');
    const closed = new Promise<void>((resolve) => this.server.close(() => resolve()));
    this.server.closeIdleConnections();
    let timer: NodeJS.Timeout | undefined;
    const timeout = new Promise<'timeout'>((resolve) => {
      timer = setTimeout(() => resolve('timeout'), this.cfg.shutdownTimeoutMs);
    });
    const r = await Promise.race([closed.then(() => 'closed' as const), timeout]);
    clearTimeout(timer);
    if (r === 'timeout') {
      this.log.warn('shutdown timeout: closing the remaining connections', { after_ms: Date.now() - t0 });
      for (const s of [...this.sessions.all()]) s.terminate();
      this.server.closeAllConnections();
      await closed;
    }
    await sourceStopped;
    await this.replay.close().catch(() => undefined);
    this.log.info('stopped', { after_ms: Date.now() - t0 });
  }

  // --- WebSocket ---

  private async upgrade(req: IncomingMessage, socket: Duplex, head: Buffer): Promise<void> {
    socket.on('error', () => socket.destroy());
    const url = new URL(req.url ?? '/', 'http://gw');
    if (url.pathname !== PATH_WS || req.method !== 'GET') return refuseUpgrade(socket, 404, { message: 'not found' });
    const a = await this.handshake.admit({ origin: header(req, 'origin'), ip: peerIp(req), ticket: url.searchParams.get('ticket') });
    this.metrics.handshakes.labels('ws', a.ok ? 'ok' : a.result).inc();
    if (!a.ok) {
      this.logRefusal('ws', a);
      return refuseUpgrade(socket, a.status, { message: a.message, reason: a.result }, a.retryAfterS ? { 'Retry-After': String(a.retryAfterS) } : {});
    }
    if (socket.destroyed) return a.release();
    this.wss.handleUpgrade(req, socket, head, (ws) => {
      const s = new Session({ tenant: a.claims.tid, kh: a.claims.kh, ip: peerIp(req), transport: new WsTransport(ws), clientMsg: this.cfg.limits.clientMsg, now: this.now, onSend: this.counter('ws') });
      this.register(s, a);
      ws.on('pong', () => (s.lastPongAt = this.now()));
      ws.on('message', (data, isBinary) => {
        if (isBinary) return this.frames.handle(s, '\u0000binary'); // counted as invalid
        this.frames.handle(s, data.toString());
      });
      ws.on('close', (code) => {
        // 1009 from ws itself (a frame over maxPayload) is a server-side close.
        if (code === CloseCode.TOO_BIG && !s.closed) this.metrics.closes.labels(String(code)).inc();
        s.closed = true;
        this.index.removeSession(s);
        this.backpressure.forget(s);
        this.sessions.remove(s);
      });
      ws.on('error', () => undefined);
      this.hello(s);
    });
  }

  // --- SSE ---

  private async sse(req: IncomingMessage, res: ServerResponse, url: URL): Promise<void> {
    // Subscriptions are validated before the ticket is spent: a malformed URL does not burn a ticket.
    const subs = parseSseSubs(url.searchParams.get('subs'), this.cfg);
    if (!subs.ok) {
      this.metrics.handshakes.labels('sse', 'bad_request').inc();
      if (subs.forbidden) this.metrics.forbidden.labels('client_tenant').inc();
      return json(res, subs.forbidden ? 403 : 400, { message: subs.message, reason: subs.forbidden ? 'forbidden' : 'bad_request' });
    }
    const a = await this.handshake.admit({ origin: header(req, 'origin'), ip: peerIp(req), ticket: url.searchParams.get('ticket') });
    this.metrics.handshakes.labels('sse', a.ok ? 'ok' : a.result).inc();
    if (!a.ok) {
      this.logRefusal('sse', a);
      if (a.retryAfterS) res.setHeader('retry-after', String(a.retryAfterS));
      return json(res, a.status, { message: a.message, reason: a.result });
    }
    if (req.socket.destroyed) return a.release();
    const t = new SseTransport(res);
    const origin = header(req, 'origin');
    if (origin && this.handshake.originAllowed(origin)) {
      res.setHeader('access-control-allow-origin', origin);
      res.setHeader('vary', 'Origin');
    }
    t.open();
    req.socket.setTimeout(0);
    const s = new Session({ tenant: a.claims.tid, kh: a.claims.kh, ip: peerIp(req), transport: t, clientMsg: this.cfg.limits.clientMsg, now: this.now, onSend: this.counter('sse') });
    this.register(s, a);
    res.on('close', () => {
      s.closed = true;
      this.index.removeSession(s);
      this.backpressure.forget(s);
      this.sessions.remove(s);
    });
    this.hello(s);
    for (const f of subs.frames) this.frames.subscribe(s, f);
  }

  private counter(transport: 'ws' | 'sse') {
    const bytes = this.metrics.bytesOut.labels(transport);
    return (type: string, n: number) => {
      this.metrics.framesOut.labels(transport, type).inc();
      bytes.inc(n);
    };
  }

  private register(s: Session, a: Extract<Admission, { ok: true }>): void {
    this.sessions.add(s);
    a.release();
    if (!a.replayChecked && this.cfg.tickets.singleUse) {
      this.metrics.replayOpen.inc();
      this.log.warn('ticket accepted without the single-use check (Redis down, TICKET_REPLAY_POLICY=open)', { tenant: s.tenant });
    }
    this.log.debug('session opened', { session: s.id, tenant: s.tenant, transport: s.kind });
  }

  private hello(s: Session): void {
    const l = this.cfg.limits;
    const hello: HelloFrame = {
      type: 'hello',
      protocol: PROTOCOL_VERSION,
      session: s.id,
      boot: this.boot,
      instance: this.cfg.instanceId,
      heartbeat_ms: this.cfg.heartbeatMs,
      max_hz: this.cfg.rateHz,
      server_time: this.now(),
      limits: { max_subs: l.maxSubsPerConn, max_types_per_sub: MAX_TYPES_PER_SUB, max_frame_bytes: l.maxClientFrameBytes, client_msg_rate: l.clientMsg.ratePerS },
    };
    s.send(hello);
  }

  /**
   * A slow client (step 4). Over the hard cap the buffer is already full: terminate, no close handshake. Otherwise
   * `error slow` and close 4009 (both queue behind what the client has not read), and terminate after 2 s if the
   * close handshake has not completed by then.
   */
  private slowClose(s: Session, reason: SlowReason): void {
    if (s.closed) return;
    this.metrics.slowDisconnects.labels(s.kind, reason).inc();
    this.log.info('slow client closed', { tenant: s.tenant, transport: s.kind, reason, buffered: s.transport.bufferedBytes() });
    if (reason === 'hard') {
      this.metrics.closes.labels('hard').inc();
      s.terminate();
      return;
    }
    s.send({ type: 'error', code: 'slow', message: `client too slow (${reason}): reconnect with backoff` });
    this.closeSession(s, CloseCode.SLOW, 'slow');
    setTimeout(() => s.transport.terminate(), 2_000).unref();
  }

  private closeSession(s: Session, code: number, reason: string): void {
    if (s.closed) return;
    this.metrics.closes.labels(String(code)).inc();
    s.close(code, reason);
  }

  /** Heartbeats, dead peers, session age. */
  private sweep(): void {
    const t = this.now();
    for (const s of [...this.sessions.all()]) {
      if (s.closed) continue;
      if (t - s.openedAt >= this.cfg.maxSessionAgeMs) {
        s.send({ type: 'error', code: 'reauth', message: 'session too old: connect again with a new ticket' });
        this.closeSession(s, CloseCode.REAUTH, 'session expired');
        continue;
      }
      if (s.kind === 'ws' && t - s.lastPongAt > 2 * this.cfg.heartbeatMs) {
        this.metrics.closes.labels('dead').inc();
        s.terminate();
        continue;
      }
      if (t - s.lastHeartbeatAt >= this.cfg.heartbeatMs) {
        s.lastHeartbeatAt = t;
        s.transport.heartbeat();
      }
    }
  }

  private logRefusal(transport: string, a: Extract<Admission, { ok: false }>): void {
    // Expected refusals are debug (a flood would otherwise flood the log); never the ticket.
    const level = a.result === 'redis_down' || a.result === 'node_full' ? 'warn' : 'debug';
    this.log[level]('handshake refused', { transport, result: a.result, status: a.status });
  }

  // --- plain HTTP ---

  private async handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url ?? '/', 'http://gw');
    if (req.method !== 'GET' && req.method !== 'HEAD') return json(res, 405, { message: 'method not allowed' });
    switch (url.pathname) {
      case '/healthz':
        return json(res, 200, { status: 'ok' });
      case '/readyz': {
        const r = await this.readiness.evaluate();
        this.metrics.ready.set(r.ready ? 1 : 0);
        if (this.draining) res.setHeader('connection', 'close');
        return json(res, r.ready ? 200 : 503, { status: r.ready ? 'ready' : 'not_ready', ...r });
      }
      case '/metrics':
        this.metrics.groups.set(this.index.scheduler.groupCount);
        res.writeHead(200, { 'content-type': this.metrics.registry.contentType });
        res.end(await this.metrics.registry.metrics());
        return;
      case '/debug/stats': {
        const mem = process.memoryUsage();
        return json(res, 200, {
          instance: this.cfg.instanceId,
          boot: this.boot,
          started_at: new Date(this.startedAt).toISOString(),
          uptime_s: Math.round((Date.now() - this.startedAt) / 1000),
          readiness: await this.readiness.evaluate(),
          sessions: this.sessions.stats(),
          state: { cells: this.store.cells, tenants: this.store.tenantCount, approx_bytes: this.store.approxBytes(), subscriptions: this.index.size, groups: this.index.scheduler.groupCount, rate_hz: this.cfg.rateHz },
          backpressure: { enabled: this.cfg.backpressure.enabled, paused: this.backpressure.pausedCount },
          source: this.source?.stats() ?? null,
          handshake: this.handshake.stats(),
          memory: { rss: mem.rss, heap_used: mem.heapUsed, heap_total: mem.heapTotal, external: mem.external },
        });
      }
      case PATH_SSE:
        return this.sse(req, res, url);
      case PATH_WS:
        return json(res, 426, { message: 'WebSocket upgrade required' });
      default:
        return json(res, 404, { message: 'not found' });
    }
  }
}

type SseSubs = { ok: true; frames: SubscribeFrame[] } | { ok: false; message: string; forbidden?: boolean };

/** `subs` = JSON array of subscribe specs (without "type"), each validated exactly like a WS subscribe frame. */
export function parseSseSubs(raw: string | null, cfg: GatewayConfig): SseSubs {
  if (!raw) return { ok: false, message: 'subs is required: a JSON array of subscriptions' };
  if (raw.length > MAX_SSE_SUBS_CHARS) return { ok: false, message: 'subs is too long' };
  let arr: unknown;
  try {
    arr = JSON.parse(raw);
  } catch {
    return { ok: false, message: 'subs is not JSON' };
  }
  if (!Array.isArray(arr) || arr.length === 0) return { ok: false, message: 'subs must be a non-empty JSON array' };
  if (arr.length > cfg.limits.maxSubsPerConn) return { ok: false, message: `at most ${cfg.limits.maxSubsPerConn} subscriptions per connection` };
  const frames: SubscribeFrame[] = [];
  const ids = new Set<string>();
  for (const spec of arr) {
    if (typeof spec !== 'object' || spec === null || Array.isArray(spec)) return { ok: false, message: 'every subscription is a JSON object' };
    const r = parseClientFrame(JSON.stringify({ ...spec, type: 'subscribe' }), { windows: cfg.windows });
    if (!r.ok) return { ok: false, message: r.message, forbidden: r.code === 'forbidden' };
    const f = r.frame as SubscribeFrame;
    if (ids.has(f.id)) return { ok: false, message: `duplicate subscription id "${f.id}"` };
    ids.add(f.id);
    frames.push(f);
  }
  return { ok: true, frames };
}

const header = (req: IncomingMessage, name: string): string | undefined => {
  const v = req.headers[name];
  return Array.isArray(v) ? v[0] : v;
};

const pathOf = (req: IncomingMessage) => (req.url ?? '/').split('?')[0];

function json(res: ServerResponse, status: number, body: unknown): void {
  res.writeHead(status, { 'content-type': 'application/json', 'cache-control': 'no-store' });
  res.end(JSON.stringify(body));
}
