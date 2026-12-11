// The gateway process without its signal handlers (main.ts adds them), so tests can start and stop it in-process.
//
//   GET /healthz        200 while the process runs (liveness never depends on dependencies)
//   GET /readyz         200 when every readiness check passes and the instance is not draining, else 503
//   GET /metrics        Prometheus text
//   GET /debug/stats    instance, uptime, readiness, memory
//   (step 1+)           GET /v1/realtime/ws (upgrade), /v1/realtime/sse, /v1/realtime/status
//
// Shutdown (cloud-readiness rule 5): readiness 503 at once, stop accepting connections, close what is idle, and exit
// within GW_SHUTDOWN_TIMEOUT_MS whatever is still open. Step 8 adds the goaway frames and the spread-out closes.

import { createServer } from 'node:http';
import type { IncomingMessage, Server, ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { randomBytes } from 'node:crypto';
import type { GatewayConfig } from './config.js';
import type { Logger } from './log.js';
import { GatewayMetrics } from './metrics.js';
import { Readiness } from './readiness.js';

export class Gateway {
  readonly metrics: GatewayMetrics;
  readonly readiness = new Readiness();
  /** Random id of this process run: a resume is only possible on the same boot (step 5). */
  readonly boot = randomBytes(6).toString('hex');
  readonly startedAt = Date.now();
  private readonly server: Server;
  private stopping: Promise<void> | null = null;

  constructor(
    readonly cfg: GatewayConfig,
    readonly log: Logger,
  ) {
    this.metrics = new GatewayMetrics(cfg.instanceId);
    // Step 0: nothing to replay yet. Step 2 replaces this with the aggregates.out replay.
    this.readiness.register('warmup', () => true);
    this.server = createServer((req, res) => {
      this.handle(req, res).catch((e) => {
        this.log.error('request failed', { path: req.url, error: (e as Error).message });
        if (!res.headersSent) json(res, 500, { message: 'internal error' });
        else res.destroy();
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

  private async doStop(signal: string): Promise<void> {
    const t0 = Date.now();
    this.readiness.startDraining(t0);
    this.metrics.draining.set(1);
    this.metrics.ready.set(0);
    this.log.info('draining', { signal, timeout_ms: this.cfg.shutdownTimeoutMs });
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
      this.server.closeAllConnections();
      await closed;
    }
    this.log.info('stopped', { after_ms: Date.now() - t0 });
  }

  private async handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const path = (req.url ?? '/').split('?')[0];
    if (req.method !== 'GET' && req.method !== 'HEAD') return json(res, 405, { message: 'method not allowed' });
    switch (path) {
      case '/healthz':
        return json(res, 200, { status: 'ok' });
      case '/readyz': {
        const r = await this.readiness.evaluate();
        this.metrics.ready.set(r.ready ? 1 : 0);
        if (this.draining) res.setHeader('connection', 'close');
        return json(res, r.ready ? 200 : 503, { status: r.ready ? 'ready' : 'not_ready', ...r });
      }
      case '/metrics':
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
          memory: { rss: mem.rss, heap_used: mem.heapUsed, heap_total: mem.heapTotal, external: mem.external },
        });
      }
      default:
        return json(res, 404, { message: 'not found' });
    }
  }
}

function json(res: ServerResponse, status: number, body: unknown): void {
  res.writeHead(status, { 'content-type': 'application/json', 'cache-control': 'no-store' });
  res.end(JSON.stringify(body));
}
