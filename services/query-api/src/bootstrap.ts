import type { NestExpressApplication } from '@nestjs/platform-express';
import { readContextMiddleware } from '@eventpulse/pg';
import { Lifecycle, drainHttpServer, hardenHttpServer } from '@eventpulse/lifecycle';
import { QueryRepository } from './query/repository.js';
import type { NextFunction, Request, Response } from 'express';
import { CONFIG } from './config.js';
import type { AppConfig } from './config.js';
import { AllExceptionsFilter } from './common/all-exceptions.filter.js';
import { QueryMetrics } from './observability/metrics.js';
import { logger, pinoLogger } from './log.js';
import { HttpMetrics, expressAppRoute, serviceIdentity } from '@eventpulse/metrics';
import { slowRequests } from '@eventpulse/logger';

const ROUTES: [RegExp, string][] = [
  [/^\/v1\/aggregates\/top-types\/?$/, 'top_types'],
  [/^\/v1\/aggregates\/?$/, 'aggregates'],
  [/^\/v1\/events\/[^/]+\/?$/, 'event'],
  [/^\/v1\/events\/?$/, 'events'],
  [/^\/v1\/freshness\/?$/, 'freshness'],
  // Stage 9 (S9-F7)
  [/^\/v1\/types\/?$/, 'types'],
  [/^\/v1\/alerts\/history\/?$/, 'alerts_history'],
  [/^\/v1\/alerts\/?$/, 'alerts'],
  [/^\/v1\/rules\/?$/, 'rules'],
];
const routeOf = (path: string) => ROUTES.find(([re]) => re.test(path))?.[1] ?? 'other';

const LIFECYCLES = new WeakMap<object, Lifecycle>();
/** The app's lifecycle (configureApp made it): main.ts installs its signal handlers. */
export const appLifecycle = (app: NestExpressApplication): Lifecycle => LIFECYCLES.get(app)!;

export function configureApp(app: NestExpressApplication): AppConfig {
  const cfg = app.get<AppConfig>(CONFIG);
  const m = app.get(QueryMetrics);
  app.disable('x-powered-by');
  // Stage 7 step 2a: HTTP RED by route template (Express's matched route, else the app's own templates for a request
  // answered before routing: auth, limits, 413; health and metrics not counted)
  new HttpMetrics(m.registry, serviceIdentity('query-api').service).instrument(app.getHttpServer(), expressAppRoute(app.getHttpAdapter().getInstance()), { onFinish: slowRequests(pinoLogger) });
  // Health and shutdown (Stage 7 step 1b, packages/lifecycle): /healthz alive, no check; /readyz = ClickHouse answers
  // as query_api (a SELECT 1 in the background every 2 s: proves the user, the password and the network), 503 once a
  // shutdown begins. Shutdown: drain_http (in-flight queries finish) -> close_app (app.close(): pools, prober).
  const server = hardenHttpServer(app.getHttpServer());
  const repo = app.get(QueryRepository);
  const life = new Lifecycle({ service: 'query-api', registry: m.registry });
  life
    .check('clickhouse', () => repo.ch.ping(), { refreshMs: 2_000, timeoutMs: 1_500 })
    .onShutdown('drain_http', () => drainHttpServer(server, 10_000), { timeoutMs: 11_000 })
    .onShutdown('close_app', () => app.close(), { timeoutMs: 5_000 })
    .started();
  LIFECYCLES.set(app, life);
  app.use((req: Request, res: Response, next: NextFunction) => {
    if (!life.handle(req, res)) next();
  });
  // Stage 9 (S9-F7): the dashboard's dev server calls this API from another origin. An origin not in CORS_ORIGINS gets
  // no Access-Control-Allow-Origin (the browser blocks the response); a preflight is answered 204 either way.
  const any = cfg.corsOrigins.includes('*');
  app.enableCors({
    origin: (origin, cb) => cb(null, origin !== undefined && (any || cfg.corsOrigins.includes(origin.toLowerCase()))),
    methods: ['GET', 'POST'],
    allowedHeaders: ['authorization', 'content-type', 'x-request-id'],
    exposedHeaders: ['x-request-id', 'retry-after'],
    maxAge: 600,
  });
  // S6-F2: X-EP-Read-Source on responses whose API key lookup read Postgres (primary | replica)
  app.use(readContextMiddleware({ consistency: false }));
  app.use((req: Request, res: Response, next: NextFunction) => {
    const route = routeOf(req.path);
    if (route === 'other') return next();
    const end = m.requestSeconds.labels(route).startTimer();
    res.once('finish', () => {
      end();
      m.requests.labels(route, String(res.statusCode)).inc();
    });
    next();
  });
  app.useGlobalFilters(new AllExceptionsFilter());
  if (cfg.cursorSecretGenerated) logger.warn('[query-api] CURSOR_SECRET not set: a random one is used; /v1/events cursors do not survive a restart');
  if (cfg.probe.enabled) logger.info(`[query-api] freshness prober on: every ${cfg.probe.intervalMs} ms via ${cfg.probe.ingestUrl} as __probe`);
  return cfg;
}
