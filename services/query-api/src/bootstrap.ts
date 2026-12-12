import type { NestExpressApplication } from '@nestjs/platform-express';
import { readContextMiddleware } from '@eventpulse/pg';
import type { NextFunction, Request, Response } from 'express';
import { CONFIG } from './config.js';
import type { AppConfig } from './config.js';
import { AllExceptionsFilter } from './common/all-exceptions.filter.js';
import { QueryMetrics } from './observability/metrics.js';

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

export function configureApp(app: NestExpressApplication): AppConfig {
  const cfg = app.get<AppConfig>(CONFIG);
  const m = app.get(QueryMetrics);
  app.disable('x-powered-by');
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
  app.enableShutdownHooks();
  if (cfg.cursorSecretGenerated) console.warn('[query-api] CURSOR_SECRET not set: a random one is used; /v1/events cursors do not survive a restart');
  if (cfg.probe.enabled) console.log(`[query-api] freshness prober on: every ${cfg.probe.intervalMs} ms via ${cfg.probe.ingestUrl} as __probe`);
  return cfg;
}
