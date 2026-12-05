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
];
const routeOf = (path: string) => ROUTES.find(([re]) => re.test(path))?.[1] ?? 'other';

export function configureApp(app: NestExpressApplication): AppConfig {
  const cfg = app.get<AppConfig>(CONFIG);
  const m = app.get(QueryMetrics);
  app.disable('x-powered-by');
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
