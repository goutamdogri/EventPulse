import { ValidationPipe } from '@nestjs/common';
import { readContextMiddleware } from '@eventpulse/pg';
import { Lifecycle, drainHttpServer, hardenHttpServer } from '@eventpulse/lifecycle';
import type { IncomingMessage, ServerResponse } from 'node:http';
import type { Pool } from 'pg';
import { PG_POOL } from './db.module.js';
import { ConfigSerdeService } from './tenant-config/config-serde.service.js';
import type { NestExpressApplication } from '@nestjs/platform-express';
import { CONFIG } from './config.js';
import type { AppConfig } from './config.js';
import { AllExceptionsFilter } from './common/all-exceptions.filter.js';
import { AdminMetrics } from './observability/metrics.js';
import { HttpMetrics, expressAppRoute, serviceIdentity } from '@eventpulse/metrics';
import { pinoLogger } from './log.js';
import { slowRequests } from '@eventpulse/logger';

const LIFECYCLES = new WeakMap<object, Lifecycle>();
/** The app's lifecycle (configureApp made it): main.ts installs its signal handlers. */
export const appLifecycle = (app: NestExpressApplication): Lifecycle => LIFECYCLES.get(app)!;

export function configureApp(app: NestExpressApplication): AppConfig {
  const cfg = app.get<AppConfig>(CONFIG);
  app.disable('x-powered-by');
  // Stage 7 step 2a: HTTP RED by route template (Express's matched route, else the app's own templates for a request
  // answered before routing: auth, limits, 413; health and metrics not counted)
  new HttpMetrics(app.get(AdminMetrics).registry, serviceIdentity('admin-api').service).instrument(app.getHttpServer(), expressAppRoute(app.getHttpAdapter().getInstance()), { onFinish: slowRequests(pinoLogger) });
  // Health and shutdown (Stage 7 step 1b, packages/lifecycle): /healthz alive, no check; /readyz = Postgres answers
  // (background SELECT 1 every 2 s) and the config.changed schema id is known (a PUT can succeed); 503 once a shutdown
  // begins. Shutdown: drain_http (in-flight writes finish) -> close_app (app.close(): pools, producer).
  const server = hardenHttpServer(app.getHttpServer());
  const pool = app.get<Pool>(PG_POOL);
  const serde = app.get(ConfigSerdeService);
  const life = new Lifecycle({ service: 'admin-api', registry: app.get(AdminMetrics).registry });
  life
    .check('postgres', () => pool.query('SELECT 1').then(() => true), { refreshMs: 2_000, timeoutMs: 1_500 })
    .check('schema', () => ({ ok: serde.serde.ready, detail: serde.serde.ready ? 'config.changed schema id known' : (serde.lastError ?? 'not looked up yet') }))
    .onShutdown('drain_http', () => drainHttpServer(server, 10_000), { timeoutMs: 11_000 })
    .onShutdown('close_app', () => app.close(), { timeoutMs: 5_000 })
    .started();
  LIFECYCLES.set(app, life);
  app.use((req: IncomingMessage, res: ServerResponse, next: () => void) => {
    if (!life.handle(req, res)) next();
  });
  // S6-F2: ?consistency=strong|eventual and X-EP-Read-Source (primary | replica | mixed) per request
  app.use(readContextMiddleware());
  app.useBodyParser('json', { limit: cfg.bodyLimit }); // needs { bodyParser: false } at create()
  // Unknown config keys are a 400, not silently dropped: a typo must not become a config nobody reads.
  app.useGlobalPipes(new ValidationPipe({ whitelist: true, forbidNonWhitelisted: true, transform: true }));
  app.useGlobalFilters(new AllExceptionsFilter(app.get(AdminMetrics), cfg.retryAfterS));
  return cfg;
}
