import { ValidationPipe } from '@nestjs/common';
import type { NestExpressApplication } from '@nestjs/platform-express';
import { AppConfig, CONFIG } from './config.js';
import { AllExceptionsFilter } from './common/all-exceptions.filter.js';
import { MetricsService } from './observability/metrics.service.js';
import { perRequestJson } from './limits/body-limit.js';
import { LimitMetrics } from './limits/limit-metrics.js';
import { LIMITS_MIDDLEWARE } from './limits/limits.module.js';

export function configureApp(app: NestExpressApplication) {
  const cfg = app.get<AppConfig>(CONFIG);
  const metrics = app.get(MetricsService);

  app.disable('x-powered-by');
  // Shutdown: server.close() only drops connections that are idle AT THAT MOMENT. A response still in flight
  // (since Stage 3 a request does one more Redis round trip after its Kafka ack) leaves a keep-alive socket that
  // would hold the process open until the client's keep-alive timeout. Once the server is closing, drop each
  // connection as soon as its response is done.
  const server = app.getHttpServer();
  app.use((_req: unknown, res: import('node:http').ServerResponse, next: () => void) => {
    res.once('finish', () => {
      if (!server.listening) setImmediate(() => server.closeIdleConnections());
    });
    next();
  });
  app.use(metrics.middleware()); // first, so it also sees 413s and 429s
  // S5-F1: auth + tenant limits + payload cap + token bucket for POST /v1/events, BEFORE any body is read
  app.use(app.get(LIMITS_MIDDLEWARE));
  // JSON with a per-request limit (the tenant's max_payload_bytes, BODY_LIMIT otherwise); needs { bodyParser: false }
  const limitMetrics = app.get(LimitMetrics);
  app.use(perRequestJson(cfg.bodyLimitBytes, (req) => limitMetrics.payloadRejected.labels(req.tenantId ?? 'unknown', 'stream').inc()));
  app.useGlobalPipes(new ValidationPipe({ whitelist: true, transform: true }));
  app.useGlobalFilters(new AllExceptionsFilter(metrics, cfg.retryAfterS));
  app.enableShutdownHooks();
  metrics.trackConnections(app.getHttpServer());
  return cfg;
}
