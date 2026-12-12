import { ValidationPipe } from '@nestjs/common';
import { Lifecycle, drainHttpServer, hardenHttpServer } from '@eventpulse/lifecycle';
import type { ServerResponse } from 'node:http';
import type { NestExpressApplication } from '@nestjs/platform-express';
import { AppConfig, CONFIG } from './config.js';
import { AllExceptionsFilter } from './common/all-exceptions.filter.js';
import { MetricsService } from './observability/metrics.service.js';
import { perRequestJson } from './limits/body-limit.js';
import { LIMITER_READINESS, LIMITS_HOOKS, LIMITS_MIDDLEWARE } from './limits/limits.module.js';
import type { LimiterReadiness, LimitsHooks } from './limits/limits.module.js';
import { BatcherService } from './kafka/batcher.service.js';
import { KafkaHealthService } from './kafka/kafka-health.service.js';
import { ProducerService } from './kafka/producer.service.js';
import { SchemaService } from './schema/schema.service.js';
import { HttpMetrics, expressAppRoute, serviceIdentity } from '@eventpulse/metrics';
import { pinoLogger } from './log.js';
import { slowRequests } from '@eventpulse/logger';
import { badModeFrom, badModeMiddleware } from './common/bad-mode.js';

const LIFECYCLES = new WeakMap<object, Lifecycle>();
/** The app's lifecycle (configureApp made it): main.ts installs its signal handlers. */
export const appLifecycle = (app: NestExpressApplication): Lifecycle => LIFECYCLES.get(app)!;

/**
 * Health and shutdown (Stage 7 step 1b, packages/lifecycle).
 *   /healthz  alive, no check. /readyz  every check below, all synchronous state (the Kafka health check runs in the
 *   background every KAFKA_HEALTH_INTERVAL_MS); 503 from the first moment of a shutdown.
 *     kafka_producer  connected         kafka_health  partitions have leaders and ISRs (no traffic needed)
 *     breaker         closed            schema        the writer schema id is known (S3-F7; a later registry outage
 *     limiter         S5-F4: its Redis only under LIMITER_FAILURE_POLICY=closed    does not matter)
 *   Postgres and the registry (after start) are NOT readiness: the API works without them.
 *   Shutdown, in order (enableShutdownHooks is not used: the readiness flip and its delay must come before Nest's
 *   own hooks, so the lifecycle owns the signal and calls app.close() itself):
 *     flush       stop accepting new connections, then flush the micro-batcher NOW (not at its BATCH_MAX_WAIT_MS
 *                 timer) and wait for the broker acks, within SHUTDOWN_DRAIN_TIMEOUT_MS; from here a new request on
 *                 an open keep-alive connection gets 503 shutting_down (the batcher is closed)
 *     drain_http  the in-flight requests finish (their batches are acked: 202), each with Connection: close; idle
 *                 connections are closed once quiet
 *     close_app   app.close(): Nest's own hooks (the batcher drain again: a no-op now), then onApplicationShutdown
 *                 disconnects the producer
 */
function lifecycleFor(app: NestExpressApplication, cfg: AppConfig, registry: MetricsService['registry']): Lifecycle {
  const producer = app.get(ProducerService);
  const batcher = app.get(BatcherService);
  const health = app.get(KafkaHealthService);
  const schema = app.get(SchemaService);
  const limiter = app.get<LimiterReadiness>(LIMITER_READINESS);
  const life = new Lifecycle({ service: 'ingest-api', registry });
  life
    .check('kafka_producer', () => producer.isConnected())
    .check('kafka_health', () => ({ ok: health.healthy(), detail: health.snapshot().last?.reason ?? 'no check yet' }))
    .check('breaker', () => {
      const state = batcher.breaker.state();
      return { ok: state === 'closed', detail: state };
    })
    .check('schema', () => ({ ok: schema.ready, detail: schema.ready ? 'ready' : 'unavailable' }))
    .check('limiter', () => {
      const l = limiter.check();
      return { ok: l.ok, detail: l.policy };
    });
  // S7 step 7b: the rollback drill's `notready` build never reports ready (the rollout must stall, not take traffic)
  if (badModeFrom()?.mode === 'notready') life.check('bad_mode', () => ({ ok: false, detail: 'EP_BAD_MODE=notready' }));
  const server = app.getHttpServer();
  let httpDrained: Promise<void> = Promise.resolve();
  life
    .onShutdown('flush', async () => {
      httpDrained = drainHttpServer(server, cfg.shutdownDrainTimeoutMs); // stops accepting at once; awaited below
      await batcher.beforeApplicationShutdown();
    }, { timeoutMs: cfg.shutdownDrainTimeoutMs + 1_000 })
    .onShutdown('drain_http', () => httpDrained, { timeoutMs: cfg.shutdownDrainTimeoutMs + 1_000 })
    .onShutdown('close_app', () => app.close(), { timeoutMs: cfg.shutdownDrainTimeoutMs + 5_000 });
  // Nest routes nothing before init: the checks above gate readiness from the first request on.
  life.started();
  LIFECYCLES.set(app, life);
  return life;
}

export function configureApp(app: NestExpressApplication) {
  const cfg = app.get<AppConfig>(CONFIG);
  const metrics = app.get(MetricsService);

  app.disable('x-powered-by');
  // Stage 7 step 2a: HTTP RED by route template (Express's matched route, else the app's own templates for a request
  // answered before routing: auth, limits, 413; health and metrics not counted)
  new HttpMetrics(metrics.registry, serviceIdentity('ingest-api').service).instrument(app.getHttpServer(), expressAppRoute(app.getHttpAdapter().getInstance()), { onFinish: slowRequests(pinoLogger) });
  // keep-alive 65 s (above Envoy's idle timeout); while draining, Connection: close and each connection closed as soon
  // as its response is done (a response still in flight would otherwise hold the process until the client's timeout)
  hardenHttpServer(app.getHttpServer());
  const life = lifecycleFor(app, cfg, metrics.registry);
  app.use(metrics.middleware()); // first, so it also sees 413s and 429s
  app.use((req: Parameters<Lifecycle['handle']>[0], res: ServerResponse, next: () => void) => {
    if (!life.handle(req, res)) next();
  });
  // S7 step 7b: the rollback drill's slow / errors / leak builds (after the metrics middleware: the SLIs see them)
  const bad = badModeFrom();
  if (bad) app.use(badModeMiddleware(bad));
  // S5-F1: auth + tenant limits + payload cap + token bucket for POST /v1/events, BEFORE any body is read
  app.use(app.get(LIMITS_MIDDLEWARE));
  // JSON with a per-request limit (the tenant's max_payload_bytes, BODY_LIMIT otherwise); needs { bodyParser: false }
  const hooks = app.get<LimitsHooks>(LIMITS_HOOKS);
  app.use(perRequestJson(cfg.bodyLimitBytes, (req) => hooks.streamTooLarge(req)));
  app.useGlobalPipes(new ValidationPipe({ whitelist: true, transform: true }));
  app.useGlobalFilters(new AllExceptionsFilter(metrics, cfg.retryAfterS));
  metrics.trackConnections(app.getHttpServer());
  return cfg;
}
