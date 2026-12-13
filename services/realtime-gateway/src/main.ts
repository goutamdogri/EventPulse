// services/realtime-gateway (Stage 9): entry point. Config, logger, Redis (single-use tickets), the revocation
// listener, the Gateway, and the signals. Design: docs/plans/stage-9-server-build-plan.md; protocol:
// docs/realtime-protocol.md; HTTP :8120.

import { RedisMetrics, closeRedis, createRedis, describeRedis } from '@eventpulse/redis';
import { RedisReplayGuard } from './auth/replay-guard.js';
import { RESERVED_TENANTS } from './auth/handshake.js';
import { RevocationListener } from './auth/revocation.js';
import { AggregatesSource, isSynthetic } from './source/aggregates.js';
import { MultiSource } from './source/multi.js';
import { AlertsSource } from './source/alerts.js';
import { UsagePoller } from './source/usage.js';
import { loadConfig } from './config.js';
import { Gateway } from './gateway.js';
import { createLogger } from './log.js';

let cfg;
try {
  cfg = loadConfig();
} catch (e) {
  // The message names the variable, never its value (secrets).
  process.stderr.write(`realtime-gateway: bad configuration: ${(e as Error).message}\n`);
  process.exit(2);
}
const log = createLogger(cfg.instanceId, cfg.logLevel);

// Hot profile: a handshake waits for this SET NX, so it fails fast (REDIS_COMMAND_TIMEOUT_MS) instead of queueing.
const redisLog = { log: (m: string) => log.info(m), warn: (m: string) => log.warn(m) };
// One ep_redis_* metrics set per registry, shared by the ticket store and the usage poller's clients.
let redisMetrics: RedisMetrics | null = null;
const redisMetricsOf = (registry: ConstructorParameters<typeof RedisMetrics>[0]) => (redisMetrics ??= new RedisMetrics(registry));
const gw = new Gateway(cfg, log, {
  source: (store, metrics, pipeline) => {
    const reader = (topic: string, accept: ((t: string) => boolean) | undefined, withPipeline: boolean) =>
      new AggregatesSource(
        {
          instance: cfg.instanceId,
          topic,
          kafka: cfg.revocation.kafka,
          registry: cfg.revocation.registry,
          horizonMs: cfg.source.horizonMs,
          batch: cfg.source.batch,
          isReserved: (t) => RESERVED_TENANTS.includes(t),
          pipeline: withPipeline ? pipeline : undefined,
          accept,
        },
        store,
        metrics,
        log,
      );
    if (!cfg.syntheticTopic) return reader(cfg.source.topic, undefined, true);
    // Step 9: the synthetic input next to the real one; each keeps to its own tenants.
    log.warn('synthetic input on (dev only)', { topic: cfg.syntheticTopic });
    return new MultiSource({ aggregates: reader(cfg.source.topic, (t) => !isSynthetic(t), true), synthetic: reader(cfg.syntheticTopic, isSynthetic, false) });
  },
  alerts: (store, metrics) =>
    new AlertsSource(
      { instance: cfg.instanceId, topic: cfg.alerts.topic, kafka: cfg.revocation.kafka, registry: cfg.revocation.registry, isReserved: (t) => RESERVED_TENANTS.includes(t) },
      store,
      metrics,
      log,
    ),
  // Step 10: usage counters on the main Redis, background profile (a slow read delays a demo chart, never a handshake).
  usage: (store, tenants, m) => {
    const redis = createRedis(cfg.redis, { profile: 'background', name: 'usage', metrics: redisMetricsOf(m.registry), log: redisLog, lazyConnect: true });
    redis.on('error', () => undefined); // Redis down = null samples, never an unhandled error
    return new UsagePoller(redis, store, tenants, {
      onPoll: (n, ok) => {
        m.usagePolls.labels(ok ? 'ok' : 'error').inc();
        m.usageTenants.set(n);
      },
      close: () => closeRedis(redis).catch(() => undefined),
    });
  },
  replay: (m) => {
    // Redis client metrics (ep_redis_*{client="ticket-store"}) on the gateway's registry.
    const redis = createRedis(cfg.redis, { profile: 'hot', name: 'ticket-store', metrics: redisMetricsOf(m.registry), log: redisLog });
    return new RedisReplayGuard(redis);
  },
});
log.info('ticket store', { redis: describeRedis(cfg.redis), single_use: cfg.tickets.singleUse, policy: cfg.tickets.replayPolicy });

let revocation: RevocationListener | null = null;
if (cfg.revocation.enabled) {
  revocation = new RevocationListener({
    instance: cfg.instanceId,
    topic: cfg.revocation.topic,
    kafka: cfg.revocation.kafka,
    registry: cfg.revocation.registry,
    onRevoke: (r) => gw.revoke(r),
    log,
  });
  const listener = revocation;
  gw.readiness.register('revocation', () => listener.ready);
} else {
  log.warn('GW_REVOCATION=off: revoked API keys keep their open connections until GW_MAX_SESSION_AGE_MS');
}

const onSignal = (signal: string) => {
  void (async () => {
    await gw.stop(signal);
    // gw.stop() closed the replay guard, and with it the Redis client.
    await revocation?.stop();
  })().then(
    () => process.exit(0),
    (e) => {
      log.error('shutdown failed', { error: (e as Error).message });
      process.exit(1);
    },
  );
};
process.on('SIGTERM', () => onSignal('SIGTERM'));
process.on('SIGINT', () => onSignal('SIGINT'));
process.on('unhandledRejection', (e) => log.error('unhandled rejection', { error: String(e) }));

gw.start().then(
  async () => {
    // The start replay of aggregates.out; readiness (warmup) stays 503 until it is done. Kafka not reachable yet:
    // retry, the process stays up (liveness) and not ready.
    const startSource = (): void => {
      gw.source!.start().catch((e) => {
        log.error('aggregates source failed to start, retrying in 5 s', { error: (e as Error).message });
        void gw.source!.stop().finally(() => setTimeout(startSource, 5_000).unref());
      });
    };
    startSource();
    // Step 7: alerts.changed from the beginning; readiness (alerts_warmup) waits for it. Same retry as the source.
    const startAlerts = (): void => {
      gw.alertsSource?.start().catch((e) => {
        log.error('alerts source failed to start, retrying in 5 s', { error: (e as Error).message });
        void gw.alertsSource!.stop().finally(() => setTimeout(startAlerts, 5_000).unref());
      });
    };
    startAlerts();
    if (!cfg.alerts.enabled) log.warn('GW_ALERTS=off: alerts snapshots are empty');
    // Step 10: never fails (a Redis outage gives null samples).
    void gw.usageSource?.start();
    if (revocation) {
      // Not fatal: readiness stays 503 until the consumer has its partitions, and the client retries.
      revocation.start().catch((e) => log.error('revocation listener failed to start', { error: (e as Error).message }));
    }
    const r = await gw.readiness.evaluate();
    gw.metrics.ready.set(r.ready ? 1 : 0);
  },
  (e) => {
    log.error('failed to start', { error: (e as Error).message });
    process.exit(1);
  },
);
