// S5-F1 (step 4) wiring: the limiter (its own hot Redis client on "ep-main", the same REDIS_* settings as the
// idempotency store; limiter keys must never be evicted) and the limits middleware that bootstrap.ts installs
// before the body parser.
// S5-F4 (step 6): the limiter is wrapped in ResilientLimiter (timeout budget LIMITER_TIMEOUT_MS as the client's
// commandTimeout, breaker, LIMITER_FAILURE_POLICY = local by default, ADR 0016). The usage counters use their own
// background client, so their pipelines are not held to the 5 ms budget.
// S6-F5 (step 5a): with REDIS_RINGS=on (default) the buckets live on the "limiter" ring (redis-rl-1..3, routed by the
// {tenant} tag, membership followed from the rings file) and the breaker is per ring node: a dead node sends only its
// tenants to the failure policy. Usage counters stay on ep-main (durable daily counters, not limiter state).
import { Global, Inject, Injectable, Logger, Module } from '@nestjs/common';
import type { OnApplicationShutdown, OnModuleInit } from '@nestjs/common';
import type { Redis } from 'ioredis';
import { Gauge, Registry } from '@prometheus-io/client';
import { RedisMetrics, SingleRedis, closeRedis, createRedis } from '@eventpulse/redis';
import type { RedisRouter } from '@eventpulse/redis';
import { openRing } from '@eventpulse/redis-ring';
import type { RingFollower } from '@eventpulse/redis-ring';
import { LeaseLimiter, LimiterMetrics, RedisLeaseSource, ResilientLimiter, UsageRecorder, createLimiter } from '@eventpulse/ratelimit';
import type { RateLimiter } from '@eventpulse/ratelimit';
import type { TenantCaches } from '@eventpulse/config-invalidator';
import { CONFIG } from '../config.js';
import type { AppConfig } from '../config.js';
import { TENANT_CACHES } from '../tenant-cache/tenant-cache.module.js';
import type { LimitedRequest } from './body-limit.js';
import { DenyLog } from './deny-response.js';
import { LimitMetrics } from './limit-metrics.js';
import { NodeGuard, TenantBulkhead } from './bulkhead.js';
import { TenantQueueShare } from './queue-share.js';
import { limitsMiddleware } from './limits.middleware.js';

export const LIMITER_REDIS = Symbol('LIMITER_REDIS');
export const RATE_LIMITER = Symbol('RATE_LIMITER');
export const LIMITS_MIDDLEWARE = Symbol('LIMITS_MIDDLEWARE');
export const USAGE_RECORDER = Symbol('USAGE_RECORDER');
export const LIMITS_HOOKS = Symbol('LIMITS_HOOKS');
export const USAGE_REDIS = Symbol('USAGE_REDIS');
export const LIMITER_READINESS = Symbol('LIMITER_READINESS');
export const QUEUE_SHARE = Symbol('QUEUE_SHARE');
export const NODE_GUARD = Symbol('NODE_GUARD');
export const TENANT_BULKHEAD = Symbol('TENANT_BULKHEAD');

/**
 * /readyz: under LIMITER_FAILURE_POLICY=closed a node whose limiter Redis is down would answer every request with
 * 503, so it reports not ready (the LB drains it). Under open / local the node still serves: always ready.
 */
export interface LimiterReadiness {
  check(): { ok: boolean; policy: string; redis: string; breaker: string; breakers?: Record<string, string> };
}

/** Where the buckets live: one ep-main client (Stage 5) or the limiter ring (Stage 6). */
export interface LimiterBackend {
  router: RedisRouter;
  ring?: RingFollower;
  close(): Promise<void>;
}

/** For the body parser (bootstrap.ts): a 413 found while streaming counts like the 413 by header. */
export interface LimitsHooks {
  streamTooLarge(req: LimitedRequest): void;
}

export function createRateLimiter(cfg: AppConfig, backend: LimiterBackend, metrics: LimiterMetrics): ResilientLimiter {
  const r = cfg.rateLimit;
  const redis = backend.router;
  const inner: RateLimiter =
    r.lease.mode === 'lease'
      ? new LeaseLimiter({ source: new RedisLeaseSource(redis), size: r.lease.size, ttlMs: r.lease.ttlMs, metrics })
      : createLimiter(r.algorithm, { backend: 'redis', redis, metrics });
  const ring = backend.ring?.ring;
  return new ResilientLimiter(inner, { ...r.failure, name: 'ingest', metrics, partitionOf: ring ? (k) => ring.nodeFor(k) : undefined });
}

@Injectable()
class LimiterLifecycle implements OnModuleInit, OnApplicationShutdown {
  constructor(
    @Inject(LIMITER_REDIS) private readonly limiter: LimiterBackend,
    @Inject(USAGE_REDIS) private readonly usageRedis: Redis,
    @Inject(USAGE_RECORDER) private readonly usage: UsageRecorder | null,
    @Inject(CONFIG) private readonly cfg: AppConfig,
  ) {}

  /**
   * With rate limiting on, wait (at most 2 s) for the limiter's Redis connection(s) before the node takes traffic: the
   * hot profile has no offline queue, so a request arriving while the client still connects would be decided by the
   * failure policy instead of Redis. A Redis that is down at start does not block the node (the policy applies).
   */
  async onModuleInit() {
    if (!this.cfg.rateLimit.enabled) return;
    if (this.limiter.ring) {
      await this.limiter.ring.ring.ready(2_000);
      return;
    }
    const c = this.limiter.router.clientFor('');
    if (c.status === 'ready') return;
    await new Promise<void>((r) => {
      const t = setTimeout(r, 2_000);
      c.once('ready', () => {
        clearTimeout(t);
        r();
      });
    });
  }
  async onApplicationShutdown() {
    await this.usage?.stop(); // last flush before the client closes
    await Promise.all([this.limiter.close(), closeRedis(this.usageRedis)]);
  }
}

@Global()
@Module({
  providers: [
    {
      provide: LIMITER_REDIS,
      inject: [CONFIG, RedisMetrics, LimiterMetrics, Registry, TENANT_CACHES],
      useFactory: (cfg: AppConfig, m: RedisMetrics, lm: LimiterMetrics, registry: Registry, caches: TenantCaches): LimiterBackend => {
        const log = new Logger('Limiter');
        // The timeout budget: LIMITER_TIMEOUT_MS as this client's commandTimeout (hot profile: no retries, no queue).
        const redisCfg = { ...cfg.idempotency.redis, commandTimeoutMs: cfg.rateLimit.failure.timeoutMs };
        if (cfg.rings.enabled) {
          // S6-F5: one hot client per ring node, connected at start (a disabled limiter connects on first use: never)
          // S6-F5 (step 5b): memberships from pg-directory (the cache's directory handle), kind=ring events at once
          const directory = caches.directory ?? caches.openDirectoryFor({ rings: cfg.rings, databaseUrl: cfg.auth.databaseUrl, service: 'ingest-api' } as never);
          const ring = openRing({ ringId: 'limiter', config: cfg.rings, base: redisCfg, profile: 'hot', clientName: 'limiter', registry, redisMetrics: m, log: (l) => log.log(l), eager: cfg.rateLimit.enabled, directory });
          const onRing = (ringId: string | null) => {
            if (ringId === null || ringId === 'limiter') void ring.poll(true);
          };
          caches.directoryEvents.on('ring', onRing);
          return {
            router: ring.ring,
            ring,
            close: async () => {
              caches.directoryEvents.off('ring', onRing);
              ring.stop();
              await ring.ring.close();
              if (directory && directory !== caches.directory) await directory.o.pool.end().catch(() => undefined);
            },
          };
        }
        const c = createRedis(redisCfg, {
          profile: 'hot',
          name: 'limiter',
          metrics: m,
          log,
          lazyConnect: !cfg.rateLimit.enabled,
          onNodeChange: (from, to) => {
            lm.failovers.labels('ingest').inc();
            log.warn(`limiter Redis failed over ${from} -> ${to}: buckets may come back fuller (at most one burst)`);
          },
        });
        c.on('error', () => undefined);
        return { router: new SingleRedis(c), close: () => closeRedis(c) };
      },
    },
    {
      provide: USAGE_REDIS,
      inject: [CONFIG, RedisMetrics],
      useFactory: (cfg: AppConfig, m: RedisMetrics) => {
        const c = createRedis(cfg.idempotency.redis, { profile: 'background', name: 'usage', metrics: m, log: new Logger('Usage'), lazyConnect: !cfg.rateLimit.usage });
        c.on('error', () => undefined);
        return c;
      },
    },
    { provide: LimiterMetrics, inject: [Registry], useFactory: (r: Registry) => new LimiterMetrics(r) },
    // S5-F10 (step 7)
    { provide: QUEUE_SHARE, inject: [Registry, LimitMetrics], useFactory: (r: Registry, m: LimitMetrics) => new TenantQueueShare(r, m.tenants) },
    {
      provide: NODE_GUARD,
      inject: [CONFIG, Registry],
      useFactory: (cfg: AppConfig, r: Registry) => {
        const g = new NodeGuard(cfg.isolation.maxInflight);
        new Gauge({ name: 'ep_ingest_inflight', help: 'POST /v1/events in flight on this node (INGEST_MAX_INFLIGHT bounds it).', registers: [r], collect() { this.set(g.inflight); } });
        return g;
      },
    },
    {
      provide: TENANT_BULKHEAD,
      inject: [Registry],
      useFactory: (r: Registry) => {
        const b = new TenantBulkhead();
        new Gauge({ name: 'ep_ingest_bulkhead_tenants', help: 'Tenants with at least one POST /v1/events in flight on this node.', registers: [r], collect() { this.set(b.tenants); } });
        return b;
      },
    },
    { provide: LimitMetrics, inject: [Registry, CONFIG], useFactory: (r: Registry, cfg: AppConfig) => new LimitMetrics(r, cfg.rateLimit.tenantLabelMax) },
    {
      provide: USAGE_RECORDER,
      inject: [CONFIG, USAGE_REDIS, LimitMetrics],
      useFactory: (cfg: AppConfig, redis: Redis, m: LimitMetrics) => {
        if (!cfg.rateLimit.usage) return null;
        const log = new Logger('Usage');
        let lastLog = 0;
        return new UsageRecorder(redis, {
          flushMs: cfg.rateLimit.usageFlushMs,
          onFlushError: (e, n) => {
            m.usageDropped.inc(n);
            if (Date.now() - lastLog > 5_000) {
              lastLog = Date.now();
              log.warn(`usage counters not written (${(e as Error).message}): ${n} increments dropped`);
            }
          },
        }).start();
      },
    },
    {
      provide: LIMITS_HOOKS,
      inject: [LimitMetrics, USAGE_RECORDER],
      useFactory: (m: LimitMetrics, usage: UsageRecorder | null): LimitsHooks => ({
        streamTooLarge: (req) => {
          const t = req.tenantId ?? 'unknown';
          m.payload(t, 'stream');
          if (req.tenantId) usage?.record(req.tenantId, 'payload');
        },
      }),
    },
    {
      provide: RATE_LIMITER,
      inject: [CONFIG, LIMITER_REDIS, LimiterMetrics],
      useFactory: createRateLimiter,
    },
    {
      provide: LIMITS_MIDDLEWARE,
      inject: [CONFIG, TENANT_CACHES, RATE_LIMITER, LimitMetrics, USAGE_RECORDER, NODE_GUARD, TENANT_BULKHEAD],
      useFactory: (cfg: AppConfig, caches: TenantCaches, limiter: RateLimiter, metrics: LimitMetrics, usage: UsageRecorder | null, nodeGuard: NodeGuard, bulkhead: TenantBulkhead) => {
        const log = new Logger('Limits');
        let lastLog = 0;
        if (!cfg.rateLimit.enabled) log.warn('RATE_LIMIT_ENABLED=false: no per-tenant rate limit (the payload cap still applies)');
        return limitsMiddleware({
          resolver: caches.resolver,
          limitsOf: caches.cfgCache ? async (t) => (await caches.tenantConfig(t))?.limits ?? null : undefined,
          unknownTenant: cfg.auth.source === 'postgres' ? 'reject' : 'defaults',
          limiter,
          enabled: cfg.rateLimit.enabled,
          bodyLimitBytes: cfg.bodyLimitBytes,
          metrics,
          usage: usage ?? undefined,
          nodeGuard: cfg.isolation.maxInflight > 0 ? nodeGuard : undefined,
          bulkhead: cfg.isolation.tenantBulkhead ? bulkhead : undefined,
          retryAfterS: cfg.retryAfterS,
          denyLog: new DenyLog(cfg.rateLimit.denyLogSample, (line) => log.log(line)),
          onLimiterError: (e) => {
            if (Date.now() - lastLog > 5_000) {
              lastLog = Date.now();
              log.warn(`limiter unavailable (${(e as Error).message}): letting requests through (fail open)`);
            }
          },
        });
      },
    },
    {
      provide: LIMITER_READINESS,
      inject: [CONFIG, LIMITER_REDIS, RATE_LIMITER],
      useFactory: (cfg: AppConfig, backend: LimiterBackend, lim: ResilientLimiter): LimiterReadiness => ({
        check: () => {
          const breaker = lim.breakerState();
          const policy = cfg.rateLimit.enabled ? lim.policy : 'disabled';
          const status = backend.router.status();
          // a ring with one node down is still ready: only that node's tenants are affected (per-node breakers)
          const ok = policy !== 'closed' || (backend.ring ? !/^degraded/.test(status) || breaker !== 'open' : status === 'ready' && breaker !== 'open');
          return { ok, policy, redis: status, breaker, breakers: backend.ring ? lim.breakerStates() : undefined };
        },
      }),
    },
    LimiterLifecycle,
  ],
  exports: [RATE_LIMITER, LIMITS_MIDDLEWARE, LimitMetrics, LIMITS_HOOKS, USAGE_RECORDER, LIMITER_READINESS, QUEUE_SHARE, NODE_GUARD, TENANT_BULKHEAD],
})
export class LimitsModule {}
