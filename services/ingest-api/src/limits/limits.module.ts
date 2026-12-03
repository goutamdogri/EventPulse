// S5-F1 (step 4) wiring: the limiter (its own hot Redis client on "ep-main", the same REDIS_* settings as the
// idempotency store; limiter keys must never be evicted) and the limits middleware that bootstrap.ts installs
// before the body parser.
import { Global, Inject, Injectable, Logger, Module } from '@nestjs/common';
import type { OnApplicationShutdown } from '@nestjs/common';
import type { Redis } from 'ioredis';
import { Registry } from '@prometheus-io/client';
import { RedisMetrics, closeRedis, createRedis } from '@eventpulse/redis';
import { LeaseLimiter, LimiterMetrics, RedisLeaseSource, createLimiter } from '@eventpulse/ratelimit';
import type { RateLimiter } from '@eventpulse/ratelimit';
import type { TenantCaches } from '@eventpulse/config-invalidator';
import { CONFIG } from '../config.js';
import type { AppConfig } from '../config.js';
import { TENANT_CACHES } from '../tenant-cache/tenant-cache.module.js';
import { LimitMetrics } from './limit-metrics.js';
import { limitsMiddleware } from './limits.middleware.js';

export const LIMITER_REDIS = Symbol('LIMITER_REDIS');
export const RATE_LIMITER = Symbol('RATE_LIMITER');
export const LIMITS_MIDDLEWARE = Symbol('LIMITS_MIDDLEWARE');

export function createRateLimiter(cfg: AppConfig, redis: Redis, metrics: LimiterMetrics): RateLimiter {
  const r = cfg.rateLimit;
  if (r.lease.mode === 'lease') return new LeaseLimiter({ source: new RedisLeaseSource(redis), size: r.lease.size, ttlMs: r.lease.ttlMs, metrics });
  return createLimiter(r.algorithm, { backend: 'redis', redis, metrics });
}

@Injectable()
class LimiterLifecycle implements OnApplicationShutdown {
  constructor(@Inject(LIMITER_REDIS) private readonly redis: Redis) {}
  async onApplicationShutdown() {
    await closeRedis(this.redis);
  }
}

@Global()
@Module({
  providers: [
    {
      provide: LIMITER_REDIS,
      inject: [CONFIG, RedisMetrics],
      useFactory: (cfg: AppConfig, m: RedisMetrics) => {
        const c = createRedis(cfg.idempotency.redis, { profile: 'hot', name: 'limiter', metrics: m, log: new Logger('Limiter'), lazyConnect: !cfg.rateLimit.enabled });
        c.on('error', () => undefined);
        return c;
      },
    },
    { provide: LimiterMetrics, inject: [Registry], useFactory: (r: Registry) => new LimiterMetrics(r) },
    { provide: LimitMetrics, inject: [Registry], useFactory: (r: Registry) => new LimitMetrics(r) },
    {
      provide: RATE_LIMITER,
      inject: [CONFIG, LIMITER_REDIS, LimiterMetrics],
      useFactory: createRateLimiter,
    },
    {
      provide: LIMITS_MIDDLEWARE,
      inject: [CONFIG, TENANT_CACHES, RATE_LIMITER, LimitMetrics],
      useFactory: (cfg: AppConfig, caches: TenantCaches, limiter: RateLimiter, metrics: LimitMetrics) => {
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
          onLimiterError: (e) => {
            if (Date.now() - lastLog > 5_000) {
              lastLog = Date.now();
              log.warn(`limiter unavailable (${(e as Error).message}): letting requests through (fail open)`);
            }
          },
        });
      },
    },
    LimiterLifecycle,
  ],
  exports: [RATE_LIMITER, LIMITS_MIDDLEWARE, LimitMetrics],
})
export class LimitsModule {}
