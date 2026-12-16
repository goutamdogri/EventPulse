// createLimiter(kind, deps): LIMITER_ALGORITHM picks the algorithm; every one is a drop-in RateLimiter.
import type { Redis } from 'ioredis';
import { MemoryLimiter, RedisLimiter } from './limiters.js';
import type { LimiterMetrics } from './metrics.js';
import { ALGORITHMS } from './types.js';
import type { Algorithm, Clock, RateLimiter } from './types.js';

export type LimiterDeps =
  | { backend: 'redis'; redis: Redis; metrics?: LimiterMetrics; testClock?: Clock }
  | { backend: 'memory'; clock?: Clock; maxKeys?: number; metrics?: LimiterMetrics };

export function createLimiter(kind: Algorithm, deps: LimiterDeps): RateLimiter {
  if (!(ALGORITHMS as readonly string[]).includes(kind)) throw new Error(`unknown limiter algorithm "${kind}" (${ALGORITHMS.join(', ')})`);
  return deps.backend === 'redis'
    ? new RedisLimiter(kind, deps.redis, { metrics: deps.metrics, testClock: deps.testClock })
    : new MemoryLimiter(kind, { clock: deps.clock, maxKeys: deps.maxKeys, metrics: deps.metrics });
}

export interface LimiterEnvConfig {
  algorithm: Algorithm;
}

/** LIMITER_ALGORITHM = token (default) | fixed | sliding | sliding-log. */
export function limiterConfigFromEnv(env: Record<string, string | undefined> = process.env): LimiterEnvConfig {
  const v = env.LIMITER_ALGORITHM || 'token';
  if (!(ALGORITHMS as readonly string[]).includes(v)) throw new Error(`LIMITER_ALGORITHM must be one of ${ALGORITHMS.join(', ')}, got "${v}"`);
  return { algorithm: v as Algorithm };
}

export interface LimiterClockConfig {
  /** redis (default, production): the scripts read Redis TIME. app: TESTS / EXPERIMENT R12 ONLY, see below. */
  clock: 'redis' | 'app';
  /** Added to this node's clock when clock = app (emulates a node whose clock is off); ignored with redis. */
  skewMs: number;
}

/**
 * LIMITER_CLOCK = redis (default) | app, LIMITER_CLOCK_SKEW_MS (default 0, only with app). Experiment R12 (clock
 * skew): `app` loads the TEST variant of the script and sends this node's own time (Date.now() + skew) as ARGV[4], as
 * a limiter that trusts each node's clock would. Never for production: refused when NODE_ENV=production.
 */
export function limiterClockFromEnv(env: Record<string, string | undefined> = process.env): LimiterClockConfig {
  const clock = env.LIMITER_CLOCK || 'redis';
  if (clock !== 'redis' && clock !== 'app') throw new Error(`LIMITER_CLOCK must be redis or app, got "${clock}"`);
  const skewMs = Number(env.LIMITER_CLOCK_SKEW_MS ?? 0);
  if (!Number.isInteger(skewMs) || Math.abs(skewMs) > 3_600_000) throw new Error(`LIMITER_CLOCK_SKEW_MS must be an integer within +-3600000, got "${env.LIMITER_CLOCK_SKEW_MS}"`);
  if (clock === 'app' && env.NODE_ENV === 'production') throw new Error('LIMITER_CLOCK=app is for experiments only (refused with NODE_ENV=production)');
  return { clock, skewMs };
}

/** The clock LIMITER_CLOCK=app passes to the scripts (undefined = Redis TIME). */
export function appClockOf(c: LimiterClockConfig): Clock | undefined {
  return c.clock === 'app' ? { now: () => Date.now() + c.skewMs } : undefined;
}
