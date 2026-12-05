// createLimiter(kind, deps): LIMITER_ALGORITHM picks the algorithm; every one is a drop-in RateLimiter.
import type { Redis } from 'ioredis';
import type { RedisRouter } from '@eventpulse/redis';
import { MemoryLimiter, RedisLimiter } from './limiters.js';
import type { LimiterMetrics } from './metrics.js';
import { ALGORITHMS } from './types.js';
import type { Algorithm, Clock, RateLimiter } from './types.js';

export type LimiterDeps =
  | { backend: 'redis'; redis: Redis | RedisRouter; metrics?: LimiterMetrics; testClock?: Clock }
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
