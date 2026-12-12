// Process-wide cache settings from the environment (step 2b): what every cache of a service shares.
//
//   CACHE_MODE                    naive | singleflight | full (default; R6)
//   CACHE_L2                      redis (default) | off (L1 only)
//   REDIS_CACHE_URL               redis-cache (default redis://localhost:6390; REDIS_CACHE_VIA_TOXIPROXY etc. as
//                                 in packages/redis with the REDIS_CACHE_ prefix). Always the hot profile.
//   CACHE_L1_MAX_ENTRIES          per cache (default 10000)
//   CACHE_ORIGIN_CONCURRENCY      origin loads at once per cache and process (default 16)
//   CACHE_ORIGIN_TIMEOUT_MS       one origin load (default 2000)
//   CACHE_ORIGIN_QUEUE_TIMEOUT_MS wait for an origin slot (default 1000)
//
// Also read (Stage 7 config docs):
//   CACHE_ORIGIN_QUEUE_TIMEOUT_MS   max wait for an origin slot (CACHE_ORIGIN_CONCURRENCY) before a miss fails fast
import { redisConfigFromEnv } from '@eventpulse/redis';
import type { RedisConfig } from '@eventpulse/redis';
import { CACHE_DEFAULTS, cacheModePreset, parseCacheMode } from './options.js';
import type { CacheAsideOptions, CacheMode } from './options.js';
import { configError } from '@eventpulse/lifecycle';

type Env = Record<string, string | undefined>;

export interface CacheEnvConfig {
  mode: CacheMode;
  l2: 'redis' | 'off';
  redis: RedisConfig;
  l1MaxEntries: number;
  originConcurrency: number;
  originTimeoutMs: number;
  originQueueTimeoutMs: number;
}

function int(env: Env, k: string, d: number, min: number): number {
  const raw = env[k];
  if (raw === undefined || raw === '') return d;
  const v = Number(raw);
  if (!Number.isInteger(v) || v < min) configError(`${k} must be an integer >= ${min}, got "${raw}"`);
  return v;
}

/** A TTL-ish number from env (ms), or a fraction like the jitter. */
export function envNumber(env: Env, k: string, d: number, min: number, max = Number.MAX_SAFE_INTEGER): number {
  const raw = env[k];
  if (raw === undefined || raw === '') return d;
  const v = Number(raw);
  if (!Number.isFinite(v) || v < min || v > max) configError(`${k} must be a number in [${min}, ${max}], got "${raw}"`);
  return v;
}

export function cacheConfigFromEnv(env: Env = process.env): CacheEnvConfig {
  const l2 = env.CACHE_L2 || 'redis';
  if (l2 !== 'redis' && l2 !== 'off') configError(`CACHE_L2 must be redis or off, got "${l2}"`);
  return {
    mode: parseCacheMode(env.CACHE_MODE),
    l2,
    redis: redisConfigFromEnv(env, 'REDIS_CACHE', { url: 'redis://localhost:6390' }),
    l1MaxEntries: int(env, 'CACHE_L1_MAX_ENTRIES', 10_000, 1),
    originConcurrency: int(env, 'CACHE_ORIGIN_CONCURRENCY', CACHE_DEFAULTS.originConcurrency, 1),
    originTimeoutMs: int(env, 'CACHE_ORIGIN_TIMEOUT_MS', CACHE_DEFAULTS.originTimeoutMs, 1),
    originQueueTimeoutMs: int(env, 'CACHE_ORIGIN_QUEUE_TIMEOUT_MS', CACHE_DEFAULTS.originQueueTimeoutMs, 0),
  };
}

/** The options every cache of the process shares (mode preset applied; jitter overridable per cache). */
export function sharedCacheOptions(c: CacheEnvConfig, jitter: number = CACHE_DEFAULTS.jitter): Omit<CacheAsideOptions<never>, 'name' | 'l1' | 'ttlMs' | 'negativeTtlMs' | 'staleMaxAgeMs' | 'load'> {
  return {
    ...CACHE_DEFAULTS,
    ...cacheModePreset(c.mode, jitter),
    originConcurrency: c.originConcurrency,
    originTimeoutMs: c.originTimeoutMs,
    originQueueTimeoutMs: c.originQueueTimeoutMs,
  };
}
