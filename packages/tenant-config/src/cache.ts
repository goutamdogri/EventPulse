// Tenant config through the cache (S5-F5, step 2b): key cfg:{tenant} -> TenantSnapshot (config + effective limits +
// endpoint ids, version = tenants.config_version), loaded by ONE statement (snapshot.ts).
//
//   CFG_TTL_MS            300000 (5 min, PRD)       CFG_TTL_JITTER     0.2 (+-20 %)
//   CFG_NEG_TTL_MS        30000 (unknown tenant)    CFG_STALE_MAX_AGE_MS 900000 (Postgres failing: serve stale up to 15 min, then 503)
//
// Invalidation (config.changed, any kind but rule / api_key) is the primary path; the TTL is the safety net. A lost
// invalidation is therefore bounded by CFG_TTL_MS x (1 + jitter) = 6 min with the defaults.
// S6-F2: with a ReadRouter, a miss reads the replica (tolerant) but never accepts a version older than the last
// invalidation announced (LoadContext.minVersion): a lagging replica cannot hand back the replaced config.
import { CacheAside, envNumber, sharedCacheOptions } from '@eventpulse/cache';
import type { CacheDeps, CacheEnvConfig } from '@eventpulse/cache';
import { loadTenantSnapshot, loadTenantSnapshotRouted } from './snapshot.js';
import type { Queryable, SnapshotReads, TenantSnapshot } from './snapshot.js';

export const TENANT_CONFIG_CACHE = 'cfg';
export type TenantConfig = TenantSnapshot;

export interface TenantConfigCacheConfig {
  ttlMs: number;
  jitter: number;
  negativeTtlMs: number;
  staleMaxAgeMs: number;
}

type Env = Record<string, string | undefined>;

export function tenantConfigCacheConfigFromEnv(env: Env = process.env): TenantConfigCacheConfig {
  return {
    ttlMs: envNumber(env, 'CFG_TTL_MS', 300_000, 1),
    jitter: envNumber(env, 'CFG_TTL_JITTER', 0.2, 0, 0.99),
    negativeTtlMs: envNumber(env, 'CFG_NEG_TTL_MS', 30_000, 1),
    staleMaxAgeMs: envNumber(env, 'CFG_STALE_MAX_AGE_MS', 900_000, 0),
  };
}

/** Worst-case staleness when an invalidation is lost: the longest TTL a jittered entry can get. */
export const lostInvalidationBoundMs = (c: TenantConfigCacheConfig) => Math.ceil(c.ttlMs * (1 + c.jitter));

const isReads = (q: Queryable | SnapshotReads): q is SnapshotReads => typeof (q as SnapshotReads).read === 'function';

/** q: a pool (every load on it) or a packages/pg ReadRouter (S6-F2: tolerant, min-version aware loads). */
export function createTenantConfigCache(q: Queryable | SnapshotReads, shared: CacheEnvConfig, c: TenantConfigCacheConfig, deps: CacheDeps = {}): CacheAside<TenantConfig> {
  return new CacheAside<TenantConfig>(
    {
      ...sharedCacheOptions(shared, c.jitter),
      name: TENANT_CONFIG_CACHE,
      l1: { maxEntries: shared.l1MaxEntries, ttlMs: c.ttlMs },
      ttlMs: c.ttlMs,
      negativeTtlMs: c.negativeTtlMs,
      staleMaxAgeMs: c.staleMaxAgeMs,
      load: async (tenantId, ctx) => {
        const s = isReads(q) ? await loadTenantSnapshotRouted(q, tenantId, ctx.minVersion) : await loadTenantSnapshot(q, tenantId);
        return s && { value: s, version: s.version };
      },
    },
    deps,
  );
}
