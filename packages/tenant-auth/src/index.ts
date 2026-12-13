// API key -> tenant (S4-F8), shared by ingest-api and query-api.
//
//   Authorization: Bearer <key>      the only way a request names its tenant: no endpoint takes a tenant parameter
//   api_keys (Postgres)              key_hash = sha256(key) hex -> tenant_id (db/migrations/0010_api_keys.sql); keys
//                                    are never stored in clear. Revoked keys (revoked_at set) do not resolve.
//   cache (S5-F5)                    packages/cache, key key:{sha256}: L1 + redis-cache, positive answers for
//                                    AUTH_CACHE_TTL_MS (30 s) +- 20 %, negative ones for AUTH_NEG_TTL_MS (5 s), so a
//                                    burst of bad keys does not become a burst of queries. A revocation is pushed by
//                                    config.changed (kind api_key, ConfigInvalidator) and takes effect within the
//                                    invalidation lag; the TTL bounds it if that event is lost.
//   static                           API_KEYS=key:tenant,... (the Stage 1-3 mechanism), for tests and as a fallback
//
// Reserved tenants (RESERVED_TENANTS, "__probe" for the freshness prober) are real tenants for auth, but are left
// out of tenant-facing metrics and of the audit.
//
// API key environment (S4-F8; Stage 7 config docs):
//   API_KEYS            key:tenant,... the static keys (AUTH_SOURCE=env, or the fallback of postgres); a secret
//   AUTH_CACHE_TTL_MS   API key lookups cached this long (default 30000)
//   AUTH_CACHE_JITTER   TTL jitter fraction (default 0.2)

import { createHash } from 'node:crypto';
import type { Pool } from 'pg';
import type { ReadRouter } from '@eventpulse/pg';
import { CacheAside, envNumber, sharedCacheOptions } from '@eventpulse/cache';
import type { CacheDeps, CacheEnvConfig } from '@eventpulse/cache';
import { configError } from '@eventpulse/lifecycle';

export const PROBE_TENANT = '__probe';
export const RESERVED_TENANTS: readonly string[] = [PROBE_TENANT];
export const isReservedTenant = (t: string) => RESERVED_TENANTS.includes(t);

export const hashKey = (key: string) => createHash('sha256').update(key, 'utf8').digest('hex');

/** "Bearer <key>" -> key, or null. */
export function bearerKey(header: string | undefined | null): string | null {
  const m = header?.match(/^Bearer ([\x21-\x7e]{1,256})$/);
  return m ? m[1] : null;
}

/** API_KEYS=key:tenant,... */
export function parseApiKeys(s: string | undefined): Map<string, string> {
  const m = new Map<string, string>();
  for (const pair of (s ?? '').split(',').map((x) => x.trim()).filter(Boolean)) {
    const i = pair.indexOf(':');
    const key = i > 0 ? pair.slice(0, i).trim() : '';
    const tenant = i > 0 ? pair.slice(i + 1).trim() : '';
    if (!key || !tenant) configError(`Bad API_KEYS entry: "${pair}"`);
    m.set(key, tenant);
  }
  return m;
}

export interface KeyResolver {
  /** The tenant of this key, or null (unknown or revoked). Throws when the store is unreachable. */
  resolve(key: string): Promise<string | null>;
}

export class StaticKeyResolver implements KeyResolver {
  constructor(private readonly keys: ReadonlyMap<string, string>) {}
  async resolve(key: string) {
    return this.keys.get(key) ?? null;
  }
}

export const API_KEY_CACHE = 'key';

/**
 * One statement: the key's tenant and the tenant's config_version. A revoked key is a negative answer WITH the
 * version, so it is cached (negativeTtl) right after the invalidation that announced the revocation.
 */
export const API_KEY_SQL = `SELECT k.tenant_id, k.revoked_at IS NOT NULL AS revoked, t.config_version
  FROM api_keys k JOIN tenants t USING (tenant_id) WHERE k.key_hash = $1`;

export interface ApiKeyCacheConfig {
  ttlMs: number;
  negativeTtlMs: number;
  jitter: number;
}

type Env = Record<string, string | undefined>;

/** AUTH_CACHE_TTL_MS (30 s; 0 = no caching, every request reads Postgres), AUTH_NEG_TTL_MS (5 s), AUTH_CACHE_JITTER (0.2). */
export function apiKeyCacheConfigFromEnv(env: Env = process.env): ApiKeyCacheConfig {
  return {
    ttlMs: envNumber(env, 'AUTH_CACHE_TTL_MS', 30_000, 0),
    negativeTtlMs: envNumber(env, 'AUTH_NEG_TTL_MS', 5_000, 1),
    jitter: envNumber(env, 'AUTH_CACHE_JITTER', 0.2, 0, 0.99),
  };
}

/**
 * key:{sha256(key)} -> tenant id | null. Stale-while-error is off: a key must never outlive a failing store.
 * ttlMs 0 = no caching (no L1, no L2; single-flight and the origin cap still apply): every request reads Postgres.
 */
/** Anything with packages/pg ReadRouter's read(). */
export type KeyReads = Pick<ReadRouter, 'read'>;
const isReads = (q: Pick<Pool, 'query'> | KeyReads): q is KeyReads => typeof (q as KeyReads).read === 'function';

/**
 * S6-F2: with a ReadRouter the lookup is a TOLERANT read (route auth.api_key) that
 *   - confirms "no such key" on the primary (a key created a moment ago must authenticate at once), and
 *   - never accepts a tenant version older than the last invalidation announced (a revocation the replica has not
 *     replayed yet is read from the primary).
 */
async function keyRow(q: Pick<Pool, 'query'> | KeyReads, hash: string, minVersion: number): Promise<Record<string, any> | undefined> {
  if (!isReads(q)) return (await q.query(API_KEY_SQL, [hash])).rows[0];
  const r = await q.read(API_KEY_SQL, [hash], {
    route: 'auth.api_key',
    class: 'tolerant',
    minVersion,
    versionOf: (row: Record<string, any>) => Number(row.config_version ?? 0),
    primaryOnEmpty: true,
  });
  return r.rows[0] as Record<string, any> | undefined;
}

export function createApiKeyCache(pool: Pick<Pool, 'query'> | KeyReads, shared: CacheEnvConfig, c: ApiKeyCacheConfig, deps: CacheDeps = {}, clock?: { now(): number }): CacheAside<string> {
  const off = c.ttlMs === 0;
  return new CacheAside<string>(
    {
      ...sharedCacheOptions(shared, c.jitter),
      ...(off ? { crossNodeLease: false as const } : {}),
      name: API_KEY_CACHE,
      l1: off ? false : { maxEntries: shared.l1MaxEntries, ttlMs: c.ttlMs },
      ttlMs: c.ttlMs,
      negativeTtlMs: c.negativeTtlMs,
      staleMaxAgeMs: 0,
      refreshAhead: false,
      clock,
      load: async (hash, ctx) => {
        const row = await keyRow(pool, hash, ctx.minVersion);
        if (!row) return null;
        return { value: row.revoked ? null : (row.tenant_id as string), version: Number(row.config_version ?? 0) };
      },
    },
    off ? { metrics: deps.metrics } : deps,
  );
}

export interface PgResolverOptions {
  ttlMs?: number;
  negativeTtlMs?: number;
  /** Entries kept at most (a flood of random keys must not grow the cache without bound). */
  maxEntries?: number;
  now?: () => number;
  /** A cache built by createApiKeyCache (L2, metrics, invalidation); the options above build an L1-only one. */
  cache?: CacheAside<string>;
}

const L1_ONLY: CacheEnvConfig = {
  mode: 'singleflight',
  l2: 'off',
  redis: undefined as never,
  l1MaxEntries: 10_000,
  originConcurrency: 16,
  originTimeoutMs: 2_000,
  originQueueTimeoutMs: 1_000,
};

/** api_keys in Postgres behind the key:{sha256} cache. Throws (CacheOriginError / CacheOverloadError) when the store fails. */
export class PgKeyResolver implements KeyResolver {
  readonly cache: CacheAside<string>;

  constructor(pool: Pick<Pool, 'query'>, o: PgResolverOptions = {}) {
    this.cache =
      o.cache ??
      createApiKeyCache(
        pool,
        { ...L1_ONLY, l1MaxEntries: o.maxEntries ?? 10_000 },
        { ttlMs: o.ttlMs ?? 30_000, negativeTtlMs: o.negativeTtlMs ?? 5_000, jitter: 0.2 },
        {},
        o.now ? { now: o.now } : undefined,
      );
  }

  resolve(key: string): Promise<string | null> {
    return this.cache.get(hashKey(key));
  }

  /** Origin (Postgres) lookups so far. */
  get lookups(): number {
    const c = this.cache.stats().counters;
    return (c.origin_found ?? 0) + (c.origin_not_found ?? 0) + (c.origin_error ?? 0) + (c.origin_timeout ?? 0);
  }
}

/** The first resolver that knows the key wins (e.g. Postgres, then the static map). */
export class ChainResolver implements KeyResolver {
  constructor(private readonly resolvers: readonly KeyResolver[]) {}
  async resolve(key: string) {
    for (const r of this.resolvers) {
      const t = await r.resolve(key);
      if (t) return t;
    }
    return null;
  }
}

export class UnauthorizedError extends Error {
  readonly name = 'UnauthorizedError';
  constructor() {
    super('Missing or invalid API key');
  }
}

/** The tenant of an Authorization header; UnauthorizedError when there is none. */
export async function authenticate(resolver: KeyResolver, authorization: string | undefined | null): Promise<string> {
  const key = bearerKey(authorization);
  if (!key) throw new UnauthorizedError();
  const tenant = await resolver.resolve(key);
  if (!tenant) throw new UnauthorizedError();
  return tenant;
}

export const AUTH_SOURCES = ['postgres', 'env'] as const;
export type AuthSource = (typeof AUTH_SOURCES)[number];

/** AUTH_SOURCE=postgres (api_keys, with API_KEYS as a fallback when set) | env (API_KEYS only). */
export function resolverFor(source: AuthSource, deps: { pool?: Pick<Pool, 'query'>; apiKeys?: ReadonlyMap<string, string>; ttlMs?: number; negativeTtlMs?: number; cache?: CacheAside<string> }): KeyResolver {
  const statik = deps.apiKeys && deps.apiKeys.size > 0 ? new StaticKeyResolver(deps.apiKeys) : undefined;
  if (source === 'env') {
    if (!statik) configError('AUTH_SOURCE=env needs API_KEYS=key:tenant,...');
    return statik;
  }
  if (!deps.pool) configError('AUTH_SOURCE=postgres needs DATABASE_URL');
  const pg = new PgKeyResolver(deps.pool, { ttlMs: deps.ttlMs, negativeTtlMs: deps.negativeTtlMs, cache: deps.cache });
  return statik ? new ChainResolver([pg, statik]) : pg;
}
