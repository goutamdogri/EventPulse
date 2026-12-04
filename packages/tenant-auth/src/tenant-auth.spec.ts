import { MemoryL2, cacheConfigFromEnv } from '@eventpulse/cache';
import { API_KEY_SQL, ChainResolver, PgKeyResolver, apiKeyCacheConfigFromEnv, createApiKeyCache, StaticKeyResolver, UnauthorizedError, authenticate, bearerKey, hashKey, isReservedTenant, parseApiKeys, resolverFor } from './index.js';

const fakePool = (rows: Record<string, string>) => {
  const calls: string[] = [];
  return {
    calls,
    async query(_sql: string, [h]: [string]) {
      calls.push(h);
      const t = Object.entries(rows).find(([k]) => hashKey(k) === h)?.[1];
      return { rows: t ? [{ tenant_id: t }] : [] } as any;
    },
  };
};

describe('tenant auth', () => {
  it('Bearer only; printable, bounded keys', () => {
    expect(bearerKey('Bearer abc')).toBe('abc');
    expect([bearerKey(undefined), bearerKey('abc'), bearerKey('Basic abc'), bearerKey('Bearer a b'), bearerKey(`Bearer ${'x'.repeat(300)}`)]).toEqual([null, null, null, null, null]);
  });

  it('API_KEYS parsing', () => {
    expect([...parseApiKeys('k1:t1, k2:t2')]).toEqual([['k1', 't1'], ['k2', 't2']]);
    expect(() => parseApiKeys('k1')).toThrow(/Bad API_KEYS/);
  });

  it('Postgres resolver: looks up the hash, never the key; caches hits and misses with their TTLs', async () => {
    let now = 0;
    const pool = fakePool({ good: 'acme' });
    const r = new PgKeyResolver(pool, { ttlMs: 1000, negativeTtlMs: 100, now: () => now });
    expect(await r.resolve('good')).toBe('acme');
    expect(await r.resolve('good')).toBe('acme');
    expect(await r.resolve('bad')).toBeNull();
    expect(await r.resolve('bad')).toBeNull();
    expect(pool.calls).toEqual([hashKey('good'), hashKey('bad')]);
    expect(pool.calls.every((c) => /^[0-9a-f]{64}$/.test(c))).toBe(true);
    now = 150; // negative entry expired, positive not
    await r.resolve('bad');
    await r.resolve('good');
    expect(r.lookups).toBe(3);
  });

  it('authenticate: tenant from the key only; anything else is Unauthorized', async () => {
    const r = new ChainResolver([new PgKeyResolver(fakePool({ a: 'ta' })), new StaticKeyResolver(new Map([['b', 'tb']]))]);
    expect(await authenticate(r, 'Bearer a')).toBe('ta');
    expect(await authenticate(r, 'Bearer b')).toBe('tb');
    await expect(authenticate(r, 'Bearer c')).rejects.toBeInstanceOf(UnauthorizedError);
    await expect(authenticate(r, undefined)).rejects.toBeInstanceOf(UnauthorizedError);
  });

  it('resolverFor: env needs API_KEYS, postgres needs a pool', () => {
    expect(() => resolverFor('env', {})).toThrow(/API_KEYS/);
    expect(() => resolverFor('postgres', {})).toThrow(/DATABASE_URL/);
    expect(isReservedTenant('__probe')).toBe(true);
  });

  it('revoked key: a negative answer with the tenant version, cached after the invalidation that announced it', async () => {
    const state = { revoked: false, version: 4 };
    const calls: unknown[] = [];
    const pool = {
      async query(sql: string, params: unknown[]) {
        calls.push(params[0]);
        expect(sql).toBe(API_KEY_SQL);
        return { rows: [{ tenant_id: 'acme', revoked: state.revoked, config_version: state.version }] } as any;
      },
    };
    const l2 = new MemoryL2();
    const cache = createApiKeyCache(pool, { ...cacheConfigFromEnv({}), l2: 'redis' }, apiKeyCacheConfigFromEnv({}), { l2 });
    const r = new PgKeyResolver(pool, { cache });
    expect(await r.resolve('k')).toBe('acme');
    state.revoked = true;
    state.version = 5;
    await cache.invalidate(hashKey('k'), 5); // config.changed kind=api_key, version 5
    expect(await r.resolve('k')).toBeNull();
    expect(await r.resolve('k')).toBeNull(); // cached negative (version 5 passes the guard)
    expect(calls).toHaveLength(2);
    expect(JSON.parse(l2.data.get(`key:${hashKey('k')}`)!.v)).toMatchObject({ neg: 1, ver: 5 });
  });

  it('penetration: 10 000 random keys, each tried twice -> at most one query per key, L1 bounded', async () => {
    const pool = fakePool({});
    const r = new PgKeyResolver(pool, { maxEntries: 1000 });
    const keys = Array.from({ length: 10_000 }, (_, i) => `random-${i}-${Math.random()}`);
    for (const k of keys) await Promise.all([r.resolve(k), r.resolve(k)]);
    expect(pool.calls.length).toBeLessThan(10_001);
    expect(r.lookups).toBe(10_000);
    expect(r.cache.stats().l1Entries).toBeLessThanOrEqual(1000);
  });

  it('AUTH_CACHE_TTL_MS=0: no caching, a revoke is seen by the next request', async () => {
    expect(apiKeyCacheConfigFromEnv({ AUTH_CACHE_TTL_MS: '0' }).ttlMs).toBe(0);
    let revoked = false;
    const pool = { query: async () => ({ rows: [{ tenant_id: 't1', revoked, config_version: 1 }] }) } as any;
    const r = new PgKeyResolver(pool, { ttlMs: 0 });
    expect(await r.resolve('k')).toBe('t1');
    expect(await r.resolve('k')).toBe('t1');
    revoked = true;
    expect(await r.resolve('k')).toBeNull();
    expect(r.lookups).toBe(3);
  });

  it('cache env: AUTH_CACHE_TTL_MS / AUTH_NEG_TTL_MS / AUTH_CACHE_JITTER', () => {
    expect(apiKeyCacheConfigFromEnv({})).toEqual({ ttlMs: 30_000, negativeTtlMs: 5_000, jitter: 0.2 });
    expect(apiKeyCacheConfigFromEnv({ AUTH_CACHE_TTL_MS: '1000', AUTH_NEG_TTL_MS: '50', AUTH_CACHE_JITTER: '0' })).toEqual({ ttlMs: 1000, negativeTtlMs: 50, jitter: 0 });
    expect(() => apiKeyCacheConfigFromEnv({ AUTH_CACHE_JITTER: '1.5' })).toThrow(/AUTH_CACHE_JITTER/);
  });
});
