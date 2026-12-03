import { ChainResolver, PgKeyResolver, StaticKeyResolver, UnauthorizedError, authenticate, bearerKey, hashKey, isReservedTenant, parseApiKeys, resolverFor } from './index.js';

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
});
