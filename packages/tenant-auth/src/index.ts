// API key -> tenant (S4-F8), shared by ingest-api and query-api.
//
//   Authorization: Bearer <key>      the only way a request names its tenant: no endpoint takes a tenant parameter
//   api_keys (Postgres)              key_hash = sha256(key) hex -> tenant_id (db/migrations/0010_api_keys.sql); keys
//                                    are never stored in clear. Revoked keys (revoked_at set) do not resolve.
//   cache                            positive answers for AUTH_CACHE_TTL_MS (30 s), negative ones for a shorter time
//                                    (5 s), so a burst of bad keys does not become a burst of queries, and a newly
//                                    issued key works within seconds. A revocation takes effect within the TTL.
//   static                           API_KEYS=key:tenant,... (the Stage 1-3 mechanism), for tests and as a fallback
//
// Reserved tenants (RESERVED_TENANTS, "__probe" for the freshness prober) are real tenants for auth, but are left
// out of tenant-facing metrics and of the audit.

import { createHash } from 'node:crypto';
import type { Pool } from 'pg';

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
    if (!key || !tenant) throw new Error(`Bad API_KEYS entry: "${pair}"`);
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

export interface PgResolverOptions {
  ttlMs?: number;
  negativeTtlMs?: number;
  /** Entries kept at most (a flood of random keys must not grow the cache without bound). */
  maxEntries?: number;
  now?: () => number;
}

/** api_keys in Postgres, behind a TTL cache keyed by the key's hash. */
export class PgKeyResolver implements KeyResolver {
  private readonly cache = new Map<string, { tenant: string | null; until: number }>();
  private readonly ttl: number;
  private readonly negTtl: number;
  private readonly max: number;
  private readonly now: () => number;
  lookups = 0;

  constructor(private readonly pool: Pick<Pool, 'query'>, o: PgResolverOptions = {}) {
    this.ttl = o.ttlMs ?? 30_000;
    this.negTtl = o.negativeTtlMs ?? 5_000;
    this.max = o.maxEntries ?? 10_000;
    this.now = o.now ?? Date.now;
  }

  async resolve(key: string): Promise<string | null> {
    const h = hashKey(key);
    const now = this.now();
    const hit = this.cache.get(h);
    if (hit && hit.until > now) return hit.tenant;
    this.lookups++;
    const r = await this.pool.query('SELECT tenant_id FROM api_keys WHERE key_hash = $1 AND revoked_at IS NULL', [h]);
    const tenant: string | null = r.rows[0]?.tenant_id ?? null;
    if (this.cache.size >= this.max) this.cache.delete(this.cache.keys().next().value!); // oldest first
    this.cache.set(h, { tenant, until: now + (tenant ? this.ttl : this.negTtl) });
    return tenant;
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
export function resolverFor(source: AuthSource, deps: { pool?: Pick<Pool, 'query'>; apiKeys?: ReadonlyMap<string, string>; ttlMs?: number; negativeTtlMs?: number }): KeyResolver {
  const statik = deps.apiKeys && deps.apiKeys.size > 0 ? new StaticKeyResolver(deps.apiKeys) : undefined;
  if (source === 'env') {
    if (!statik) throw new Error('AUTH_SOURCE=env needs API_KEYS=key:tenant,...');
    return statik;
  }
  if (!deps.pool) throw new Error('AUTH_SOURCE=postgres needs DATABASE_URL');
  const pg = new PgKeyResolver(deps.pool, { ttlMs: deps.ttlMs, negativeTtlMs: deps.negativeTtlMs });
  return statik ? new ChainResolver([pg, statik]) : pg;
}
