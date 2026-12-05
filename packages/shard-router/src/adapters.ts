// Read adapters for the Stage 5 caches (step 5c): the same read() shape as packages/pg ReadRouter, so
// packages/tenant-config and packages/tenant-auth load through the shards without knowing about them.
import type { ReadOpts, RoutedResult } from '@eventpulse/pg';
import type { KeyIndex } from './directory.js';
import type { TenantDb } from './tenant-db.js';
import { NotPlacedError } from './types.js';

export interface ReadsLike {
  read<R = Record<string, any>>(sql: string, params: unknown[], opts: ReadOpts<R>): Promise<RoutedResult<R>>;
}

const empty = <R>(): RoutedResult<R> => ({ rows: [], rowCount: 0, source: 'primary', reason: 'not_found' });

/** For queries whose $1 is the tenant id (the config snapshot): the tenant's shard; a tenant without placement is unknown. */
export function tenantScopedReads(db: TenantDb): ReadsLike {
  return {
    async read<R>(sql: string, params: unknown[], opts: ReadOpts<R>): Promise<RoutedResult<R>> {
      try {
        return await db.read<R>(String(params[0]), sql, params, opts);
      } catch (e) {
        if (e instanceof NotPlacedError) return empty<R>();
        throw e;
      }
    },
  };
}

/**
 * For the API key lookup ($1 = the key hash): api_key_index (directory, global) gives the tenant, then the key row is
 * read on the tenant's shard (revocation and the tenant's config version live there). No index row = unknown key.
 * Without a key index (no directory): the single database, as before.
 */
export function apiKeyReads(db: TenantDb, keys: KeyIndex | null): ReadsLike {
  return {
    async read<R>(sql: string, params: unknown[], opts: ReadOpts<R>): Promise<RoutedResult<R>> {
      if (!keys) return db.read<R>('', sql, params, opts);
      const idx = await keys.lookup(String(params[0]));
      if (!idx) return empty<R>();
      try {
        return await db.read<R>(idx.tenantId, sql, params, opts);
      } catch (e) {
        if (e instanceof NotPlacedError) return empty<R>();
        throw e;
      }
    },
  };
}
