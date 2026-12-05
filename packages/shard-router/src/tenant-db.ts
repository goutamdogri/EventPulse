// TenantDb (Stage 6, step 5c, S6-F5): the ONE way a service reaches a tenant's rows.
//
//   ShardedTenantDb   through the ShardRouter: the tenant's placement picks the shard (pools per shard, step 2b reads
//                     per shard, scatter over every shard that holds data)
//   SingleTenantDb    one database (the core, s1) for every tenant: a service without a directory (DIRECTORY_URL unset
//                     and not derivable), and unit tests. Same interface, so the service code is the same.
//
// Every tenant-scoped query of every service goes through it (tests/sharding lint: no tenant table is read or
// written through the core pool).
import type { Pool, PoolClient } from 'pg';
import { beginTx } from '@eventpulse/pg';
import type { ReadOpts, ReadRouter, RoutedResult, TxOptions } from '@eventpulse/pg';
import type { ScatterMode, ScatterResult, ShardRouter } from './router.js';

export interface ShardPool {
  shardId: string;
  pool: Pool;
}

export interface TenantDb {
  readonly sharded: boolean;
  /** The shard id of the tenant's data (NotPlacedError when it has none). */
  shardOf(tenantId: string): Promise<string>;
  /** Transaction pool of the tenant's shard. */
  poolFor(tenantId: string): Promise<Pool>;
  /** A read on the tenant's shard with step 2b's routing (route + class). */
  read<R = Record<string, any>>(tenantId: string, sql: string, params: unknown[], opts: ReadOpts<R>): Promise<RoutedResult<R>>;
  /** A transaction on the tenant's shard. */
  withTx<T>(tenantId: string, fn: (c: PoolClient, shardId: string) => Promise<T>, opts?: TxOptions): Promise<T>;
  /** Every shard that holds data (active and draining), with its pool. */
  shardPools(): ShardPool[];
  poolOf(shardId: string): Pool;
  /**
   * Step 6b: `fn` on the tenant's shard pool, retried when the shard fences the write (EP002 frozen: wait and retry;
   * EP001 moved: refresh the placement, retry once on the new shard). fn must be a whole unit (its own transaction).
   */
  retryFenced<T>(tenantId: string, fn: (pool: Pool, shardId: string) => Promise<T>): Promise<T>;
  /** Step 6b: drop the cached placement of a tenant a shard reported moved (EP001) and refresh the map. */
  forget(tenantId: string): Promise<void>;
  /** The query on every shard (cross-tenant admin reads only). */
  scatter<R = Record<string, any>>(sql: string, params: unknown[], o?: { perShardTimeoutMs?: number; mode?: ScatterMode }): Promise<ScatterResult<R>>;
}

async function tx<T>(pool: Pool, fn: (c: PoolClient) => Promise<T>, opts: TxOptions = {}): Promise<T> {
  const c = await pool.connect();
  let broken = false;
  try {
    await beginTx(c, opts);
    const out = await fn(c);
    await c.query('COMMIT');
    return out;
  } catch (e) {
    try {
      await c.query('ROLLBACK');
    } catch {
      broken = true;
    }
    throw e;
  } finally {
    c.release(broken);
  }
}

export class SingleTenantDb implements TenantDb {
  readonly sharded = false;
  constructor(
    readonly pool: Pool,
    private readonly reads?: Pick<ReadRouter, 'read'>,
    readonly shardId = 's1',
  ) {}
  async shardOf(): Promise<string> {
    return this.shardId;
  }
  async poolFor(): Promise<Pool> {
    return this.pool;
  }
  async read<R = Record<string, any>>(_tenantId: string, sql: string, params: unknown[], opts: ReadOpts<R>): Promise<RoutedResult<R>> {
    if (this.reads) return this.reads.read<R>(sql, params, opts);
    const r = await this.pool.query(sql, params);
    return { rows: r.rows as R[], rowCount: r.rowCount, source: 'primary', reason: 'no_replica' };
  }
  withTx<T>(_tenantId: string, fn: (c: PoolClient, shardId: string) => Promise<T>, opts?: TxOptions): Promise<T> {
    return tx(this.pool, (c) => fn(c, this.shardId), opts);
  }
  retryFenced<T>(_tenantId: string, fn: (pool: Pool, shardId: string) => Promise<T>): Promise<T> {
    return fn(this.pool, this.shardId); // one database: nothing moves
  }
  async forget(): Promise<void> {}
  shardPools(): ShardPool[] {
    return [{ shardId: this.shardId, pool: this.pool }];
  }
  poolOf(): Pool {
    return this.pool;
  }
  async scatter<R = Record<string, any>>(sql: string, params: unknown[]): Promise<ScatterResult<R>> {
    const t = performance.now();
    const r = await this.pool.query(sql, params);
    return { rows: (r.rows as R[]).map((row) => ({ ...row, shard_id: this.shardId })), shards: [{ id: this.shardId, ok: true, ms: Math.round(performance.now() - t) }], partial: false };
  }
}

export class ShardedTenantDb implements TenantDb {
  readonly sharded = true;
  constructor(readonly router: ShardRouter) {}
  async shardOf(tenantId: string): Promise<string> {
    return (await this.router.resolve(tenantId)).shardId;
  }
  async poolFor(tenantId: string): Promise<Pool> {
    return this.router.pool(await this.shardOf(tenantId), 'txn');
  }
  read<R = Record<string, any>>(tenantId: string, sql: string, params: unknown[], opts: ReadOpts<R>): Promise<RoutedResult<R>> {
    return this.router.read<R>(tenantId, sql, params, opts);
  }
  withTx<T>(tenantId: string, fn: (c: PoolClient, shardId: string) => Promise<T>, opts?: TxOptions): Promise<T> {
    return this.router.withTenantTx(tenantId, (c, s) => fn(c, s.shardId), opts);
  }
  retryFenced<T>(tenantId: string, fn: (pool: Pool, shardId: string) => Promise<T>): Promise<T> {
    return this.router.retryFenced(tenantId, (pool, s) => fn(pool, s.shardId));
  }
  forget(tenantId: string): Promise<void> {
    return this.router.forget(tenantId);
  }
  shardPools(): ShardPool[] {
    return this.router
      .shards()
      .filter((s) => s.state === 'active' || s.state === 'draining')
      .map((s) => ({ shardId: s.shardId, pool: this.router.pool(s.shardId, 'txn') }));
  }
  poolOf(shardId: string): Pool {
    return this.router.pool(shardId, 'txn');
  }
  scatter<R = Record<string, any>>(sql: string, params: unknown[], o?: { perShardTimeoutMs?: number; mode?: ScatterMode }): Promise<ScatterResult<R>> {
    return this.router.scatter<R>(sql, params, o);
  }
}
