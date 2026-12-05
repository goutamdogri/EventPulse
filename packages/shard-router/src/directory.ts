// DirectoryStore (Stage 6, step 5b, S6-F5): every read and write of pg-directory.
//
// Every change goes through change(): ONE transaction that
//   1. bumps shard_map_epoch (UPDATE ... RETURNING: also serializes concurrent changes),
//   2. runs the change itself (fn),
//   3. writes a directory_audit row,
//   4. enqueues config.changed kind=shard_map | ring with the new epoch (packages/outbox; the directory's relay
//      publishes it),
// and commits all of it or nothing. A change that turns out to be a no-op (fn returns NOOP: a tenant someone else
// placed first) rolls back: the epoch only moves when the map does.
import { randomUUID } from 'node:crypto';
import type { Pool, PoolClient } from 'pg';
import { CONTENT_TYPE_CONFIG_AVRO, DIRECTORY_AGGREGATE, HEADER_EVENT_ID, HEADER_KIND, HEADER_VERSION, TOPIC_CONFIG_CHANGED, enqueue } from '@eventpulse/outbox';
import type { ConfigChanged, DirectoryKind } from '@eventpulse/outbox';
import { beginTx, createPool } from '@eventpulse/pg';
import { DirectoryConflictError, DirectoryUnavailableError, SHARD_STATES, UnknownShardError, isUnavailable } from './types.js';
import type { Override, Placement, RawMap, ShardInfo, ShardState } from './types.js';

export const NOOP = Symbol('directory-noop');

export interface DirectoryStoreOptions {
  pool: Pool;
  /** config.changed encoder (ConfigChangedSerde.encode after init()). Without it changes are refused. */
  encode?: (e: ConfigChanged) => Buffer;
  topic?: string;
  /** NOTIFY outbox_new so the directory's relay publishes at once (default true). */
  notify?: boolean;
  statementTimeoutMs?: number;
}

export interface ChangeResult<T> {
  result: T;
  /** The new map epoch; null when the change was a no-op (nothing committed). */
  epoch: number | null;
}

export interface RingRow {
  ringId: string;
  membership: Record<string, unknown> & { epoch: number; ringId: string };
  addresses: Record<string, string>;
  epoch: number;
}

const SHARD_COLS = 'shard_id, dsn_txn, dsn_session, dsn_replica, weight::float8 AS weight, state';
const toShard = (r: any): ShardInfo => ({ shardId: r.shard_id, dsnTxn: r.dsn_txn, dsnSession: r.dsn_session, dsnReplica: r.dsn_replica ?? null, weight: Number(r.weight), state: r.state });
const toPlacement = (r: any): Placement => ({ tenantId: r.tenant_id, shardId: r.shard_id, epoch: Number(r.epoch), status: r.status });
const toOverride = (r: any): Override => ({ tenantId: r.tenant_id, shardId: r.shard_id, reason: r.reason, createdBy: r.created_by });

export class DirectoryStore {
  constructor(readonly o: DirectoryStoreOptions) {}

  /** Run one statement; connection failures become DirectoryUnavailableError. */
  async q<T = any>(sql: string, params: unknown[] = []): Promise<T[]> {
    try {
      return (await this.o.pool.query(sql, params)).rows as T[];
    } catch (e) {
      if (isUnavailable(e)) throw new DirectoryUnavailableError(`directory unavailable: ${(e as Error).message}`, e);
      throw e;
    }
  }

  // ------------------------------------------------------------------------------------------------------- reads
  async epoch(): Promise<number> {
    const r = await this.q<{ epoch: string }>('SELECT epoch FROM shard_map_epoch WHERE id = 1');
    return Number(r[0]?.epoch ?? 0);
  }

  /** The whole map in one REPEATABLE READ snapshot: epoch, shards, placements and overrides agree. */
  async loadMap(): Promise<RawMap> {
    let c: PoolClient;
    try {
      c = await this.o.pool.connect();
    } catch (e) {
      throw new DirectoryUnavailableError(`directory unavailable: ${(e as Error).message}`, e);
    }
    let broken = false;
    try {
      await c.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
      const [ep, shards, placements, overrides] = [
        await c.query('SELECT epoch FROM shard_map_epoch WHERE id = 1'),
        await c.query(`SELECT ${SHARD_COLS} FROM shards ORDER BY shard_id`),
        await c.query('SELECT tenant_id, shard_id, epoch, status FROM tenant_placement'),
        await c.query('SELECT tenant_id, shard_id, reason, created_by FROM tenant_override'),
      ];
      await c.query('COMMIT');
      return { epoch: Number(ep.rows[0]?.epoch ?? 0), shards: shards.rows.map(toShard), placements: placements.rows.map(toPlacement), overrides: overrides.rows.map(toOverride) };
    } catch (e) {
      broken = true;
      if (isUnavailable(e)) throw new DirectoryUnavailableError(`directory unavailable: ${(e as Error).message}`, e);
      throw e;
    } finally {
      c.release(broken);
    }
  }

  /** One tenant's placement and override (a router's cache miss). */
  async tenant(tenantId: string): Promise<{ placement: Placement | null; override: Override | null; epoch: number }> {
    const r = await this.q(
      `SELECT (SELECT epoch FROM shard_map_epoch WHERE id = 1) AS map_epoch,
              p.shard_id AS p_shard, p.epoch AS p_epoch, p.status AS p_status,
              o.shard_id AS o_shard, o.reason AS o_reason, o.created_by AS o_by
         FROM (SELECT $1::text AS t) x
         LEFT JOIN tenant_placement p ON p.tenant_id = x.t
         LEFT JOIN tenant_override o ON o.tenant_id = x.t`,
      [tenantId],
    );
    const row = r[0];
    return {
      epoch: Number(row.map_epoch),
      placement: row.p_shard ? { tenantId, shardId: row.p_shard, epoch: Number(row.p_epoch), status: row.p_status } : null,
      override: row.o_shard ? { tenantId, shardId: row.o_shard, reason: row.o_reason, createdBy: row.o_by } : null,
    };
  }

  async shards(): Promise<ShardInfo[]> {
    return (await this.q(`SELECT ${SHARD_COLS} FROM shards ORDER BY shard_id`)).map(toShard);
  }

  /** Tenants per shard (placements), for GET /admin/shards/map. */
  async counts(): Promise<Record<string, { active: number; migrating: number; overrides: number }>> {
    const rows = await this.q(
      `SELECT s.shard_id,
              count(p.*) FILTER (WHERE p.status = 'active')    AS active,
              count(p.*) FILTER (WHERE p.status = 'migrating') AS migrating,
              (SELECT count(*) FROM tenant_override o WHERE o.shard_id = s.shard_id) AS overrides
         FROM shards s LEFT JOIN tenant_placement p ON p.shard_id = s.shard_id
        GROUP BY s.shard_id ORDER BY s.shard_id`,
    );
    return Object.fromEntries(rows.map((r) => [r.shard_id, { active: Number(r.active), migrating: Number(r.migrating), overrides: Number(r.overrides) }]));
  }

  /** Tenants without a placement, out of `tenantIds`. */
  async unplaced(tenantIds: string[]): Promise<string[]> {
    const r = await this.q<{ t: string }>('SELECT t FROM unnest($1::text[]) t WHERE NOT EXISTS (SELECT 1 FROM tenant_placement p WHERE p.tenant_id = t)', [tenantIds]);
    return r.map((x) => x.t);
  }

  get keys(): KeyIndex {
    return new KeyIndex(this);
  }

  async rings(): Promise<RingRow[]> {
    const rows = await this.q('SELECT ring_id, membership, addresses, epoch FROM ring_membership ORDER BY ring_id');
    return rows.map((r) => ({ ringId: r.ring_id, membership: r.membership, addresses: r.addresses, epoch: Number(r.epoch) }));
  }

  /** max(ring epochs) and their sum: changes when any ring changes (the ring follower's cheap poll). */
  async ringsVersion(): Promise<string> {
    const r = await this.q("SELECT coalesce(string_agg(ring_id || ':' || epoch, ',' ORDER BY ring_id), '') AS v FROM ring_membership");
    return r[0]?.v ?? '';
  }

  async audit(limit = 50): Promise<{ id: number; at: Date; operator: string; action: string; epoch: number; detail: unknown }[]> {
    return (await this.q('SELECT id, at, operator, action, epoch, detail FROM directory_audit ORDER BY id DESC LIMIT $1', [limit])).map((r) => ({ ...r, id: Number(r.id), epoch: Number(r.epoch) }));
  }

  // ------------------------------------------------------------------------------------------------------ change
  /**
   * One directory change (see the header). fn gets the transaction and the new epoch; returning NOOP rolls back.
   * The event: kind shard_map, or ring (ring = { id, epoch }).
   */
  async change<T>(
    operator: string,
    action: string,
    detail: Record<string, unknown>,
    fn: (tx: PoolClient, epoch: number) => Promise<T | typeof NOOP>,
    event: { kind: DirectoryKind; ring?: { id: string; epoch: number } } = { kind: 'shard_map' },
  ): Promise<ChangeResult<T | null>> {
    if (!this.o.encode) throw new DirectoryUnavailableError('directory changes need the config.changed schema (registry unreachable at startup?)');
    let c: PoolClient;
    try {
      c = await this.o.pool.connect();
    } catch (e) {
      throw new DirectoryUnavailableError(`directory unavailable: ${(e as Error).message}`, e);
    }
    let broken = false;
    try {
      await beginTx(c, { statementTimeoutMs: this.o.statementTimeoutMs ?? 5_000 });
      const bumped = await c.query('UPDATE shard_map_epoch SET epoch = epoch + 1, changed_at = now() WHERE id = 1 RETURNING epoch, changed_at');
      const epoch = Number(bumped.rows[0].epoch);
      const result = await fn(c, epoch);
      if (result === NOOP) {
        await c.query('ROLLBACK');
        return { result: null, epoch: null };
      }
      await c.query('INSERT INTO directory_audit (operator, action, epoch, detail) VALUES ($1, $2, $3, $4)', [operator, action, epoch, JSON.stringify(detail)]);
      const eventId = randomUUID();
      const payload = this.o.encode({
        eventId,
        tenantId: DIRECTORY_AGGREGATE,
        version: epoch,
        changedAt: bumped.rows[0].changed_at,
        config: {},
        kind: event.kind,
        entityId: event.ring?.id ?? null,
        entityVersion: event.ring?.epoch ?? 0,
        entity: { action, ...detail },
      });
      await enqueue(
        c,
        {
          aggregateId: DIRECTORY_AGGREGATE,
          topic: this.o.topic ?? TOPIC_CONFIG_CHANGED,
          key: DIRECTORY_AGGREGATE,
          payload,
          headers: { [HEADER_EVENT_ID]: eventId, [HEADER_VERSION]: String(epoch), [HEADER_KIND]: event.kind, 'content-type': CONTENT_TYPE_CONFIG_AVRO },
        },
        { notify: this.o.notify ?? true },
      );
      await c.query('COMMIT');
      return { result: result as T, epoch };
    } catch (e) {
      try {
        await c.query('ROLLBACK');
      } catch {
        broken = true;
      }
      if (isUnavailable(e)) throw new DirectoryUnavailableError(`directory unavailable: ${(e as Error).message}`, e);
      throw e;
    } finally {
      c.release(broken);
    }
  }

  /**
   * Place a tenant on shardId if it has no placement yet. Idempotent and race-free: INSERT ... ON CONFLICT DO NOTHING
   * under the epoch row lock; a tenant placed concurrently by another node comes back as it is (no epoch bump).
   */
  async placeTenant(tenantId: string, shardId: string, operator: string): Promise<{ placement: Placement; created: boolean; epoch: number | null }> {
    const r = await this.change(operator, 'place_tenant', { tenant_id: tenantId, shard_id: shardId }, async (tx, epoch) => {
      const s = await tx.query('SELECT state FROM shards WHERE shard_id = $1', [shardId]);
      if (s.rowCount === 0) throw new UnknownShardError(shardId);
      if (s.rows[0].state !== 'active') throw new DirectoryConflictError(`shard ${shardId} is ${s.rows[0].state}: it takes no new tenants`);
      const ins = await tx.query("INSERT INTO tenant_placement (tenant_id, shard_id, epoch, status) VALUES ($1, $2, $3, 'active') ON CONFLICT (tenant_id) DO NOTHING RETURNING tenant_id, shard_id, epoch, status", [tenantId, shardId, epoch]);
      return ins.rowCount === 0 ? NOOP : toPlacement(ins.rows[0]);
    });
    if (r.result) return { placement: r.result, created: true, epoch: r.epoch };
    const existing = await this.tenant(tenantId);
    if (!existing.placement) throw new Error(`placement of ${tenantId} vanished`); // cannot happen: never deleted here
    return { placement: existing.placement, created: false, epoch: null };
  }

  /** Bootstrap (step 5c): place every given tenant that has no placement on shardId, in ONE change (one epoch). */
  async placeExisting(tenantIds: string[], shardId: string, operator: string): Promise<ChangeResult<number | null>> {
    return this.change(operator, 'bootstrap_placements', { shard_id: shardId, tenants: tenantIds.length }, async (tx, epoch) => {
      const s = await tx.query('SELECT state FROM shards WHERE shard_id = $1', [shardId]);
      if (s.rowCount === 0) throw new UnknownShardError(shardId);
      const r = await tx.query(
        "INSERT INTO tenant_placement (tenant_id, shard_id, epoch, status) SELECT t, $2, $3, 'active' FROM unnest($1::text[]) t ON CONFLICT (tenant_id) DO NOTHING",
        [tenantIds, shardId, epoch],
      );
      return (r.rowCount ?? 0) === 0 ? NOOP : (r.rowCount ?? 0);
    });
  }

  async registerShard(s: Omit<ShardInfo, 'state'> & { state?: ShardState }, operator: string): Promise<ChangeResult<ShardInfo | null>> {
    const state = s.state ?? 'spare';
    if (!(SHARD_STATES as readonly string[]).includes(state)) throw new DirectoryConflictError(`state: ${SHARD_STATES.join(' | ')}`);
    return this.change(operator, 'register_shard', { shard_id: s.shardId, weight: s.weight, state }, async (tx) => {
      const r = await tx.query(
        `INSERT INTO shards (shard_id, dsn_txn, dsn_session, dsn_replica, weight, state) VALUES ($1, $2, $3, $4, $5, $6)
         ON CONFLICT (shard_id) DO NOTHING RETURNING ${SHARD_COLS}`,
        [s.shardId, s.dsnTxn, s.dsnSession, s.dsnReplica, s.weight, state],
      );
      if (r.rowCount === 0) throw new DirectoryConflictError(`shard ${s.shardId} is already registered`);
      return toShard(r.rows[0]);
    });
  }

  async updateShard(shardId: string, patch: { weight?: number; state?: ShardState }, operator: string): Promise<ChangeResult<ShardInfo | null>> {
    if (patch.state && !(SHARD_STATES as readonly string[]).includes(patch.state)) throw new DirectoryConflictError(`state: ${SHARD_STATES.join(' | ')}`);
    if (patch.weight !== undefined && !(patch.weight > 0)) throw new DirectoryConflictError('weight must be > 0');
    return this.change(operator, 'update_shard', { shard_id: shardId, ...patch }, async (tx) => {
      const cur = await tx.query('SELECT state FROM shards WHERE shard_id = $1 FOR UPDATE', [shardId]);
      if (cur.rowCount === 0) throw new UnknownShardError(shardId);
      if (patch.state === 'retired') {
        const n = await tx.query('SELECT count(*)::int AS n FROM tenant_placement WHERE shard_id = $1', [shardId]);
        if (n.rows[0].n > 0) throw new DirectoryConflictError(`shard ${shardId} still holds ${n.rows[0].n} tenants: migrate them first`);
      }
      const r = await tx.query(
        `UPDATE shards SET weight = coalesce($2, weight), state = coalesce($3, state), updated_at = now() WHERE shard_id = $1 RETURNING ${SHARD_COLS}`,
        [shardId, patch.weight ?? null, patch.state ?? null],
      );
      return toShard(r.rows[0]);
    });
  }

  async setOverride(tenantId: string, shardId: string, reason: string, operator: string): Promise<ChangeResult<Override | null>> {
    return this.change(operator, 'set_override', { tenant_id: tenantId, shard_id: shardId, reason }, async (tx) => {
      const s = await tx.query('SELECT state FROM shards WHERE shard_id = $1', [shardId]);
      if (s.rowCount === 0) throw new UnknownShardError(shardId);
      if (s.rows[0].state === 'retired') throw new DirectoryConflictError(`shard ${shardId} is retired`);
      const r = await tx.query(
        `INSERT INTO tenant_override (tenant_id, shard_id, reason, created_by) VALUES ($1, $2, $3, $4)
         ON CONFLICT (tenant_id) DO UPDATE SET shard_id = excluded.shard_id, reason = excluded.reason, created_by = excluded.created_by, created_at = now()
         RETURNING tenant_id, shard_id, reason, created_by`,
        [tenantId, shardId, reason, operator],
      );
      return toOverride(r.rows[0]);
    });
  }

  async deleteOverride(tenantId: string, operator: string): Promise<ChangeResult<boolean | null>> {
    return this.change(operator, 'delete_override', { tenant_id: tenantId }, async (tx) => {
      const r = await tx.query('DELETE FROM tenant_override WHERE tenant_id = $1', [tenantId]);
      return r.rowCount === 0 ? NOOP : true;
    });
  }

  /** A ring membership (step 5a's shape); its epoch must be above the stored one. Publishes kind=ring. */
  async setRing(ringId: string, membership: RingRow['membership'], addresses: Record<string, string>, operator: string): Promise<ChangeResult<RingRow | null>> {
    if (membership.ringId !== ringId) throw new DirectoryConflictError(`membership of ${membership.ringId} written as ${ringId}`);
    return this.change(
      operator,
      'set_ring',
      { ring_id: ringId, ring_epoch: membership.epoch },
      async (tx) => {
        const cur = await tx.query('SELECT epoch FROM ring_membership WHERE ring_id = $1 FOR UPDATE', [ringId]);
        if (cur.rowCount && Number(cur.rows[0].epoch) >= membership.epoch) throw new DirectoryConflictError(`ring ${ringId}: epoch ${membership.epoch} is not above the stored ${cur.rows[0].epoch}`);
        const r = await tx.query(
          `INSERT INTO ring_membership (ring_id, membership, addresses, epoch) VALUES ($1, $2, $3, $4)
           ON CONFLICT (ring_id) DO UPDATE SET membership = excluded.membership, addresses = excluded.addresses, epoch = excluded.epoch, updated_at = now()
           RETURNING ring_id, membership, addresses, epoch`,
          [ringId, JSON.stringify(membership), JSON.stringify(addresses), membership.epoch],
        );
        const row = r.rows[0];
        return { ringId: row.ring_id, membership: row.membership, addresses: row.addresses, epoch: Number(row.epoch) };
      },
      { kind: 'ring', ring: { id: ringId, epoch: membership.epoch } },
    );
  }
}

// ----------------------------------------------------------------------------------- API key index (step 5c)
export interface KeyIndexRow {
  keyHash: string;
  tenantId: string;
  revokedAt: Date | null;
}

/** The API key index: key hash -> tenant, global (the key row itself lives on the tenant's shard). */
export class KeyIndex {
  constructor(private readonly store: DirectoryStore) {}
  private q<T = any>(sql: string, params: unknown[] = []): Promise<T[]> {
    return this.store.q<T>(sql, params);
  }
  async lookup(keyHash: string): Promise<KeyIndexRow | null> {
    const r = await this.q('SELECT key_hash, tenant_id, revoked_at FROM api_key_index WHERE key_hash = $1', [keyHash]);
    return r[0] ? { keyHash: r[0].key_hash, tenantId: r[0].tenant_id, revokedAt: r[0].revoked_at } : null;
  }
  /** A new key: the index row FIRST (the key is unusable until its shard row exists). Idempotent for the same tenant. */
  async add(keyHash: string, tenantId: string): Promise<void> {
    const r = await this.q('INSERT INTO api_key_index (key_hash, tenant_id) VALUES ($1, $2) ON CONFLICT (key_hash) DO UPDATE SET tenant_id = api_key_index.tenant_id RETURNING tenant_id', [keyHash, tenantId]);
    if (r[0]?.tenant_id !== tenantId) throw new DirectoryConflictError('this API key hash belongs to another tenant');
  }
  async revoke(keyHash: string, at: Date = new Date()): Promise<void> {
    await this.q('UPDATE api_key_index SET revoked_at = coalesce(revoked_at, $2) WHERE key_hash = $1', [keyHash, at]);
  }
  async remove(keyHash: string): Promise<void> {
    await this.q('DELETE FROM api_key_index WHERE key_hash = $1', [keyHash]);
  }
  async all(): Promise<KeyIndexRow[]> {
    return (await this.q('SELECT key_hash, tenant_id, revoked_at FROM api_key_index')).map((r) => ({ keyHash: r.key_hash, tenantId: r.tenant_id, revokedAt: r.revoked_at }));
  }
  /** Bulk upsert from the shards (bootstrap, reconciler): the shard row is the truth for tenant and revocation. */
  async upsertMany(rows: KeyIndexRow[]): Promise<number> {
    if (rows.length === 0) return 0;
    const r = await this.q(
      `INSERT INTO api_key_index (key_hash, tenant_id, revoked_at)
       SELECT * FROM unnest($1::text[], $2::text[], $3::timestamptz[])
       ON CONFLICT (key_hash) DO UPDATE SET tenant_id = excluded.tenant_id, revoked_at = excluded.revoked_at
         WHERE api_key_index.tenant_id IS DISTINCT FROM excluded.tenant_id OR api_key_index.revoked_at IS DISTINCT FROM excluded.revoked_at
       RETURNING key_hash`,
      [rows.map((x) => x.keyHash), rows.map((x) => x.tenantId), rows.map((x) => x.revokedAt)],
    );
    return r.length;
  }
}

/** A DirectoryStore on its own small pool (services that only read: rings, the shard map). */
export function openDirectory(o: { url: string; name: string; max?: number; encode?: (e: ConfigChanged) => Buffer; topic?: string; queryTimeoutMs?: number }): DirectoryStore {
  const pool = createPool({ url: o.url, name: `${o.name}:directory`, max: o.max ?? 2, queryTimeoutMs: o.queryTimeoutMs ?? 2_000, connectionTimeoutMillis: 1_000, onIdleError: () => undefined });
  return new DirectoryStore({ pool, encode: o.encode, topic: o.topic });
}
