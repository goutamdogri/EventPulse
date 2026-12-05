// MigrationStore (Stage 6, step 6a, S6-F6): the tenant migrations in pg-directory (db/directory-migrations/0004).
//
// The state machine (every allowed edge; anything else is refused):
//
//   PLANNED --> COPYING --> DUAL_WRITE --> VERIFYING --> CUTOVER --> CLEANUP --> DONE
//                                ^             |            |
//                                +-------------+------------+   (verification mismatch / cutover unfrozen: back)
//   PLANNED | COPYING | DUAL_WRITE | VERIFYING | CUTOVER (before the directory flip) --> ABORTING --> ABORTED
//
// Workers claim a migration with a LEASE: claim = lease_owner, lease_until and lease_token + 1 in one UPDATE. The
// token is a fencing token: transition(), saveProgress() and heartbeat() succeed only with the CURRENT token, so a
// worker that lost its lease (paused past lease_until, another worker claimed) cannot change anything any more: its
// next call fails with LeaseLostError and it stops.
//
// Every transition is ONE directory transaction: the state, the progress patch and a migration_transitions row
// (seq, from, to, at, operator, lease_token, detail).
//
// Operator commands do not hold a lease: abort() takes the migration over (lease_token + 1 fences the worker out)
// and moves it to ABORTING for the next worker to run the abort; resume() clears the error and the lease so a worker
// picks it up at once.
import { randomBytes } from 'node:crypto';
import type { PoolClient } from 'pg';
import { NOOP } from './directory.js';
import type { DirectoryStore } from './directory.js';
import { DirectoryConflictError, NotPlacedError, UnknownShardError } from './types.js';

export const MIGRATION_STATES = ['PLANNED', 'COPYING', 'DUAL_WRITE', 'VERIFYING', 'CUTOVER', 'CLEANUP', 'DONE', 'ABORTING', 'ABORTED'] as const;
export type MigrationState = (typeof MIGRATION_STATES)[number];
export const FINAL_STATES: readonly MigrationState[] = ['DONE', 'ABORTED'];

/** Allowed edges. */
export const TRANSITIONS: Readonly<Record<MigrationState, readonly MigrationState[]>> = {
  PLANNED: ['COPYING', 'ABORTING'],
  COPYING: ['DUAL_WRITE', 'ABORTING'],
  DUAL_WRITE: ['VERIFYING', 'ABORTING'],
  VERIFYING: ['CUTOVER', 'DUAL_WRITE', 'ABORTING'],
  CUTOVER: ['CLEANUP', 'DUAL_WRITE', 'ABORTING'],
  CLEANUP: ['DONE'],
  DONE: [],
  ABORTING: ['ABORTED'],
  ABORTED: [],
};

export const canTransition = (from: MigrationState, to: MigrationState) => TRANSITIONS[from].includes(to);

export interface Migration {
  migrationId: string;
  tenantId: string;
  sourceShard: string;
  targetShard: string;
  state: MigrationState;
  progress: Record<string, any>;
  leaseOwner: string | null;
  leaseUntil: Date | null;
  leaseToken: number;
  planId: string | null;
  /** step 9: a rebalance plan's migration waiting for its batch (no worker claims it) */
  queued: boolean;
  cleanupAfter: Date | null;
  error: string | null;
  createdBy: string;
  createdAt: Date;
  updatedAt: Date;
}

export interface MigrationTransition {
  seq: number;
  fromState: MigrationState | null;
  toState: MigrationState;
  at: Date;
  operator: string;
  leaseToken: number;
  detail: Record<string, unknown>;
}

export class LeaseLostError extends Error {
  readonly code = 'lease_lost';
  constructor(readonly migrationId: string, readonly token: number, readonly current: number) {
    super(`migration ${migrationId}: lease token ${token} is not the current one (${current}): another worker or an operator took it over`);
    this.name = 'LeaseLostError';
  }
}

export class IllegalTransitionError extends Error {
  readonly code = 'illegal_transition';
  constructor(readonly migrationId: string, readonly from: MigrationState, readonly to: MigrationState) {
    super(`migration ${migrationId}: ${from} -> ${to} is not allowed`);
    this.name = 'IllegalTransitionError';
  }
}

export class UnknownMigrationError extends Error {
  readonly code = 'unknown_migration';
  constructor(readonly migrationId: string) {
    super(`unknown migration ${migrationId}`);
    this.name = 'UnknownMigrationError';
  }
}

const CROCKFORD = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';
/** m_ + ULID (time-sortable). */
export function newMigrationId(now = Date.now()): string {
  let time = '';
  let t = now;
  for (let i = 0; i < 10; i++) {
    time = CROCKFORD[t % 32] + time;
    t = Math.floor(t / 32);
  }
  let bits = 0n;
  for (const b of randomBytes(10)) bits = (bits << 8n) | BigInt(b);
  let rand = '';
  for (let i = 0; i < 16; i++) {
    rand = CROCKFORD[Number(bits & 31n)] + rand;
    bits >>= 5n;
  }
  return `m_${time}${rand}`;
}

const COLS = 'migration_id, tenant_id, source_shard, target_shard, state, progress, lease_owner, lease_until, lease_token, plan_id, queued, cleanup_after, error, created_by, created_at, updated_at';
const toMigration = (r: any): Migration => ({
  migrationId: r.migration_id,
  tenantId: r.tenant_id,
  sourceShard: r.source_shard,
  targetShard: r.target_shard,
  state: r.state,
  progress: r.progress ?? {},
  leaseOwner: r.lease_owner,
  leaseUntil: r.lease_until,
  leaseToken: Number(r.lease_token),
  planId: r.plan_id,
  queued: !!r.queued,
  cleanupAfter: r.cleanup_after,
  error: r.error,
  createdBy: r.created_by,
  createdAt: r.created_at,
  updatedAt: r.updated_at,
});

export class MigrationStore {
  constructor(readonly dir: DirectoryStore) {}

  private async tx<T>(fn: (c: PoolClient) => Promise<T>): Promise<T> {
    const c = await this.dir.o.pool.connect();
    let broken = false;
    try {
      await c.query('BEGIN');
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

  private async record(c: PoolClient, id: string, from: MigrationState | null, to: MigrationState, operator: string, token: number, detail: Record<string, unknown>) {
    await c.query(
      `INSERT INTO migration_transitions (migration_id, seq, from_state, to_state, operator, lease_token, detail)
       VALUES ($1, (SELECT coalesce(max(seq), 0) + 1 FROM migration_transitions WHERE migration_id = $1), $2, $3, $4, $5, $6)`,
      [id, from, to, operator, token, JSON.stringify(detail)],
    );
  }

  /**
   * A new migration of `tenantId` to `targetShard` (source = its current placement), state PLANNED. Refused: unknown
   * tenant placement, unknown / retired target, target = source, another active migration of the tenant.
   */
  async plan(o: { tenantId: string; targetShard: string; createdBy: string; planId?: string }): Promise<Migration> {
    return this.tx(async (c) => {
      const p = await c.query('SELECT shard_id FROM tenant_placement WHERE tenant_id = $1', [o.tenantId]);
      if (p.rowCount === 0) throw new NotPlacedError(o.tenantId);
      const source = p.rows[0].shard_id as string;
      const t = await c.query('SELECT state FROM shards WHERE shard_id = $1', [o.targetShard]);
      if (t.rowCount === 0) throw new UnknownShardError(o.targetShard);
      if (t.rows[0].state === 'retired' || t.rows[0].state === 'draining') throw new DirectoryConflictError(`target ${o.targetShard} is ${t.rows[0].state}`);
      if (source === o.targetShard) throw new DirectoryConflictError(`tenant ${o.tenantId} is already on ${source}`);
      const id = newMigrationId();
      let r;
      try {
        r = await c.query(
          `INSERT INTO tenant_migrations (migration_id, tenant_id, source_shard, target_shard, state, plan_id, created_by) VALUES ($1, $2, $3, $4, 'PLANNED', $5, $6) RETURNING ${COLS}`,
          [id, o.tenantId, source, o.targetShard, o.planId ?? null, o.createdBy],
        );
      } catch (e) {
        if ((e as { code?: string }).code === '23505') throw new DirectoryConflictError(`tenant ${o.tenantId} already has an active migration`);
        throw e;
      }
      await this.record(c, id, null, 'PLANNED', o.createdBy, 0, { source, target: o.targetShard, plan_id: o.planId ?? null });
      return toMigration(r.rows[0]);
    });
  }

  async get(id: string): Promise<Migration> {
    const r = await this.dir.q(`SELECT ${COLS} FROM tenant_migrations WHERE migration_id = $1`, [id]);
    if (!r[0]) throw new UnknownMigrationError(id);
    return toMigration(r[0]);
  }

  async active(tenantId: string): Promise<Migration | null> {
    const r = await this.dir.q(`SELECT ${COLS} FROM tenant_migrations WHERE tenant_id = $1 AND state NOT IN ('DONE', 'ABORTED')`, [tenantId]);
    return r[0] ? toMigration(r[0]) : null;
  }

  async list(o: { state?: MigrationState; tenantId?: string; limit?: number } = {}): Promise<Migration[]> {
    const r = await this.dir.q(
      `SELECT ${COLS} FROM tenant_migrations WHERE ($1::text IS NULL OR state = $1) AND ($2::text IS NULL OR tenant_id = $2) ORDER BY created_at DESC LIMIT $3`,
      [o.state ?? null, o.tenantId ?? null, o.limit ?? 100],
    );
    return r.map(toMigration);
  }

  /** Step 9: the migrations of a rebalance plan, in creation order (the batch order). */
  async listByPlan(planId: string): Promise<Migration[]> {
    const r = await this.dir.q(`SELECT ${COLS} FROM tenant_migrations WHERE plan_id = $1 ORDER BY migration_id`, [planId]);
    return r.map(toMigration);
  }

  async transitions(id: string): Promise<MigrationTransition[]> {
    const r = await this.dir.q('SELECT seq, from_state, to_state, at, operator, lease_token, detail FROM migration_transitions WHERE migration_id = $1 ORDER BY seq', [id]);
    return r.map((x) => ({ seq: x.seq, fromState: x.from_state, toState: x.to_state, at: x.at, operator: x.operator, leaseToken: Number(x.lease_token), detail: x.detail }));
  }

  /**
   * Claim the oldest active migration whose lease is free or expired and that is not queued (a rebalance plan's
   * migration waits for the rebalancer to release it; step 9); a specific one with `id`. lease_token + 1:
   * from now on only this worker's token moves it. null = nothing to do.
   */
  async claim(owner: string, leaseMs: number, id?: string): Promise<Migration | null> {
    const r = await this.dir.q(
      `UPDATE tenant_migrations SET lease_owner = $1, lease_until = now() + make_interval(secs => $2::float8 / 1000), lease_token = lease_token + 1, updated_at = now()
        WHERE migration_id = (
          SELECT migration_id FROM tenant_migrations
           WHERE state NOT IN ('DONE', 'ABORTED') AND NOT queued AND (lease_until IS NULL OR lease_until < now()) AND ($3::text IS NULL OR migration_id = $3)
           ORDER BY created_at LIMIT 1 FOR UPDATE SKIP LOCKED)
        RETURNING ${COLS}`,
      [owner, leaseMs, id ?? null],
    );
    return r[0] ? toMigration(r[0]) : null;
  }

  /** Extend the lease; LeaseLostError when the token is not the current one any more. */
  async heartbeat(id: string, token: number, leaseMs: number): Promise<void> {
    const r = await this.dir.q(
      `UPDATE tenant_migrations SET lease_until = now() + make_interval(secs => $3::float8 / 1000) WHERE migration_id = $1 AND lease_token = $2 RETURNING lease_token`,
      [id, token, leaseMs],
    );
    if (!r[0]) throw new LeaseLostError(id, token, (await this.get(id)).leaseToken);
  }

  /** Give the lease back (the next claim takes it at once). A lost lease is not an error here. */
  async release(id: string, token: number): Promise<void> {
    await this.dir.q('UPDATE tenant_migrations SET lease_owner = NULL, lease_until = NULL WHERE migration_id = $1 AND lease_token = $2', [id, token]);
  }

  /**
   * A handler failed (not a lease loss): keep the state, record the error, give the lease back with a delay so the
   * next claim retries after `retryAfterMs`. Guarded by the token.
   */
  async fail(id: string, token: number, error: string, retryAfterMs: number): Promise<void> {
    const r = await this.dir.q(
      `UPDATE tenant_migrations SET error = $3, lease_owner = NULL, lease_until = now() + make_interval(secs => $4::float8 / 1000), updated_at = now()
        WHERE migration_id = $1 AND lease_token = $2 RETURNING lease_token`,
      [id, token, error.slice(0, 2000), retryAfterMs],
    );
    if (!r[0]) throw new LeaseLostError(id, token, (await this.get(id)).leaseToken);
  }

  /**
   * Step 6b: give the lease back until `until` (a CLEANUP waiting for its safety period): no claim picks it before
   * then. Not an error. Guarded by the token.
   */
  async snooze(id: string, token: number, until: Date): Promise<void> {
    const r = await this.dir.q(`UPDATE tenant_migrations SET lease_owner = NULL, lease_until = $3 WHERE migration_id = $1 AND lease_token = $2 RETURNING lease_token`, [id, token, until]);
    if (!r[0]) throw new LeaseLostError(id, token, (await this.get(id)).leaseToken);
  }

  /** Persist progress (cursors, counts), guarded by the token. Shallow merge into progress. */
  async saveProgress(id: string, token: number, patch: Record<string, unknown>): Promise<Migration> {
    const r = await this.dir.q(
      `UPDATE tenant_migrations SET progress = progress || $3::jsonb, updated_at = now() WHERE migration_id = $1 AND lease_token = $2 RETURNING ${COLS}`,
      [id, token, JSON.stringify(patch)],
    );
    if (!r[0]) throw new LeaseLostError(id, token, (await this.get(id)).leaseToken);
    return toMigration(r[0]);
  }

  /**
   * One state change with its history row, in one directory transaction, guarded by the lease token. Refused:
   * LeaseLostError (not the current token), IllegalTransitionError (not an edge of the state machine).
   */
  async transition(id: string, token: number, to: MigrationState, operator: string, o: { progress?: Record<string, unknown>; error?: string | null; cleanupAfter?: Date | null; detail?: Record<string, unknown> } = {}): Promise<Migration> {
    return this.tx(async (c) => {
      const cur = await c.query(`SELECT state, lease_token FROM tenant_migrations WHERE migration_id = $1 FOR UPDATE`, [id]);
      if (cur.rowCount === 0) throw new UnknownMigrationError(id);
      const from = cur.rows[0].state as MigrationState;
      const current = Number(cur.rows[0].lease_token);
      if (current !== token) throw new LeaseLostError(id, token, current);
      if (!canTransition(from, to)) throw new IllegalTransitionError(id, from, to);
      const r = await c.query(
        `UPDATE tenant_migrations SET state = $2, progress = progress || $3::jsonb, error = CASE WHEN $4::boolean THEN $5 ELSE error END,
                cleanup_after = CASE WHEN $6::boolean THEN $7 ELSE cleanup_after END, updated_at = now(),
                lease_owner = CASE WHEN $2 IN ('DONE', 'ABORTED') THEN NULL ELSE lease_owner END,
                lease_until = CASE WHEN $2 IN ('DONE', 'ABORTED') THEN NULL ELSE lease_until END
          WHERE migration_id = $1 RETURNING ${COLS}`,
        [id, to, JSON.stringify(o.progress ?? {}), o.error !== undefined, o.error ?? null, o.cleanupAfter !== undefined, o.cleanupAfter ?? null],
      );
      await this.record(c, id, from, to, operator, token, o.detail ?? {});
      return toMigration(r.rows[0]);
    });
  }

  /**
   * Operator abort: allowed from any state before the cutover flipped the directory (the caller's handler decides for
   * CUTOVER). Takes the migration over (lease_token + 1: the worker holding it is fenced out) and moves it to
   * ABORTING; a worker then claims it and runs the abort (target rows deleted, capture stopped).
   */
  async abort(id: string, operator: string, reason: string): Promise<Migration> {
    return this.tx(async (c) => {
      const cur = await c.query(`SELECT state, progress FROM tenant_migrations WHERE migration_id = $1 FOR UPDATE`, [id]);
      if (cur.rowCount === 0) throw new UnknownMigrationError(id);
      const from = cur.rows[0].state as MigrationState;
      if (from === 'ABORTING') return this.get(id);
      if (!canTransition(from, 'ABORTING')) throw new IllegalTransitionError(id, from, 'ABORTING');
      // after the directory flip the tenant lives on the target: going back is a reverse migration, not an abort
      if (from === 'CUTOVER' && cur.rows[0].progress?.flipped_at) throw new IllegalTransitionError(id, from, 'ABORTING');
      const r = await c.query(
        `UPDATE tenant_migrations SET state = 'ABORTING', queued = false, lease_token = lease_token + 1, lease_owner = NULL, lease_until = NULL, error = $2, updated_at = now()
          WHERE migration_id = $1 RETURNING ${COLS}`,
        [id, reason],
      );
      const m = toMigration(r.rows[0]);
      await this.record(c, id, from, 'ABORTING', operator, m.leaseToken, { reason, takeover: true });
      return m;
    });
  }

  /**
   * The cutover's directory flip (step 6b), ONE directory transaction (DirectoryStore.change): the tenant's placement
   * source -> target, the map epoch + 1, the audit row, config.changed kind=shard_map in the directory outbox, the
   * migration's progress (flipped_at, flip_epoch) and a history row; guarded by the lease token (a worker that lost
   * its lease cannot flip). Idempotent: a placement already on the target returns the epoch recorded then.
   */
  async flip(id: string, token: number, operator: string): Promise<{ epoch: number; already: boolean }> {
    const m = await this.get(id);
    if (m.progress.flipped_at) return { epoch: Number(m.progress.flip_epoch), already: true };
    const r = await this.dir.change(
      operator,
      'move_tenant',
      { tenant_id: m.tenantId, from: m.sourceShard, to: m.targetShard, migration_id: id },
      async (tx, epoch) => {
        const cur = await tx.query('SELECT lease_token, state FROM tenant_migrations WHERE migration_id = $1 FOR UPDATE', [id]);
        const current = Number(cur.rows[0].lease_token);
        if (current !== token) throw new LeaseLostError(id, token, current);
        if (cur.rows[0].state !== 'CUTOVER') throw new IllegalTransitionError(id, cur.rows[0].state, 'CUTOVER');
        const p = await tx.query('SELECT shard_id FROM tenant_placement WHERE tenant_id = $1 FOR UPDATE', [m.tenantId]);
        if (p.rows[0]?.shard_id === m.targetShard) return NOOP;
        if (p.rows[0]?.shard_id !== m.sourceShard) throw new DirectoryConflictError(`tenant ${m.tenantId} is on ${p.rows[0]?.shard_id}, not on ${m.sourceShard}`);
        await tx.query("UPDATE tenant_placement SET shard_id = $2, epoch = $3, status = 'active', updated_at = now() WHERE tenant_id = $1", [m.tenantId, m.targetShard, epoch]);
        await tx.query("UPDATE tenant_migrations SET progress = progress || jsonb_build_object('flipped_at', now(), 'flip_epoch', $2::bigint), updated_at = now() WHERE migration_id = $1", [id, epoch]);
        await this.record(tx, id, 'CUTOVER', 'CUTOVER', operator, token, { flipped: true, epoch, from: m.sourceShard, to: m.targetShard });
        return epoch;
      },
    );
    if (r.epoch !== null) return { epoch: r.epoch, already: false };
    return { epoch: Number((await this.get(id)).progress.flip_epoch ?? 0), already: true };
  }

  /** Operator resume: clear the error and the lease (a worker claims it at once); the state is kept. */
  async resume(id: string, operator: string): Promise<Migration> {
    return this.tx(async (c) => {
      const cur = await c.query(`SELECT state FROM tenant_migrations WHERE migration_id = $1 FOR UPDATE`, [id]);
      if (cur.rowCount === 0) throw new UnknownMigrationError(id);
      const state = cur.rows[0].state as MigrationState;
      if (FINAL_STATES.includes(state)) throw new DirectoryConflictError(`migration ${id} is ${state}`);
      const r = await c.query(
        `UPDATE tenant_migrations SET error = NULL, lease_token = lease_token + 1, lease_owner = NULL, lease_until = NULL, updated_at = now() WHERE migration_id = $1 RETURNING ${COLS}`,
        [id],
      );
      const m = toMigration(r.rows[0]);
      await this.record(c, id, state, state, operator, m.leaseToken, { resumed: true });
      return m;
    });
  }
}
