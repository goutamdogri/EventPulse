// Rebalance plans (Stage 6, step 9, S6-F9): which tenants move where, and the plans in pg-directory
// (db/directory-migrations/0006_rebalance.sql). The rebalancer that executes them is in services/tenant-migrator.
//
// planMoves() is pure: the moves of a plan from the map (shards, placements, overrides) and the tenants already being
// moved. The ring is built exactly as the shard router builds it (HashRing, default vnodes, active shards by weight),
// so "where the ring wants a tenant" here is what targetShardFor() answers once the plan is done.
//
//   add_shard X     tenants the CANDIDATE ring (active shards + X) gives to X, wherever they are now. Minimal movement:
//                   about weight(X) / total weight of them, nobody else moves. Pinned tenants (an override) stay.
//   drain_shard X   every tenant placed on X, to its override if it has one elsewhere, else to its owner on the ring
//                   without X. An override pointing AT X is a conflict (re-pin first): the plan is refused.
//   rebalance       every tenant whose wanted shard (override > ring over the active shards) is not its placement.
//
// A tenant with an active migration (any plan's or a single one) is skipped and reported: it is already moving.
import { HashRing } from '@eventpulse/hashring';
import type { PoolClient } from 'pg';
import type { DirectoryStore } from './directory.js';
import { FINAL_STATES, MigrationStore, newMigrationId } from './migrations.js';
import type { Migration } from './migrations.js';
import { DirectoryConflictError, UnknownShardError } from './types.js';
import type { Override, Placement, ShardInfo } from './types.js';

export const PLAN_KINDS = ['add_shard', 'drain_shard', 'rebalance'] as const;
export type PlanKind = (typeof PLAN_KINDS)[number];
export const PLAN_STATES = ['PLANNED', 'RUNNING', 'PAUSED', 'DONE', 'ABORTED'] as const;
export type PlanState = (typeof PLAN_STATES)[number];
export const OPEN_PLAN_STATES: readonly PlanState[] = ['PLANNED', 'RUNNING', 'PAUSED'];

export interface PlanInput {
  kind: PlanKind;
  /** add_shard / drain_shard: the shard added or drained */
  shardId?: string;
  shards: ShardInfo[];
  placements: Placement[];
  overrides: Override[];
  /** tenants with an active migration: skipped */
  migrating?: ReadonlySet<string>;
  /** only tenants whose id starts with this */
  tenantPrefix?: string | null;
}

export interface PlannedMove {
  tenantId: string;
  from: string;
  to: string;
  reason: 'ring' | 'override' | 'drain';
}

export interface PlanOutcome {
  moves: PlannedMove[];
  /** tenants looked at (placed, matching the prefix) */
  considered: number;
  skipped: { pinned: string[]; migrating: string[] };
  /** add_shard: weight(X) / total weight of the candidate ring (the share of tenants expected to move) */
  expectedFraction: number | null;
  /** shards of the ring the moves were computed with */
  ring: { shardId: string; weight: number }[];
}

export function ringOf(shards: { shardId: string; weight: number }[]): HashRing | null {
  if (shards.length === 0) return null;
  const ring = new HashRing();
  for (const s of shards) ring.add({ id: s.shardId, weight: s.weight });
  return ring;
}

export function planMoves(i: PlanInput): PlanOutcome {
  const shards = new Map(i.shards.map((s) => [s.shardId, s]));
  const active = i.shards.filter((s) => s.state === 'active');
  const overrides = new Map(i.overrides.map((o) => [o.tenantId, o.shardId]));
  const migrating = i.migrating ?? new Set<string>();
  const tenants = i.placements.filter((p) => !i.tenantPrefix || p.tenantId.startsWith(i.tenantPrefix)).sort((a, b) => (a.tenantId < b.tenantId ? -1 : 1));
  const skipped = { pinned: [] as string[], migrating: [] as string[] };
  const moves: PlannedMove[] = [];
  const shardOf = (id: string | undefined, what: string) => {
    if (!id) throw new DirectoryConflictError(`${what}: a shard is required`);
    const s = shards.get(id);
    if (!s) throw new UnknownShardError(id);
    return s;
  };

  let ringShards: ShardInfo[];
  let expectedFraction: number | null = null;
  if (i.kind === 'add_shard') {
    const x = shardOf(i.shardId, 'add_shard');
    if (x.state !== 'spare' && x.state !== 'active') throw new DirectoryConflictError(`shard ${x.shardId} is ${x.state}: only a spare (or active) shard can be added`);
    ringShards = [...active.filter((s) => s.shardId !== x.shardId), x];
    expectedFraction = x.weight / ringShards.reduce((a, s) => a + s.weight, 0);
    const ring = ringOf(ringShards)!;
    for (const p of tenants) {
      if (ring.lookup(p.tenantId) !== x.shardId || p.shardId === x.shardId) continue;
      if (overrides.has(p.tenantId)) skipped.pinned.push(p.tenantId);
      else if (migrating.has(p.tenantId)) skipped.migrating.push(p.tenantId);
      else moves.push({ tenantId: p.tenantId, from: p.shardId, to: x.shardId, reason: 'ring' });
    }
  } else if (i.kind === 'drain_shard') {
    const x = shardOf(i.shardId, 'drain_shard');
    // a spare can hold tenants (an aborted add_shard kept the ones already moved): draining empties it too
    if (x.state === 'retired') throw new DirectoryConflictError(`shard ${x.shardId} is retired: nothing to drain`);
    ringShards = active.filter((s) => s.shardId !== x.shardId);
    const ring = ringOf(ringShards);
    if (!ring) throw new DirectoryConflictError(`draining ${x.shardId} leaves no active shard`);
    const pinnedHere = tenants.filter((p) => p.shardId === x.shardId && overrides.get(p.tenantId) === x.shardId).map((p) => p.tenantId);
    if (pinnedHere.length > 0) throw new DirectoryConflictError(`tenants pinned to ${x.shardId} (re-pin or unpin them first): ${pinnedHere.slice(0, 10).join(', ')}${pinnedHere.length > 10 ? ` (+${pinnedHere.length - 10})` : ''}`);
    for (const p of tenants) {
      if (p.shardId !== x.shardId) continue;
      if (migrating.has(p.tenantId)) {
        skipped.migrating.push(p.tenantId);
        continue;
      }
      const o = overrides.get(p.tenantId);
      const pinTo = o && shards.get(o)?.state === 'active' ? o : undefined;
      moves.push({ tenantId: p.tenantId, from: p.shardId, to: pinTo ?? ring.lookup(p.tenantId), reason: pinTo ? 'override' : 'drain' });
    }
  } else {
    ringShards = active;
    const ring = ringOf(ringShards);
    if (!ring) throw new DirectoryConflictError('no active shard');
    for (const p of tenants) {
      const o = overrides.get(p.tenantId);
      const pinTo = o && shards.get(o)?.state === 'active' ? o : undefined;
      const want = pinTo ?? ring.lookup(p.tenantId);
      if (want === p.shardId) continue;
      if (migrating.has(p.tenantId)) skipped.migrating.push(p.tenantId);
      else moves.push({ tenantId: p.tenantId, from: p.shardId, to: want, reason: pinTo ? 'override' : 'ring' });
    }
  }
  return { moves, considered: tenants.length, skipped, expectedFraction, ring: ringShards.map((s) => ({ shardId: s.shardId, weight: s.weight })) };
}

// --------------------------------------------------------------------------------------------- the rebalancer's step
export interface PlanProgress {
  /** migrations to release now (queued -> claimable) */
  release: string[];
  /** the next batch would start: check the guard rails before releasing anything of it */
  batchBoundary: boolean;
  /** index of the batch being worked on (0-based), -1 when nothing is left */
  batch: number;
  batches: number;
  /** every migration is past its cutover (CLEANUP, DONE) or ABORTED */
  finished: boolean;
  counts: Record<'queued' | 'moving' | 'moved' | 'aborted', number>;
}

/** Past the cutover: the tenant lives on its target (CLEANUP waits for the safety period, it does not move any more). */
export const isMoved = (m: Pick<Migration, 'state' | 'progress'>) => m.state === 'CLEANUP' || m.state === 'DONE' || (m.state === 'CUTOVER' && !!m.progress?.flipped_at);

/**
 * What to do next with a RUNNING plan. Migrations in creation order form batches of batchSize; a batch's migrations
 * are released while fewer than maxParallel are moving; the next batch starts only when the current one has nothing
 * queued or moving (batchBoundary: the caller checks the guard rails first).
 */
export function planProgress(ms: Pick<Migration, 'migrationId' | 'state' | 'queued' | 'progress'>[], batchSize: number, maxParallel: number): PlanProgress {
  const sorted = [...ms].sort((a, b) => (a.migrationId < b.migrationId ? -1 : 1));
  const counts = { queued: 0, moving: 0, moved: 0, aborted: 0 };
  const kind = (m: (typeof sorted)[number]) => (m.queued ? 'queued' : isMoved(m) ? 'moved' : m.state === 'ABORTED' ? 'aborted' : 'moving');
  for (const m of sorted) counts[kind(m)]++;
  const batches = Math.ceil(sorted.length / batchSize);
  let batch = -1;
  for (let b = 0; b < batches; b++) {
    if (sorted.slice(b * batchSize, (b + 1) * batchSize).some((m) => kind(m) === 'queued' || kind(m) === 'moving')) {
      batch = b;
      break;
    }
  }
  if (batch < 0) return { release: [], batchBoundary: false, batch, batches, finished: true, counts };
  const cur = sorted.slice(batch * batchSize, (batch + 1) * batchSize);
  const started = cur.some((m) => !m.queued);
  const room = Math.max(0, maxParallel - counts.moving);
  const release = cur.filter((m) => m.queued).slice(0, room).map((m) => m.migrationId);
  return { release, batchBoundary: !started && release.length > 0, batch, batches, finished: false, counts };
}

// ------------------------------------------------------------------------------------------------------- the store
export interface RebalancePlan {
  planId: string;
  kind: PlanKind;
  shardId: string | null;
  state: PlanState;
  batchSize: number;
  maxParallel: number;
  tenantPrefix: string | null;
  pausedReason: string | null;
  totals: Record<string, any>;
  createdBy: string;
  createdAt: Date;
  startedAt: Date | null;
  finishedAt: Date | null;
  updatedAt: Date;
}

export class UnknownPlanError extends Error {
  readonly code = 'unknown_plan';
  constructor(readonly planId: string) {
    super(`unknown rebalance plan ${planId}`);
    this.name = 'UnknownPlanError';
  }
}

const PLAN_COLS = 'plan_id, kind, shard_id, state, batch_size, max_parallel, tenant_prefix, paused_reason, totals, created_by, created_at, started_at, finished_at, updated_at';
const toPlan = (r: any): RebalancePlan => ({
  planId: r.plan_id,
  kind: r.kind,
  shardId: r.shard_id,
  state: r.state,
  batchSize: r.batch_size,
  maxParallel: r.max_parallel,
  tenantPrefix: r.tenant_prefix,
  pausedReason: r.paused_reason,
  totals: r.totals ?? {},
  createdBy: r.created_by,
  createdAt: r.created_at,
  startedAt: r.started_at,
  finishedAt: r.finished_at,
  updatedAt: r.updated_at,
});

export const newPlanId = () => `rb_${newMigrationId().slice(2)}`;

export interface CreatePlan {
  kind: PlanKind;
  shardId?: string;
  batchSize?: number;
  maxParallel?: number;
  tenantPrefix?: string | null;
  createdBy: string;
  /** RUNNING at once (the rebalancer picks it up); false = PLANNED, started later with start() */
  start?: boolean;
}

export class RebalanceStore {
  readonly migrations: MigrationStore;
  constructor(readonly dir: DirectoryStore) {
    this.migrations = new MigrationStore(dir);
  }

  private async tx<T>(fn: (c: PoolClient) => Promise<T>): Promise<T> {
    const c = await this.dir.o.pool.connect();
    let broken = false;
    try {
      await c.query('BEGIN ISOLATION LEVEL REPEATABLE READ');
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

  /**
   * A plan and its migrations (state PLANNED, queued) in ONE directory transaction, computed from the map read in the
   * same snapshot. Refused: another open plan (one at a time), a conflict of planMoves.
   */
  async create(o: CreatePlan): Promise<{ plan: RebalancePlan; outcome: PlanOutcome }> {
    return this.tx(async (c) => {
      const [shards, placements, overrides, migrating] = [
        (await c.query('SELECT shard_id, dsn_txn, dsn_session, dsn_replica, weight, state FROM shards ORDER BY shard_id')).rows,
        (await c.query('SELECT tenant_id, shard_id, epoch, status FROM tenant_placement')).rows,
        (await c.query('SELECT tenant_id, shard_id, reason, created_by FROM tenant_override')).rows,
        (await c.query("SELECT tenant_id FROM tenant_migrations WHERE state NOT IN ('DONE', 'ABORTED')")).rows,
      ];
      const outcome = planMoves({
        kind: o.kind,
        shardId: o.shardId,
        shards: shards.map((r) => ({ shardId: r.shard_id, dsnTxn: r.dsn_txn, dsnSession: r.dsn_session, dsnReplica: r.dsn_replica, weight: Number(r.weight), state: r.state })),
        placements: placements.map((r) => ({ tenantId: r.tenant_id, shardId: r.shard_id, epoch: Number(r.epoch), status: r.status })),
        overrides: overrides.map((r) => ({ tenantId: r.tenant_id, shardId: r.shard_id, reason: r.reason, createdBy: r.created_by })),
        migrating: new Set(migrating.map((r) => r.tenant_id as string)),
        tenantPrefix: o.tenantPrefix,
      });
      const planId = newPlanId();
      const totals = { planned: outcome.moves.length, considered: outcome.considered, expected_fraction: outcome.expectedFraction, skipped_pinned: outcome.skipped.pinned.length, skipped_migrating: outcome.skipped.migrating.length, ring: outcome.ring };
      let r;
      try {
        r = await c.query(
          `INSERT INTO rebalance_plans (plan_id, kind, shard_id, state, batch_size, max_parallel, tenant_prefix, totals, created_by, started_at)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, CASE WHEN $4 = 'RUNNING' THEN now() END) RETURNING ${PLAN_COLS}`,
          [planId, o.kind, o.shardId ?? null, o.start === false ? 'PLANNED' : 'RUNNING', o.batchSize ?? 5, o.maxParallel ?? 2, o.tenantPrefix ?? null, JSON.stringify(totals), o.createdBy],
        );
      } catch (e) {
        if ((e as { code?: string }).code === '23505') throw new DirectoryConflictError('another rebalance plan is open (PLANNED, RUNNING or PAUSED): finish or abort it first');
        throw e;
      }
      await this.addMoves(c, planId, outcome.moves, o.createdBy);
      return { plan: toPlan(r.rows[0]), outcome };
    });
  }

  /** Queued PLANNED migrations for the moves, linked to the plan (with their first history row). */
  private async addMoves(c: PoolClient, planId: string, moves: PlannedMove[], createdBy: string): Promise<string[]> {
    const ids: string[] = [];
    let t = Date.now();
    for (const mv of moves) {
      const id = newMigrationId(t++); // strictly increasing: the creation order is the batch order
      ids.push(id);
      await c.query(
        `INSERT INTO tenant_migrations (migration_id, tenant_id, source_shard, target_shard, state, plan_id, queued, created_by) VALUES ($1, $2, $3, $4, 'PLANNED', $5, true, $6)`,
        [id, mv.tenantId, mv.from, mv.to, planId, createdBy],
      );
      await c.query(
        `INSERT INTO migration_transitions (migration_id, seq, from_state, to_state, operator, lease_token, detail) VALUES ($1, 1, NULL, 'PLANNED', $2, 0, $3)`,
        [id, createdBy, JSON.stringify({ source: mv.from, target: mv.to, plan_id: planId, reason: mv.reason, queued: true })],
      );
    }
    return ids;
  }

  /**
   * drain_shard: tenants placed on the shard after the plan was computed (placed by the ring before it was marked
   * draining) get their migrations too, in the same plan. Returns the new migrations' count.
   */
  async topUp(planId: string, operator: string): Promise<number> {
    return this.tx(async (c) => {
      const p = toPlan((await c.query(`SELECT ${PLAN_COLS} FROM rebalance_plans WHERE plan_id = $1 FOR UPDATE`, [planId])).rows[0]);
      if (p.kind !== 'drain_shard' || !OPEN_PLAN_STATES.includes(p.state)) return 0;
      const shards = (await c.query('SELECT shard_id, dsn_txn, dsn_session, dsn_replica, weight, state FROM shards')).rows;
      const left = (await c.query(
        `SELECT tenant_id, shard_id, epoch, status FROM tenant_placement p WHERE shard_id = $1 AND ($2::text IS NULL OR tenant_id LIKE $2 || '%')
            AND NOT EXISTS (SELECT 1 FROM tenant_migrations m WHERE m.tenant_id = p.tenant_id AND m.state NOT IN ('DONE', 'ABORTED'))`,
        [p.shardId, p.tenantPrefix],
      )).rows;
      if (left.length === 0) return 0;
      const overrides = (await c.query('SELECT tenant_id, shard_id, reason, created_by FROM tenant_override WHERE tenant_id = ANY($1)', [left.map((r) => r.tenant_id)])).rows;
      const outcome = planMoves({
        kind: 'drain_shard',
        shardId: p.shardId!,
        shards: shards.map((r) => ({ shardId: r.shard_id, dsnTxn: r.dsn_txn, dsnSession: r.dsn_session, dsnReplica: r.dsn_replica, weight: Number(r.weight), state: r.state === 'draining' && r.shard_id === p.shardId ? 'active' : r.state })),
        placements: left.map((r) => ({ tenantId: r.tenant_id, shardId: r.shard_id, epoch: Number(r.epoch), status: r.status })),
        overrides: overrides.map((r) => ({ tenantId: r.tenant_id, shardId: r.shard_id, reason: r.reason, createdBy: r.created_by })),
      });
      await this.addMoves(c, planId, outcome.moves, operator);
      await c.query(`UPDATE rebalance_plans SET totals = totals || jsonb_build_object('planned', (totals->>'planned')::int + $2::int, 'topped_up', coalesce((totals->>'topped_up')::int, 0) + $2::int), updated_at = now() WHERE plan_id = $1`, [planId, outcome.moves.length]);
      return outcome.moves.length;
    });
  }

  async get(planId: string): Promise<RebalancePlan> {
    const r = await this.dir.q(`SELECT ${PLAN_COLS} FROM rebalance_plans WHERE plan_id = $1`, [planId]);
    if (!r[0]) throw new UnknownPlanError(planId);
    return toPlan(r[0]);
  }

  async list(o: { states?: readonly PlanState[]; limit?: number } = {}): Promise<RebalancePlan[]> {
    const r = await this.dir.q(`SELECT ${PLAN_COLS} FROM rebalance_plans WHERE ($1::text[] IS NULL OR state = ANY($1)) ORDER BY created_at DESC LIMIT $2`, [o.states ? [...o.states] : null, o.limit ?? 50]);
    return r.map(toPlan);
  }

  /** The plan's migrations (oldest first: the batch order). */
  async migrationsOf(planId: string): Promise<Migration[]> {
    return this.migrations.listByPlan(planId);
  }

  /** queued -> claimable (only while the plan is RUNNING: a pause or an abort in between wins). */
  async release(planId: string, migrationIds: string[]): Promise<number> {
    if (migrationIds.length === 0) return 0;
    const r = await this.dir.q(
      `UPDATE tenant_migrations m SET queued = false, progress = m.progress || jsonb_build_object('released_at', now()), updated_at = now() FROM rebalance_plans p
        WHERE m.migration_id = ANY($2) AND m.plan_id = $1 AND m.queued AND p.plan_id = $1 AND p.state = 'RUNNING' RETURNING m.migration_id`,
      [planId, migrationIds],
    );
    return r.length;
  }

  /** A state change of the plan (from one of `from`), with optional fields. null when the plan was not in `from`. */
  async setState(planId: string, from: readonly PlanState[], to: PlanState, o: { pausedReason?: string | null; totals?: Record<string, unknown> } = {}): Promise<RebalancePlan | null> {
    const r = await this.dir.q(
      `UPDATE rebalance_plans SET state = $3, updated_at = now(),
              paused_reason = CASE WHEN $4::boolean THEN $5 ELSE paused_reason END,
              totals = totals || $6::jsonb,
              started_at = CASE WHEN $3 = 'RUNNING' THEN coalesce(started_at, now()) ELSE started_at END,
              finished_at = CASE WHEN $3 IN ('DONE', 'ABORTED') THEN now() ELSE finished_at END
        WHERE plan_id = $1 AND state = ANY($2) RETURNING ${PLAN_COLS}`,
      [planId, [...from], to, o.pausedReason !== undefined, o.pausedReason ?? null, JSON.stringify(o.totals ?? {})],
    );
    return r[0] ? toPlan(r[0]) : null;
  }

  async mergeTotals(planId: string, totals: Record<string, unknown>): Promise<void> {
    await this.dir.q('UPDATE rebalance_plans SET totals = totals || $2::jsonb, updated_at = now() WHERE plan_id = $1', [planId, JSON.stringify(totals)]);
  }

  private async must(planId: string, p: RebalancePlan | null, want: string): Promise<RebalancePlan> {
    if (p) return p;
    const cur = await this.get(planId);
    throw new DirectoryConflictError(`plan ${planId} is ${cur.state}: cannot ${want}`);
  }

  async start(planId: string): Promise<RebalancePlan> {
    return this.must(planId, await this.setState(planId, ['PLANNED'], 'RUNNING', { pausedReason: null }), 'start');
  }

  /** Operator (or guard rail) pause: no new migration is released; the ones moving finish. */
  async pause(planId: string, reason: string): Promise<RebalancePlan> {
    const cur = await this.get(planId);
    if (cur.state === 'PAUSED') return cur;
    return this.must(planId, await this.setState(planId, ['RUNNING', 'PLANNED'], 'PAUSED', { pausedReason: reason }), 'pause');
  }

  /** PAUSED (or PLANNED) -> RUNNING: the rebalancer continues from where the plan is. */
  async resume(planId: string): Promise<RebalancePlan> {
    const cur = await this.get(planId);
    if (cur.state === 'RUNNING') return cur;
    return this.must(planId, await this.setState(planId, ['PAUSED', 'PLANNED'], 'RUNNING', { pausedReason: null }), 'resume');
  }

  /**
   * Abort: the plan is ABORTED at once (nothing more is released), every migration of it not past the directory flip
   * is aborted (ABORTING: a worker removes the target's copy; a queued one never ran and ends ABORTED the same way).
   * Moves already past the flip stay where they are: the tenant lives on its target, a placement like any other.
   */
  async abort(planId: string, operator: string, reason = 'plan aborted'): Promise<{ plan: RebalancePlan; aborted: number; kept: number }> {
    const plan = await this.must(planId, await this.setState(planId, OPEN_PLAN_STATES, 'ABORTED', { pausedReason: reason }), 'abort');
    let aborted = 0;
    let kept = 0;
    for (const m of await this.migrationsOf(planId)) {
      if (FINAL_STATES.includes(m.state) || isMoved(m)) {
        if (m.state !== 'ABORTED') kept++;
        continue;
      }
      try {
        await this.migrations.abort(m.migrationId, operator, reason);
        aborted++;
      } catch {
        kept++; // flipped in between: it stays on its target
      }
    }
    await this.mergeTotals(planId, { aborted_migrations: aborted, kept_migrations: kept });
    return { plan: await this.get(planId), aborted, kept };
  }
}
