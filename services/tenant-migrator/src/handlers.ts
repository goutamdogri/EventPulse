// The state handlers of a tenant migration (Stage 6, step 6a, S6-F6). Each runs with the migration's lease; every
// write to the directory (progress, transition) is guarded by the lease token, so a worker that lost its lease stops
// at its next write. The source stays authoritative for reads and writes through COPYING and DUAL_WRITE.
//
//   PLANNED     target empty for the tenant (else: an error for the operator); the tenant's leftover changelog
//               cleared (only before capture exists); capture ON (migration_capture on the source)
//               [crash: migrator:after-capture-before-state]; wait for the write transactions that were already
//               running (they might not have seen the capture row); -> COPYING
//   COPYING     one REPEATABLE READ READ ONLY snapshot on the source; per table in FK order, keyset batches by primary
//               key upserted on the target [crash: migrator:mid-copy-batch]; the cursor saved after each batch; rate
//               limited (MIGRATION_ROWS_PER_S); sequences bumped on the target; -> DUAL_WRITE
//   DUAL_WRITE  the catch-up: the tenant's changelog rows, oldest first; for each key the CURRENT source row is re-read:
//               present -> upsert on the target, absent -> delete there [crash: migrator:mid-catchup]; then those
//               changelog rows are deleted. Caught up (lag <= CATCHUP_MAX_ROWS for CATCHUP_STABLE_MS) is recorded in
//               progress.caught_up_at; caught up -> VERIFYING (step 6b; cutover.ts), unless MIGRATION_HOLD_AT=DUAL_WRITE
//   ABORTING    capture off, the tenant's changelog cleared, the tenant's rows deleted on the target, a freezing
//               fence of this migration removed from the source (step 6b); -> ABORTED
//
// Step 6b: every write of the migrator on the target passes the tenant fence (withBypass): a tenant moving back to a
// shard it left carries that shard's old moved fence until the cutover removes it.
//
// The changelog is consumed as a queue (delete what was applied) instead of a seq cursor: a transaction that took a
// lower seq can commit AFTER one with a higher seq, and a cursor moved past the higher one would skip it forever.
// Re-reading the current row makes re-application and any order harmless.
import type { Pool } from 'pg';
import type { FaultInjector } from '@eventpulse/fault-injector';
import { TENANT_TABLES, tenantTable } from '@eventpulse/shard-router';
import type { Migration, MigrationStore } from '@eventpulse/shard-router';
import type { MigratorConfig } from './config.js';
import type { MigratorMetrics } from './metrics.js';
import { bumpSequences, countTenant, currentRow, deleteKey, deleteTenant, pkOf, readBatch, upsertRows, withBypass } from './rows.js';

export class Stopped extends Error {
  constructor(why: string) {
    super(why);
    this.name = 'Stopped';
  }
}

export interface Ctx {
  m: Migration;
  token: number;
  store: MigrationStore;
  source: Pool;
  target: Pool;
  cfg: MigratorConfig;
  faults: FaultInjector;
  metrics: MigratorMetrics;
  log: (line: string) => void;
  /** Throws Stopped when the lease was lost or the process is stopping. */
  check(): void;
  operator: string;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// --------------------------------------------------------------------------------------------------------- PLANNED
export async function planned(ctx: Ctx): Promise<Migration> {
  const t0 = performance.now();
  const { m, source, target } = ctx;
  const onTarget = Object.entries(await countTenant(target, m.tenantId)).filter(([, n]) => n > 0);
  if (onTarget.length > 0) throw new Error(`target ${m.targetShard} already holds rows of ${m.tenantId} (${onTarget.map(([t, n]) => `${t}: ${n}`).join(', ')}): abort cleans them`);
  if (ctx.cfg.capture) {
    const has = await source.query('SELECT migration_id FROM migration_capture WHERE tenant_id = $1', [m.tenantId]);
    if (has.rowCount === 0) {
      await source.query('DELETE FROM migration_changelog WHERE tenant_id = $1', [m.tenantId]); // an earlier aborted run's leftovers
      await source.query('INSERT INTO migration_capture (tenant_id, migration_id) VALUES ($1, $2) ON CONFLICT DO NOTHING', [m.tenantId, m.migrationId]);
    } else if (has.rows[0].migration_id !== m.migrationId) throw new Error(`${m.tenantId} is captured by another migration (${has.rows[0].migration_id})`);
    ctx.faults.hit('migrator:after-capture-before-state');
    await waitInFlight(ctx);
  } else {
    ctx.log(`[migrator] ${m.migrationId}: MIGRATION_CAPTURE=off (experiment): writes during the copy will be LOST on the target`);
  }
  ctx.check();
  const next = await ctx.store.transition(m.migrationId, ctx.token, 'COPYING', ctx.operator, { progress: { capture: ctx.cfg.capture, capture_started_at: new Date().toISOString(), tables: {} }, detail: { capture: ctx.cfg.capture } });
  ctx.metrics.duration.labels('planned').observe((performance.now() - t0) / 1000);
  return next;
}

/**
 * The write transactions running when capture started may have evaluated the trigger before the capture row was
 * visible to them. Wait until every transaction that had an xid then has ended (read-only transactions have none:
 * another migration's long copy snapshot does not block this).
 */
export async function waitInFlight(ctx: Ctx): Promise<void> {
  const r = await ctx.source.query('SELECT array(SELECT x::text FROM pg_snapshot_xip(pg_current_snapshot()) x) AS xids');
  const xids: string[] = r.rows[0].xids;
  const deadline = Date.now() + ctx.cfg.inflightWaitMs;
  let left = xids;
  while (left.length > 0) {
    const s = await ctx.source.query("SELECT array(SELECT x FROM unnest($1::text[]) x WHERE pg_xact_status(x::xid8) = 'in progress') AS left", [left]);
    left = s.rows[0].left;
    if (left.length === 0) return;
    if (Date.now() > deadline) throw new Error(`write transactions running since capture started did not end within ${ctx.cfg.inflightWaitMs} ms: ${left.join(', ')}`);
    ctx.check();
    await sleep(50);
  }
}

// --------------------------------------------------------------------------------------------------------- COPYING
interface TableProgress {
  cursor: unknown[] | null;
  rows: number;
  done: boolean;
}

/**
 * Before a write to the target: the lease is still ours (a token-guarded heartbeat; LeaseLostError otherwise). A
 * takeover (an operator abort, another worker) would otherwise be seen only at the next heartbeat tick (leaseMs / 3),
 * and this worker could write to a target the new holder has just cleaned. What is left is the one write already
 * in flight: ABORTING deletes the target's rows a second time after ABORT_SETTLE_MS for it.
 */
async function stillOurs(ctx: Ctx): Promise<void> {
  ctx.check();
  await ctx.store.heartbeat(ctx.m.migrationId, ctx.token, ctx.cfg.leaseMs);
}

export async function copying(ctx: Ctx): Promise<Migration> {
  const t0 = performance.now();
  const { m } = ctx;
  const tables: Record<string, TableProgress> = { ...(m.progress.tables ?? {}) };
  const c = await ctx.source.connect();
  let broken = false;
  try {
    await c.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY'); // one consistent snapshot for the whole copy
    for (const t of TENANT_TABLES) {
      const p: TableProgress = tables[t.table] ?? { cursor: null, rows: 0, done: false };
      while (!p.done) {
        ctx.check();
        const b0 = performance.now();
        const rows = await readBatch(c, t, m.tenantId, p.cursor, ctx.cfg.batch);
        if (rows.length > 0) {
          await stillOurs(ctx);
          await withBypass(ctx.target, (tc) => upsertRows(tc, t, rows));
          ctx.faults.hit('migrator:mid-copy-batch', { rows: rows.length });
          p.cursor = pkOf(t, rows[rows.length - 1]);
          p.rows += rows.length;
          ctx.metrics.rowsCopied.labels(t.table).inc(rows.length);
        }
        if (rows.length < ctx.cfg.batch) p.done = true;
        tables[t.table] = p;
        await ctx.store.saveProgress(m.migrationId, ctx.token, { tables });
        const ms = performance.now() - b0;
        if (rows.length > 0) ctx.metrics.rowsPerSecond.set(rows.length / Math.max(ms / 1000, 0.001));
        if (ctx.cfg.rowsPerS > 0 && rows.length > 0) {
          const budget = (rows.length / ctx.cfg.rowsPerS) * 1000;
          if (budget > ms) await sleep(budget - ms);
        }
      }
    }
    await c.query('COMMIT');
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
  await bumpSequences(ctx.target);
  ctx.check();
  const copied = Object.values(tables).reduce((n, p) => n + p.rows, 0);
  const next = await ctx.store.transition(m.migrationId, ctx.token, 'DUAL_WRITE', ctx.operator, { progress: { copied_at: new Date().toISOString(), rows_copied: copied }, detail: { rows_copied: copied } });
  ctx.metrics.duration.labels('copying').observe((performance.now() - t0) / 1000);
  ctx.log(`[migrator] ${m.migrationId}: copied ${copied} rows of ${m.tenantId} ${m.sourceShard} -> ${m.targetShard}`);
  return next;
}

// ------------------------------------------------------------------------------------------------------ DUAL_WRITE
/** One catch-up round: apply up to a batch of the tenant's changelog. Returns the keys applied and the lag left. */
export async function catchUpOnce(ctx: Ctx): Promise<{ applied: number; lag: number }> {
  const { m, source, target } = ctx;
  const r = await source.query('SELECT seq, tbl, pk FROM migration_changelog WHERE tenant_id = $1 ORDER BY seq LIMIT $2', [m.tenantId, ctx.cfg.batch]);
  if (r.rowCount === 0) return { applied: 0, lag: 0 };
  const latest = new Map<string, { tbl: string; pk: Record<string, unknown> }>();
  for (const row of r.rows) latest.set(`${row.tbl}|${JSON.stringify(row.pk)}`, { tbl: row.tbl, pk: row.pk });
  const order = (name: string) => TENANT_TABLES.findIndex((t) => t.table === name);
  const keys = [...latest.values()].sort((a, b) => order(a.tbl) - order(b.tbl));
  const ups: { t: ReturnType<typeof tenantTable>; row: Record<string, unknown> }[] = [];
  const dels: { t: ReturnType<typeof tenantTable>; pk: unknown[] }[] = [];
  for (const k of keys) {
    const t = tenantTable(k.tbl);
    const pk = t.pk.map((c) => k.pk[c]);
    const cur = await currentRow(source, t, pk);
    if (cur) ups.push({ t, row: cur });
    else dels.push({ t, pk });
  }
  await stillOurs(ctx);
  await withBypass(target, async (c) => {
    for (const u of ups) await upsertRows(c, u.t, [u.row]); // parents first
    for (const d of dels.reverse()) await deleteKey(c, d.t, d.pk); // children first
  });
  ctx.faults.hit('migrator:mid-catchup', { rows: keys.length });
  await source.query('DELETE FROM migration_changelog WHERE seq = ANY($1::bigint[])', [r.rows.map((x) => x.seq)]);
  ctx.metrics.applied.inc(keys.length);
  const lag = Number((await source.query('SELECT count(*) AS n FROM migration_changelog WHERE tenant_id = $1', [m.tenantId])).rows[0].n);
  return { applied: keys.length, lag };
}

/** The catch-up loop: caught up -> VERIFYING; with MIGRATION_HOLD_AT=DUAL_WRITE until the lease is lost / the process stops. */
export async function dualWrite(ctx: Ctx): Promise<Migration> {
  const { m } = ctx;
  let stableSince: number | null = null;
  let caughtUp = !!m.progress.caught_up_at;
  let applied = Number(m.progress.applied ?? 0);
  let lastSave = 0;
  for (;;) {
    ctx.check();
    const r = await catchUpOnce(ctx);
    applied += r.applied;
    ctx.metrics.lag.labels(m.migrationId).set(r.lag);
    const now = Date.now();
    if (r.lag <= ctx.cfg.catchupMaxRows) stableSince ??= now;
    else stableSince = null;
    const ready = stableSince !== null && now - stableSince >= ctx.cfg.catchupStableMs;
    if ((ready && !caughtUp) || now - lastSave > 1_000) {
      // also the token check: an operator abort or a takeover stops this loop here
      // caught_up_at: the first time; in_sync_at: the latest save while caught up (what 6b's verification waits for)
      const at = new Date().toISOString();
      await ctx.store.saveProgress(m.migrationId, ctx.token, { applied, lag: r.lag, ...(ready && !caughtUp ? { caught_up_at: at } : {}), ...(ready ? { in_sync_at: at } : {}) });
      if (ready && !caughtUp) ctx.log(`[migrator] ${m.migrationId}: ${m.tenantId} caught up on ${m.targetShard} (lag ${r.lag})`);
      caughtUp ||= ready;
      lastSave = now;
      if (ready && ctx.cfg.holdAt !== 'DUAL_WRITE') {
        ctx.check();
        return ctx.store.transition(m.migrationId, ctx.token, 'VERIFYING', ctx.operator, { progress: { verify_started_at: at }, detail: { applied, lag: r.lag } });
      }
    }
    if (r.applied === 0) await sleep(100);
  }
}

// -------------------------------------------------------------------------------------------------------- ABORTING
export async function aborting(ctx: Ctx): Promise<Migration> {
  const t0 = performance.now();
  const { m, source, target } = ctx;
  await source.query('DELETE FROM migration_capture WHERE tenant_id = $1 AND migration_id = $2', [m.tenantId, m.migrationId]);
  await source.query('DELETE FROM migration_changelog WHERE tenant_id = $1', [m.tenantId]);
  // step 6b: an abort during the cutover (before the flip) unfreezes the tenant
  await source.query("DELETE FROM tenant_fence WHERE tenant_id = $1 AND state = 'freezing' AND migration_id = $2", [m.tenantId, m.migrationId]);
  const deleted = await withBypass(target, (c) => deleteTenant(c, m.tenantId));
  // the previous holder (fenced out by the abort's takeover) may have had one target write in flight: let it land,
  // then delete again (stillOurs() stops it before any further write)
  if (ctx.cfg.abortSettleMs > 0) {
    await sleep(ctx.cfg.abortSettleMs);
    const late = await withBypass(target, (c) => deleteTenant(c, m.tenantId));
    for (const [t, n] of Object.entries(late)) deleted[t] = (deleted[t] ?? 0) + n;
  }
  if (m.progress.old_target_fence_removed) {
    // the cutover had removed the target's old moved fence: put it back (the tenant stays on the source)
    await target.query("INSERT INTO tenant_fence (tenant_id, state, moved_to, epoch, migration_id) VALUES ($1, 'moved', $2, 0, $3) ON CONFLICT (tenant_id) DO NOTHING", [m.tenantId, m.sourceShard, m.migrationId]);
  }
  ctx.check();
  const next = await ctx.store.transition(m.migrationId, ctx.token, 'ABORTED', ctx.operator, { detail: { target_rows_deleted: deleted } });
  ctx.metrics.duration.labels('abort').observe((performance.now() - t0) / 1000);
  ctx.log(`[migrator] ${m.migrationId}: aborted; target ${m.targetShard} cleaned, capture stopped on ${m.sourceShard}`);
  return next;
}
