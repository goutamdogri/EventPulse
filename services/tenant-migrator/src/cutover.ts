// The second half of a tenant migration (Stage 6, step 6b, S6-F6): verification, the cutover with its short write
// freeze and storage-level fencing, the cleanup of the old shard.
//
//   VERIFYING  per tenant table, count + sum + bit_xor of a hash of each row (jsonb text), in SQL on both shards.
//              Writes go on meanwhile, so a mismatch is narrowed to rows (both sides' (key, hash) pairs by key range)
//              and each differing key is re-checked: a key whose change is still in the changelog is in flight (the
//              catch-up will apply it), anything else is a real difference. None -> CUTOVER. Real differences ->
//              back to DUAL_WRITE (progress.verify_failures + 1), and ABORTING with the diff in `error` once
//              VERIFY_MAX_RETRIES is reached (the migrator never repairs a difference it cannot explain)
//   CUTOVER    idempotent sub-steps, each checking what is already true (a restart continues where it stopped):
//                1. freezing fence on the source (tenant_fence; the fence trigger rejects the tenant's writes with
//                   EP002: routers wait and retry)                         [crash: migrator:after-freeze-before-drain]
//                2. wait for the write transactions running when the fence committed, drain the changelog to zero
//                3. final verification: counts and checksums must be EQUAL now (nothing can write)
//                   over CUTOVER_MAX_FREEZE_MS or not equal -> unfreeze, back to DUAL_WRITE
//                4. an old moved fence of the tenant on the target (it moved away from there before) is removed
//                5. the directory flip (MigrationStore.flip: placement, epoch, audit, config.changed kind=shard_map,
//                   one transaction, guarded by the lease token)   [crash: migrator:after-directory-flip-before-moved-fence]
//                6. moved fence on the source (EP001: routers refresh their map and retry on the target); capture off
//              -> CLEANUP with cleanup_after = now + MIGRATION_SAFETY_PERIOD_MS
//              MIGRATION_FENCING=off (experiment): no freeze and no moved fence (steps 1 and 6 skipped), no final
//              verification (writes go on): the proof that a stale router then writes to the old shard
//   CLEANUP    after cleanup_after: the tenant's rows deleted on the source in batches, children first (the fence
//              bypass: the moved fence would reject them) [crash: migrator:mid-cleanup]; the moved fence stays (it
//              fences stale routers until the tenant moves back here, whose cutover removes it); -> DONE
import type { Pool } from 'pg';
import { TENANT_TABLES, tenantTable } from '@eventpulse/shard-router';
import type { Migration, TenantTable } from '@eventpulse/shard-router';
import { catchUpOnce, waitInFlight } from './handlers.js';
import type { Ctx } from './handlers.js';
import { deleteTenantBatch, rowHash, rowHashes, tableSum, withBypass } from './rows.js';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const MAX_REPORTED = 20;

export interface Difference {
  table: string;
  pk: unknown[];
  source: string | null;
  target: string | null;
}

export interface VerifyResult {
  /** tables whose count or checksums differ */
  tables: string[];
  /** differing rows that are not pending changes (at most MAX_REPORTED kept) */
  real: Difference[];
  realCount: number;
  /** differing rows whose change is still in the changelog */
  inFlight: number;
  ms: number;
}

/** count + checksums per table on both sides; the tables that differ. */
async function mismatchedTables(ctx: Ctx, mid: boolean): Promise<string[]> {
  const out: string[] = [];
  let i = 0;
  for (const t of TENANT_TABLES) {
    ctx.check();
    const [a, b] = await Promise.all([tableSum(ctx.source, t, ctx.m.tenantId), tableSum(ctx.target, t, ctx.m.tenantId)]);
    if (a.n !== b.n || a.sum !== b.sum || a.xor !== b.xor) out.push(t.table);
    if (mid && ++i === Math.ceil(TENANT_TABLES.length / 2)) ctx.faults.hit('migrator:mid-verify', { rows: i });
  }
  return out;
}

/** The keys whose row differs between source and target, walking the source by key range. */
async function differingKeys(ctx: Ctx, t: TenantTable): Promise<Difference[]> {
  const out: Difference[] = [];
  let after: unknown[] | null = null;
  for (;;) {
    ctx.check();
    const src = await rowHashes(ctx.source, t, ctx.m.tenantId, after, null, ctx.cfg.verifyDiffBatch);
    const end = src.length < ctx.cfg.verifyDiffBatch ? null : src[src.length - 1].pk; // last batch: the target's rest
    const dst = await rowHashes(ctx.target, t, ctx.m.tenantId, after, end, 0);
    const s = new Map(src.map((x) => [JSON.stringify(x.pk), x]));
    const d = new Map(dst.map((x) => [JSON.stringify(x.pk), x]));
    for (const [k, x] of s) if (d.get(k)?.h !== x.h) out.push({ table: t.table, pk: x.pk, source: x.h, target: d.get(k)?.h ?? null });
    for (const [k, x] of d) if (!s.has(k)) out.push({ table: t.table, pk: x.pk, source: null, target: x.h });
    if (!end) return out;
    after = end;
  }
}

/** Is a change of this key still in the changelog (in flight: the catch-up will apply it)? */
async function pending(source: Pool, tenantId: string, d: Difference): Promise<boolean> {
  const t = tenantTable(d.table);
  // typed comparison (the changelog key is jsonb written in the writer's session: compare as the column types)
  const eq = t.pk.map((c, i) => `r."${c}" = $${i + 3}`).join(' AND ');
  const r = await source.query(
    `SELECT 1 FROM migration_changelog c, jsonb_populate_record(NULL::"${t.table}", c.pk) r WHERE c.tenant_id = $1 AND c.tbl = $2 AND ${eq} LIMIT 1`,
    [tenantId, d.table, ...d.pk],
  );
  return (r.rowCount ?? 0) > 0;
}

/**
 * Verify source = target for the tenant. `frozen`: nothing writes (the cutover): every difference is real.
 * Otherwise a differing key is re-checked: target row, then source row, then the changelog (the order matters: a
 * source change committed after the source read is in the changelog, so it is never taken for a real difference).
 */
export async function verify(ctx: Ctx, o: { frozen: boolean; phase: 'pre' | 'final' }): Promise<VerifyResult> {
  const t0 = performance.now();
  const tables = await mismatchedTables(ctx, o.phase === 'pre');
  const real: Difference[] = [];
  let realCount = 0;
  let inFlight = 0;
  for (const name of tables) {
    const t = tenantTable(name);
    for (const d of await differingKeys(ctx, t)) {
      let isReal = true;
      if (!o.frozen) {
        const tgt = await rowHash(ctx.target, t, d.pk);
        const src = await rowHash(ctx.source, t, d.pk);
        if (tgt === src) isReal = false; // applied meanwhile
        else if (await pending(ctx.source, ctx.m.tenantId, d)) isReal = false;
      }
      if (isReal) {
        realCount++;
        if (real.length < MAX_REPORTED) real.push(d);
      } else inFlight++;
    }
  }
  const result = realCount > 0 ? 'mismatch' : inFlight > 0 ? 'in_flight' : 'match';
  ctx.metrics.verify.labels(o.phase, result).inc();
  return { tables, real, realCount, inFlight, ms: Math.round(performance.now() - t0) };
}

const summary = (v: VerifyResult) =>
  `verification found ${v.realCount} differing row(s) in ${v.tables.join(', ')}: ${v.real
    .slice(0, 5)
    .map((d) => `${d.table} ${JSON.stringify(d.pk)} (source ${d.source ?? 'absent'}, target ${d.target ?? 'absent'})`)
    .join('; ')}`;

/** Real differences: back to DUAL_WRITE, or ABORTING once VERIFY_MAX_RETRIES verifications failed. */
async function failVerification(ctx: Ctx, v: VerifyResult, phase: 'pre' | 'final'): Promise<Migration> {
  const failures = Number(ctx.m.progress.verify_failures ?? 0) + 1;
  const diff = { tables: v.tables, rows: v.realCount, sample: v.real, phase };
  const msg = summary(v);
  ctx.log(`[migrator] ${ctx.m.migrationId}: ${msg} (failure ${failures} of ${ctx.cfg.verifyMaxRetries})`);
  if (failures >= ctx.cfg.verifyMaxRetries) {
    return ctx.store.transition(ctx.m.migrationId, ctx.token, 'ABORTING', ctx.operator, { progress: { verify_failures: failures, last_verify: diff }, error: msg, detail: { reason: 'verification failed', ...diff } });
  }
  return ctx.store.transition(ctx.m.migrationId, ctx.token, 'DUAL_WRITE', ctx.operator, { progress: { verify_failures: failures, last_verify: diff, in_sync_at: null, caught_up_at: null }, error: msg, detail: { reason: 'verification failed', ...diff } });
}

// ------------------------------------------------------------------------------------------------------- VERIFYING
export async function verifying(ctx: Ctx): Promise<Migration> {
  const t0 = performance.now();
  for (let i = 0; i < 20; i++) if ((await catchUpOnce(ctx)).lag === 0) break; // fewer in-flight keys to re-check
  const v = await verify(ctx, { frozen: false, phase: 'pre' });
  ctx.check();
  ctx.metrics.duration.labels('verifying').observe((performance.now() - t0) / 1000);
  if (v.realCount > 0) return failVerification(ctx, v, 'pre');
  ctx.log(`[migrator] ${ctx.m.migrationId}: verified ${ctx.m.tenantId} on ${ctx.m.targetShard} in ${v.ms} ms (${v.inFlight} row(s) in flight)`);
  return ctx.store.transition(ctx.m.migrationId, ctx.token, 'CUTOVER', ctx.operator, { progress: { verified_at: new Date().toISOString(), verify_ms: v.ms, verify_in_flight: v.inFlight }, error: null, detail: { verify_ms: v.ms, in_flight: v.inFlight, mismatched_tables: v.tables } });
}

// --------------------------------------------------------------------------------------------------------- CUTOVER
async function fence(ctx: Ctx): Promise<{ frozenAt: number }> {
  const { m, source } = ctx;
  const epoch = (await ctx.store.dir.epoch()) + 1; // informational: the flip's epoch is the moved fence's
  await source.query("INSERT INTO tenant_fence (tenant_id, state, epoch, migration_id) VALUES ($1, 'freezing', $2, $3) ON CONFLICT (tenant_id) DO NOTHING", [m.tenantId, epoch, m.migrationId]);
  const f = await source.query('SELECT state, migration_id, extract(epoch FROM at) * 1000 AS at_ms FROM tenant_fence WHERE tenant_id = $1', [m.tenantId]);
  const row = f.rows[0];
  if (row.migration_id !== m.migrationId || row.state !== 'freezing') throw new Error(`${m.tenantId} on ${m.sourceShard} is fenced by ${row.migration_id} (${row.state}), not by this migration`);
  return { frozenAt: Number(row.at_ms) };
}

async function unfreeze(ctx: Ctx): Promise<void> {
  await ctx.source.query("DELETE FROM tenant_fence WHERE tenant_id = $1 AND state = 'freezing' AND migration_id = $2", [ctx.m.tenantId, ctx.m.migrationId]);
}

/** Back to DUAL_WRITE from a cutover that did not flip (freeze too long, final verification failed). */
async function backOff(ctx: Ctx, why: 'freeze_exceeded' | 'final_mismatch', v?: VerifyResult): Promise<Migration> {
  await unfreeze(ctx);
  ctx.metrics.cutover.labels(why).inc();
  if (why === 'final_mismatch' && v) return failVerification(ctx, v, 'final');
  const attempts = Number(ctx.m.progress.freeze_exceeded ?? 0) + 1;
  const msg = `the cutover freeze exceeded CUTOVER_MAX_FREEZE_MS (${ctx.cfg.maxFreezeMs} ms): unfrozen, back to DUAL_WRITE (attempt ${attempts})`;
  ctx.log(`[migrator] ${ctx.m.migrationId}: ${msg}`);
  if (attempts >= ctx.cfg.verifyMaxRetries) return ctx.store.transition(ctx.m.migrationId, ctx.token, 'ABORTING', ctx.operator, { progress: { freeze_exceeded: attempts }, error: msg, detail: { reason: 'freeze exceeded', attempts } });
  return ctx.store.transition(ctx.m.migrationId, ctx.token, 'DUAL_WRITE', ctx.operator, { progress: { freeze_exceeded: attempts, in_sync_at: null, caught_up_at: null }, error: msg, detail: { reason: 'freeze exceeded', max_freeze_ms: ctx.cfg.maxFreezeMs } });
}

export async function cutover(ctx: Ctx): Promise<Migration> {
  const t0 = performance.now();
  const { m, source, target } = ctx;
  const fencing = ctx.cfg.fencing && m.progress.fencing !== false;
  let freezeMs: number | null = m.progress.freeze_ms ?? null;
  if (!m.progress.flipped_at) {
    let frozenAt = Date.now();
    if (fencing) {
      ({ frozenAt } = await fence(ctx));
      ctx.faults.hit('migrator:after-freeze-before-drain');
      await waitInFlight(ctx);
    } else ctx.log(`[migrator] ${m.migrationId}: MIGRATION_FENCING=off (experiment): no freeze, no moved fence: a stale router will write to ${m.sourceShard}`);
    const over = () => fencing && Date.now() - frozenAt > ctx.cfg.maxFreezeMs;
    for (;;) {
      ctx.check();
      if (over()) return backOff(ctx, 'freeze_exceeded');
      const r = await catchUpOnce(ctx);
      if (r.lag === 0 && r.applied === 0) break;
    }
    if (fencing) {
      const v = await verify(ctx, { frozen: true, phase: 'final' });
      if (v.realCount > 0 || v.tables.length > 0) return backOff(ctx, 'final_mismatch', v);
      if (over()) return backOff(ctx, 'freeze_exceeded');
    }
    // the tenant moved away from the target once: its old moved fence would reject the tenant's writes there
    const old = await target.query("DELETE FROM tenant_fence WHERE tenant_id = $1 AND state = 'moved' RETURNING migration_id", [m.tenantId]);
    if ((old.rowCount ?? 0) > 0) {
      ctx.log(`[migrator] ${m.migrationId}: removed the old moved fence of ${m.tenantId} on ${m.targetShard} (left by ${old.rows[0].migration_id})`);
      ctx.m = await ctx.store.saveProgress(m.migrationId, ctx.token, { old_target_fence_removed: true }); // an abort puts it back
    }
    ctx.check();
    const flip = await ctx.store.flip(m.migrationId, ctx.token, ctx.operator);
    freezeMs = fencing ? Date.now() - frozenAt : 0;
    if (fencing) ctx.metrics.freeze.observe(freezeMs / 1000);
    ctx.metrics.cutover.labels('flipped').inc();
    ctx.log(`[migrator] ${m.migrationId}: directory flipped ${m.tenantId} ${m.sourceShard} -> ${m.targetShard} (epoch ${flip.epoch}, freeze ${freezeMs} ms)`);
    ctx.m = await ctx.store.saveProgress(m.migrationId, ctx.token, { freeze_ms: freezeMs, fencing });
  }
  ctx.faults.hit('migrator:after-directory-flip-before-moved-fence');
  const epoch = Number(ctx.m.progress.flip_epoch ?? 0);
  if (fencing) {
    await source.query(
      `INSERT INTO tenant_fence (tenant_id, state, moved_to, epoch, migration_id) VALUES ($1, 'moved', $2, $3, $4)
       ON CONFLICT (tenant_id) DO UPDATE SET state = 'moved', moved_to = EXCLUDED.moved_to, epoch = EXCLUDED.epoch, migration_id = EXCLUDED.migration_id, at = now()`,
      [m.tenantId, m.targetShard, epoch, m.migrationId],
    );
  }
  await source.query('DELETE FROM migration_capture WHERE tenant_id = $1 AND migration_id = $2', [m.tenantId, m.migrationId]);
  await source.query('DELETE FROM migration_changelog WHERE tenant_id = $1', [m.tenantId]);
  ctx.check();
  const cleanupAfter = new Date(Date.now() + ctx.cfg.safetyPeriodMs);
  const next = await ctx.store.transition(m.migrationId, ctx.token, 'CLEANUP', ctx.operator, {
    progress: { cutover_at: new Date().toISOString(), moved_fence: fencing },
    cleanupAfter,
    error: null,
    detail: { epoch, freeze_ms: freezeMs, fencing, cleanup_after: cleanupAfter.toISOString() },
  });
  ctx.metrics.duration.labels('cutover').observe((performance.now() - t0) / 1000);
  return next;
}

// --------------------------------------------------------------------------------------------------------- CLEANUP
/** Returns null when the safety period is not over (the lease was given back until then). */
export async function cleanup(ctx: Ctx): Promise<Migration | null> {
  const { m } = ctx;
  if (m.cleanupAfter && m.cleanupAfter.getTime() > Date.now()) {
    const wait = m.cleanupAfter.getTime() - Date.now();
    if (wait > ctx.cfg.leaseMs) {
      await ctx.store.snooze(m.migrationId, ctx.token, m.cleanupAfter);
      return null;
    }
    while (Date.now() < m.cleanupAfter.getTime()) {
      ctx.check();
      await sleep(Math.min(100, m.cleanupAfter.getTime() - Date.now()));
    }
  }
  const t0 = performance.now();
  const deleted: Record<string, number> = { ...(m.progress.cleaned ?? {}) };
  for (const t of [...TENANT_TABLES].reverse()) {
    for (;;) {
      ctx.check();
      const n = await withBypass(ctx.source, (c) => deleteTenantBatch(c, t, m.tenantId, ctx.cfg.batch));
      if (n === 0) break;
      deleted[t.table] = (deleted[t.table] ?? 0) + n;
      ctx.metrics.cleaned.labels(t.table).inc(n);
      ctx.faults.hit('migrator:mid-cleanup', { rows: n });
      if (n < ctx.cfg.batch) break;
    }
  }
  ctx.check();
  const total = Object.values(deleted).reduce((a, b) => a + b, 0);
  const next = await ctx.store.transition(m.migrationId, ctx.token, 'DONE', ctx.operator, { progress: { cleaned: deleted, cleaned_at: new Date().toISOString() }, detail: { source_rows_deleted: total } });
  ctx.metrics.duration.labels('cleanup').observe((performance.now() - t0) / 1000);
  ctx.log(`[migrator] ${m.migrationId}: DONE; ${total} rows of ${m.tenantId} deleted on ${m.sourceShard}`);
  return next;
}
