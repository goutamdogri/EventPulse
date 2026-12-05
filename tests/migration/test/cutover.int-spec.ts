// Stage 6 (step 6b, S6-F6): a tenant migration to the end (VERIFYING -> CUTOVER -> CLEANUP -> DONE) through
// services/tenant-migrator, on the test shards and directory_test.
//
//   - a full move under writes from 3 routers: zero lost, zero duplicated, the freeze measured
//   - a stale router (it never refreshes on its own) keeps writing after the cutover: every write is fenced (EP001)
//     and retried on the target, nothing lands on the source after the fence; a stale READ is redirected too
//   - MIGRATION_FENCING=off: the stale router's writes land on the old shard after the cutover (the proof the fence
//     is needed)
//   - a crash at every 6b crash point under writes: DONE, nothing lost
//   - a corrupted target row: verification finds it, names it, the migration never cuts over (ABORTED)
//   - moving back (s3 -> s1) after a completed move: works, the old fence is removed
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { MigrationLab, p99, sleep } from '../src/harness.js';

const REPORT = resolve(import.meta.dirname, '../../../docs/generated/migration-cutover.json');
const report: Record<string, unknown> = {};
let lab: MigrationLab;

beforeAll(async () => {
  lab = await MigrationLab.create();
});
afterAll(async () => {
  await lab?.cleanup();
  mkdirSync(dirname(REPORT), { recursive: true });
  writeFileSync(REPORT, `${JSON.stringify({ measured_at: new Date().toISOString(), caveat: 'one machine (all shards, PgBouncer, the migrator and the writers on one host); relative, not capacity', ...report }, null, 2)}\n`);
});
afterEach(async () => {
  await lab.stopProcs();
});

describe('full move', () => {
  it('[G28.full-move] under writes from 3 routers: DONE, zero lost, zero duplicated, source emptied and fenced, freeze recorded', async () => {
    const t = await lab.seedTenant('s2', 3_000);
    const seed = await lab.snapshot('s2', t);
    const routers = [lab.router, await lab.newRouter('r2', 300), await lab.newRouter('r3', 300)];
    const writers = routers.map((router, i) => lab.writer(t, { router, pauseMs: 3, seqBase: (i + 1) * 1_000_000 }));
    const m = await lab.plan(t, 's3');
    const t0 = Date.now();
    await lab.ready(lab.migrator([m.migrationId], { MIGRATION_BATCH: '100', MIGRATION_ROWS_PER_S: '3000' }));
    const done = await lab.waitDone(m.migrationId, 120_000);
    const totalMs = Date.now() - t0;
    await sleep(500);
    await Promise.all(writers.map((w) => w.stop()));
    expect(done.state, done.error ?? '').toBe('DONE');
    const c = await lab.checkMoved(t, seed, 's3', writers.map((w) => w.stats));
    expect(c).toEqual({ lost: 0, duplicated: 0, extra: 0, seedMissing: 0 });
    expect(await lab.counts('s2', t)).toBe(0);
    expect(await lab.fence('s2', t)).toMatchObject({ state: 'moved', moved_to: 's3', migration_id: m.migrationId });
    expect(await lab.placement(t)).toBe('s3');
    expect(writers.every((w) => w.stats.errors === 0), JSON.stringify(writers.map((w) => w.stats.lastError))).toBe(true);
    expect(writers.every((w) => (w.stats.byShard.s3 ?? 0) > 0)).toBe(true); // every router followed the move
    const h = await lab.store.transitions(m.migrationId);
    expect(h.filter((x) => x.fromState !== x.toState).map((x) => x.toState)).toEqual(['PLANNED', 'COPYING', 'DUAL_WRITE', 'VERIFYING', 'CUTOVER', 'CLEANUP', 'DONE']);
    expect(h.some((x) => x.detail.flipped === true)).toBe(true);
    expect(Number(done.progress.freeze_ms)).toBeGreaterThan(0);
    report.full_move = {
      rows: Object.values(seed).reduce((n, r) => n + r.length, 0),
      total_ms: totalMs,
      freeze_ms: done.progress.freeze_ms,
      verify_ms: done.progress.verify_ms,
      writers: writers.map((w) => ({ inserts: w.stats.inserts, by_shard: w.stats.byShard, p99_ms: p99(w.stats.latencies), max_ms: Math.round(Math.max(...w.stats.latencies)) })),
    };
  });
});

describe('fencing', () => {
  it('[G29.stale-router] a stale router keeps writing after the cutover: fenced (EP001), retried on the target, nothing new on the source; a stale read is redirected', async () => {
    const t = await lab.seedTenant('s2', 1_000);
    const seed = await lab.snapshot('s2', t);
    const stale = await lab.newRouter('stale-w', 0);
    const staleReader = await lab.newRouter('stale-r', 0);
    await staleReader.resolve(t); // it caches s2 and never refreshes on its own
    const w = lab.writer(t, { router: stale, pauseMs: 5, seqBase: 5_000_000 });
    const m = await lab.plan(t, 's3');
    // a long safety period: the source keeps its copy, so a write landing there would be visible
    await lab.ready(lab.migrator([m.migrationId], { MIGRATION_SAFETY_PERIOD_MS: '600000' }));
    await lab.waitState(m.migrationId, 'CLEANUP', 90_000);
    const sourceAtCutover = await lab.writerSeqs('s2', t);
    await sleep(1_500); // the stale router writes on
    await w.stop();
    expect(await lab.writerSeqs('s2', t)).toEqual(sourceAtCutover); // nothing landed on the source after the fence
    const target = new Set(await lab.writerSeqs('s3', t));
    expect([...w.stats.live].filter((x) => !target.has(x))).toEqual([]);
    expect(w.stats.byShard.s3 ?? 0).toBeGreaterThan(0);
    expect(w.stats.errors).toBe(0);
    const c = await lab.checkMoved(t, seed, 's3', [w.stats]);
    expect(c.lost + c.seedMissing).toBe(0);
    // the stale reader still maps the tenant to s2: its read is redirected to s3 (the s2 copy is still there, but older)
    const r = await staleReader.read<{ n: string }>(t, "SELECT count(*)::text AS n FROM alert_transitions WHERE tenant_id = $1 AND alert_id = 'w'", [t], { route: 'it.stale_read', class: 'primary' });
    expect(Number(r.rows[0].n)).toBe(target.size);
    expect((await staleReader.resolve(t)).shardId).toBe('s3');
    report.stale_router = { writes: w.stats.inserts, after_cutover_on_target: w.stats.byShard.s3 ?? 0, on_source_after_fence: 0 };
  });

  it('MIGRATION_FENCING=off (experiment): the stale router writes to the old shard after the cutover', async () => {
    const t = await lab.seedTenant('s2', 1_000);
    const stale = await lab.newRouter('stale-off', 0);
    await stale.resolve(t);
    const m = await lab.plan(t, 's3');
    await lab.ready(lab.migrator([m.migrationId], { MIGRATION_FENCING: 'off', MIGRATION_SAFETY_PERIOD_MS: '600000' }));
    await lab.waitState(m.migrationId, 'CLEANUP', 90_000);
    expect(await lab.fence('s2', t)).toBeNull();
    const w = lab.writer(t, { router: stale, pauseMs: 5, seqBase: 6_000_000 });
    await sleep(1_500);
    await w.stop();
    const onSource = await lab.writerSeqs('s2', t);
    const onTarget = new Set(await lab.writerSeqs('s3', t));
    const misrouted = onSource.filter((x) => !onTarget.has(x));
    expect(w.stats.inserts).toBeGreaterThan(0);
    expect(misrouted.length, JSON.stringify(w.stats.byShard)).toBe(w.stats.live.size); // every one of them on the wrong shard
    expect(w.stats.byShard.s2).toBe(w.stats.inserts);
    report.fencing_off = { stale_writes: w.stats.inserts, misrouted_to_old_shard: misrouted.length, note: 'the cleanup would delete them: lost' };
  });
});

describe('crash points', () => {
  it.each([
    ['migrator:mid-verify', '1'],
    ['migrator:after-freeze-before-drain', '1'],
    ['migrator:after-directory-flip-before-moved-fence', '1'],
    ['migrator:mid-cleanup', '2'],
  ])('[G28.crash-cutover] a crash at %s (hit %s) under writes, then a restart: DONE, nothing lost', async (point, nth) => {
    const t = await lab.seedTenant('s2', 1_500);
    const seed = await lab.snapshot('s2', t);
    const w = lab.writer(t, { pauseMs: 3, seqBase: 7_000_000 });
    const m = await lab.plan(t, 's3');
    const crashing = lab.migrator([m.migrationId], { DEBUG_FAULTS: 'true', FAULTS: `${point}@${nth}`, MIGRATION_BATCH: '100' });
    const exit = await Promise.race([crashing.exited, sleep(90_000).then(() => null)]);
    expect(exit?.signal, crashing.log.join('').slice(-2000)).toBe('SIGKILL');
    expect(crashing.log.join('')).toContain(`CRASH_AT=${point}`);
    await sleep(3_200); // its lease expires
    await lab.ready(lab.migrator([m.migrationId]));
    const done = await lab.waitDone(m.migrationId, 120_000);
    await w.stop();
    expect(done.state, done.error ?? '').toBe('DONE');
    expect(await lab.checkMoved(t, seed, 's3', [w.stats])).toEqual({ lost: 0, duplicated: 0, extra: 0, seedMissing: 0 });
    expect(await lab.counts('s2', t)).toBe(0);
    expect(await lab.fence('s2', t)).toMatchObject({ state: 'moved', moved_to: 's3' });
    const h = await lab.store.transitions(m.migrationId);
    expect(h.filter((x) => x.detail.flipped === true)).toHaveLength(1); // one directory flip
    expect(h.filter((x) => x.toState === 'DONE')).toHaveLength(1);
    const points = (report.crash_points ??= {}) as Record<string, unknown>;
    points[point] = { writer_failed: w.stats.errors, writer_inserts: w.stats.inserts, freeze_ms: done.progress.freeze_ms, back_to_dual_write: h.filter((x) => x.fromState === 'CUTOVER' && x.toState === 'DUAL_WRITE').length };
  });
});

describe('verification', () => {
  it('[G28.verify-mismatch] a corrupted target row: found and named, never cut over (ABORTED after the retries), source untouched', async () => {
    const t = await lab.seedTenant('s2', 500);
    const before = await lab.snapshot('s2', t);
    const m = await lab.plan(t, 's3');
    await lab.ready(lab.migrator([m.migrationId], { MIGRATION_HOLD_AT: 'DUAL_WRITE' }));
    await lab.waitCaughtUp(m.migrationId, 60_000);
    await lab.stopProcs();
    await sleep(3_200);
    await lab.pool('s3').query("UPDATE tenants SET name = 'corrupted' WHERE tenant_id = $1", [t]);
    await lab.ready(lab.migrator([m.migrationId], { VERIFY_MAX_RETRIES: '2' }));
    const end = await lab.waitDone(m.migrationId, 90_000);
    expect(end.state).toBe('ABORTED');
    expect(end.error).toContain('tenants');
    expect(end.error).toContain(JSON.stringify([t]));
    const h = await lab.store.transitions(m.migrationId);
    expect(h.some((x) => x.toState === 'CUTOVER')).toBe(false);
    expect(h.filter((x) => x.fromState === 'VERIFYING' && x.toState === 'DUAL_WRITE')).toHaveLength(1);
    expect(h.find((x) => x.toState === 'ABORTING')?.detail).toMatchObject({ reason: 'verification failed', tables: ['tenants'] });
    expect(await lab.placement(t)).toBe('s2');
    expect(await lab.snapshot('s2', t)).toEqual(before);
    expect(await lab.counts('s3', t)).toBe(0);
    expect(await lab.fence('s2', t)).toBeNull();
  });
});

describe('moving back', () => {
  it('[G29.move-back] s1 -> s3, then s3 -> s1: both DONE, the old fence on s1 removed, s3 fenced', async () => {
    const t = await lab.seedTenant('s1', 500);
    const seed = await lab.snapshot('s1', t);
    const m1 = await lab.plan(t, 's3');
    await lab.ready(lab.migrator([m1.migrationId]));
    expect((await lab.waitDone(m1.migrationId, 90_000)).state).toBe('DONE');
    await lab.stopProcs();
    expect(await lab.fence('s1', t)).toMatchObject({ state: 'moved', moved_to: 's3' });
    await lab.router.refresh('manual');
    const w = lab.writer(t, { pauseMs: 5, seqBase: 8_000_000 });
    const m2 = await lab.plan(t, 's1');
    await lab.ready(lab.migrator([m2.migrationId]));
    const back = await lab.waitDone(m2.migrationId, 90_000);
    await w.stop();
    expect(back.state, back.error ?? '').toBe('DONE');
    expect(await lab.placement(t)).toBe('s1');
    expect(await lab.fence('s1', t)).toBeNull();
    expect(await lab.fence('s3', t)).toMatchObject({ state: 'moved', moved_to: 's1', migration_id: m2.migrationId });
    expect(await lab.checkMoved(t, seed, 's1', [w.stats])).toEqual({ lost: 0, duplicated: 0, extra: 0, seedMissing: 0 });
    expect(await lab.counts('s3', t)).toBe(0);
    expect(w.stats.errors).toBe(0);
  });
});
