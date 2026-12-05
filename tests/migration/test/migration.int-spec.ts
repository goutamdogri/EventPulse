// Stage 6 (step 6a, S6-F6; held at DUAL_WRITE with MIGRATION_HOLD_AT): moving a tenant between shards online, through services/tenant-migrator, against the test
// shards (through PgBouncer) and directory_test.
//
//   - copy correctness: every tenant table, row by row, target = source
//   - writes during COPYING and DUAL_WRITE (a writer through the router): after the catch-up, target = source;
//     neighbour tenants on the same shards keep working (their write p99 recorded, not asserted)
//   - MIGRATION_CAPTURE=off: writes made during the copy are MISSING on the target (the proof capture is needed)
//   - a crash at every 6a crash point, then a restart: the same result
//   - lease takeover: one migrator paused past its lease, another takes over; the paused one cannot transition after
//     it resumes (no double transition)
//   - abort from COPYING and from DUAL_WRITE: target clean, source untouched, capture stopped, changelog cleared
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { MigrationLab, p99, sleep } from '../src/harness.js';

// these tests stop at DUAL_WRITE (step 6a's end): the 6b flow (verify, cutover, cleanup) is tests/migration/test/cutover.int-spec.ts
const HOLD = { MIGRATION_HOLD_AT: 'DUAL_WRITE' };

const REPORT = resolve(import.meta.dirname, '../../../docs/generated/migration.json');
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

describe('copy', () => {
  it('[G28.copy] a tenant with rows in every tenant table: target identical, row by row; PLANNED -> COPYING -> DUAL_WRITE recorded', async () => {
    const t = await lab.seedTenant('s2', 1_500);
    const before = await lab.snapshot('s2', t);
    expect(Object.values(before).every((rows) => rows.length > 0)).toBe(true); // every table has rows
    const m = await lab.plan(t, 's3');
    const t0 = Date.now();
    await lab.ready(lab.migrator([m.migrationId], HOLD));
    const done = await lab.waitCaughtUp(m.migrationId);
    report.copy = { rows: Object.values(before).reduce((n, r) => n + r.length, 0), ms_to_caught_up: Date.now() - t0, rows_copied: done.progress.rows_copied };
    const diff = MigrationLab.diff(before, await lab.snapshot('s3', t));
    expect(diff).toEqual({ missing: 0, extra: 0, byTable: {} });
    expect(await lab.snapshot('s2', t)).toEqual(before); // the source is untouched (still authoritative)
    const h = await lab.store.transitions(m.migrationId);
    expect(h.map((x) => [x.fromState, x.toState])).toEqual([[null, 'PLANNED'], ['PLANNED', 'COPYING'], ['COPYING', 'DUAL_WRITE']]);
    expect(h.slice(1).every((x) => x.operator.startsWith('tenant-migrator') && x.leaseToken >= 1)).toBe(true);
    expect(await lab.captured('s2', t)).toBe(true); // capture runs until the cutover (step 6b)
    await lab.stopProcs();
  });
});

describe('writes during the migration', () => {
  it('[G28.writes-during] a writer during COPYING and DUAL_WRITE: after the catch-up, target = source; neighbours keep writing', async () => {
    const t = await lab.seedTenant('s2', 3_000);
    const n2 = await lab.seedTenant('s2', 10, 'nb');
    const n3 = await lab.seedTenant('s3', 10, 'nb');
    const neighbours = [lab.writer(n2, { pauseMs: 5 }), lab.writer(n3, { pauseMs: 5 })];
    await sleep(1_000);
    const baseline = neighbours.map((w) => p99(w.stats.latencies));
    const w = lab.writer(t, { pauseMs: 2 });
    const m = await lab.plan(t, 's3');
    // a slow copy (100 rows per batch, 1500 rows/s): the writer has time to change things behind the snapshot
    await lab.ready(lab.migrator([m.migrationId], { ...HOLD, MIGRATION_BATCH: '100', MIGRATION_ROWS_PER_S: '1500' }));
    await lab.waitState(m.migrationId, 'DUAL_WRITE', 60_000);
    const atDualWrite = { ...w.stats };
    await sleep(2_000); // writes during DUAL_WRITE too
    await w.stop();
    const stoppedAt = new Date().toISOString();
    await lab.waitCaughtUp(m.migrationId, 60_000, stoppedAt);
    const during = neighbours.map((x) => p99(x.stats.latencies));
    await Promise.all(neighbours.map((x) => x.stop()));
    const diff = MigrationLab.diff(await lab.snapshot('s2', t), await lab.snapshot('s3', t));
    expect(w.stats.errors).toBe(0);
    expect(atDualWrite.inserts).toBeGreaterThan(20); // it really wrote during the copy
    expect(diff).toEqual({ missing: 0, extra: 0, byTable: {} });
    expect(neighbours.every((x) => x.stats.errors === 0)).toBe(true);
    report.writes_during_migration = { writer: { inserts: w.stats.inserts, updates: w.stats.updates, deletes: w.stats.deletes, during_copy_inserts: atDualWrite.inserts, p99_ms: p99(w.stats.latencies) }, neighbours_write_p99_ms: { before: baseline, during } };
    await lab.stopProcs();
  });

  it('MIGRATION_CAPTURE=off (experiment): writes made during the copy are LOST on the target', async () => {
    const t = await lab.seedTenant('s2', 3_000);
    const w = lab.writer(t, { pauseMs: 2 });
    const m = await lab.plan(t, 's3');
    await lab.ready(lab.migrator([m.migrationId], { ...HOLD, MIGRATION_CAPTURE: 'off', MIGRATION_BATCH: '100', MIGRATION_ROWS_PER_S: '1500' }));
    await lab.waitState(m.migrationId, 'DUAL_WRITE', 60_000);
    await w.stop();
    await lab.waitCaughtUp(m.migrationId, 60_000);
    const diff = MigrationLab.diff(await lab.snapshot('s2', t), await lab.snapshot('s3', t));
    expect(w.stats.errors).toBe(0);
    expect(await lab.captured('s2', t)).toBe(false);
    expect(diff.missing, JSON.stringify({ writer: w.stats.inserts, errors: w.stats.errors, last: w.stats.lastError, diff })).toBeGreaterThan(0); // the proof: without capture the catch-up has nothing to replay
    report.capture_off = { writer_inserts: w.stats.inserts, missing_on_target: diff.missing, extra_on_target: diff.extra, by_table: diff.byTable };
    await lab.stopProcs();
  });
});

describe('crash points', () => {
  it.each([
    ['migrator:after-capture-before-state', '1'],
    ['migrator:mid-copy-batch', '3'],
    ['migrator:mid-catchup', '2'],
  ])('[G28.crash-copy] a crash at %s (hit %s) under writes, then a restart: target = source', async (point, nth) => {
    const t = await lab.seedTenant('s2', 1_500);
    const w = lab.writer(t, { pauseMs: 3 });
    const m = await lab.plan(t, 's3');
    const crashing = lab.migrator([m.migrationId], { ...HOLD, DEBUG_FAULTS: 'true', FAULTS: `${point}@${nth}`, MIGRATION_BATCH: '100', MIGRATION_ROWS_PER_S: '3000' });
    const exit = await Promise.race([crashing.exited, sleep(60_000).then(() => null)]);
    expect(exit?.signal, crashing.log.join('').slice(-2000)).toBe('SIGKILL');
    expect(crashing.log.join('')).toContain(`CRASH_AT=${point}`);
    await sleep(3_200); // its lease expires
    await lab.ready(lab.migrator([m.migrationId], HOLD));
    await lab.waitState(m.migrationId, 'DUAL_WRITE', 60_000);
    await sleep(1_000);
    await w.stop();
    await lab.waitCaughtUp(m.migrationId, 60_000, new Date().toISOString());
    const diff = MigrationLab.diff(await lab.snapshot('s2', t), await lab.snapshot('s3', t));
    expect(diff).toEqual({ missing: 0, extra: 0, byTable: {} });
    const h = await lab.store.transitions(m.migrationId);
    for (const s of ['COPYING', 'DUAL_WRITE']) expect(h.filter((x) => x.toState === s)).toHaveLength(1);
    await lab.stopProcs();
  });
});

describe('leases', () => {
  it('[G28.lease-takeover] a migrator paused past its lease: another takes over; the paused one cannot transition when it resumes', async () => {
    const t = await lab.seedTenant('s2', 3_000);
    const m = await lab.plan(t, 's3');
    const a = await lab.ready(lab.migrator([m.migrationId], { ...HOLD, MIGRATOR_ID: 'migrator-a', MIGRATION_LEASE_MS: '1500', MIGRATION_BATCH: '100', MIGRATION_ROWS_PER_S: '800' }));
    await lab.waitState(m.migrationId, 'COPYING', 30_000);
    a.proc.kill('SIGSTOP'); // paused mid-copy, holding its lease
    try {
      const b = await lab.ready(lab.migrator([m.migrationId], { ...HOLD, MIGRATOR_ID: 'migrator-b', MIGRATION_LEASE_MS: '1500', MIGRATION_BATCH: '100', MIGRATION_ROWS_PER_S: '800' }));
      await lab.waitFor(m.migrationId, (x) => x.leaseOwner === 'migrator-b', 30_000, 'b took over');
      expect(b.alive()).toBe(true);
    } finally {
      a.proc.kill('SIGCONT'); // a wakes up with its old token
    }
    await lab.waitCaughtUp(m.migrationId, 90_000);
    await sleep(1_500);
    const h = await lab.store.transitions(m.migrationId);
    expect(h.filter((x) => x.toState === 'DUAL_WRITE').map((x) => x.operator)).toEqual(['migrator-b']);
    expect(h.filter((x) => x.toState === 'COPYING')).toHaveLength(1);
    expect(a.log.join('')).toMatch(/lease lost/);
    expect(MigrationLab.diff(await lab.snapshot('s2', t), await lab.snapshot('s3', t)).missing).toBe(0);
    await lab.stopProcs();
  });
});

describe('abort', () => {
  it.each(['COPYING', 'DUAL_WRITE'] as const)('[G28.abort] abort during %s: target clean, source untouched, capture and changelog cleared', async (state) => {
    const t = await lab.seedTenant('s2', 3_000);
    const before = await lab.snapshot('s2', t);
    const m = await lab.plan(t, 's3');
    await lab.ready(lab.migrator([m.migrationId], { ...HOLD, MIGRATION_BATCH: '100', MIGRATION_ROWS_PER_S: state === 'COPYING' ? '500' : '0' }));
    await lab.waitState(m.migrationId, state, 60_000);
    if (state === 'COPYING') await lab.waitFor(m.migrationId, (x) => Object.keys(x.progress.tables ?? {}).length > 0, 30_000, 'some rows copied');
    expect((await lab.store.abort(m.migrationId, 'it-operator', 'test abort')).state).toBe('ABORTING');
    await lab.waitState(m.migrationId, 'ABORTED', 60_000);
    expect(await lab.counts('s3', t)).toBe(0);
    expect(await lab.snapshot('s2', t)).toEqual(before);
    expect(await lab.captured('s2', t)).toBe(false);
    expect(await lab.changelogCount('s2', t)).toBe(0);
    const h = await lab.store.transitions(m.migrationId);
    expect(h.find((x) => x.toState === 'ABORTING')).toMatchObject({ operator: 'it-operator', detail: { reason: 'test abort', takeover: true } });
    expect(h.at(-1)?.toState).toBe('ABORTED');
    await lab.stopProcs();
  });
});
