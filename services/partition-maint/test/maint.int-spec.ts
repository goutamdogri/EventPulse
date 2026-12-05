// Stage 6 (step 3b, S6-F1): TableMaintainer against the TEST database (through PgBouncer), on throw-away partitioned
// tables (pmt_<random>, dropped in afterEach) with an injected clock. The real tables of step 3a are never touched.

import { randomBytes } from 'node:crypto';
import pg from 'pg';
import { createPool } from '@eventpulse/pg';
import { TableMaintainer } from '../src/maint.js';
import type { TableSpec } from '../src/specs.js';

const user = process.env.POSTGRES_USER;
const pass = process.env.POSTGRES_PASSWORD;
if (!user || !pass) throw new Error('POSTGRES_USER / POSTGRES_PASSWORD missing (infra/compose/.env)');
const URL_TEST = `postgres://${encodeURIComponent(user)}:${encodeURIComponent(pass)}@localhost:6432/eventpulse_test`;

const T = (s: string) => Date.parse(s);
const DAY = 86_400_000;
let pool: pg.Pool;
let table: string;

const spec = (o: Partial<TableSpec> = {}): TableSpec => ({ table, key: 'at', granularity: 'month', premake: 3, retentionDays: 90, safety: 'none', roles: ['shard'], ...o });
const maint = (now: string, o: Partial<TableSpec> = {}, lockTimeoutMs = 1_000) => new TableMaintainer(pool, spec(o), { now: () => T(now), lockTimeoutMs });

async function q<T = any>(sql: string, params: unknown[] = []): Promise<T[]> {
  return (await pool.query(sql, params)).rows as T[];
}
const partitions = async () => (await q<{ name: string }>(`SELECT c.relname AS name FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid WHERE i.inhparent = $1::regclass ORDER BY 1`, [table])).map((r) => r.name);
const count = async () => Number((await q(`SELECT count(*) AS n FROM ${table}`))[0].n);

/** A partitioned table like the real ones, with monthly partitions for [from, to) and one row in each. */
async function setup(from: string, to: string) {
  await q(`CREATE TABLE ${table} (id bigserial, at timestamptz NOT NULL, published_at timestamptz, replayed_at timestamptz, PRIMARY KEY (id, at)) PARTITION BY RANGE (at)`);
  await q(`CREATE TABLE ${table}_default PARTITION OF ${table} DEFAULT`);
  for (let lo = T(from); lo < T(to); ) {
    const d = new Date(lo);
    const hi = Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + 1, 1);
    await q(`SELECT ep_ensure_partition_for($1, 'month', $2)`, [table, new Date(lo)]);
    await q(`INSERT INTO ${table} (at, published_at, replayed_at) VALUES ($1, now(), now())`, [new Date(lo + 10 * DAY)]);
    lo = hi;
  }
}

beforeAll(() => {
  pool = createPool({ url: URL_TEST, name: 'partition-maint-test', max: 4 });
});
afterAll(() => pool.end());
beforeEach(() => {
  table = `pmt_${randomBytes(4).toString('hex')}`;
});
afterEach(async () => {
  await q(`DROP TABLE IF EXISTS ${table} CASCADE`);
  for (const r of await q<{ relname: string }>(`SELECT relname FROM pg_class WHERE relname LIKE $1 AND relkind = 'r'`, [`${table}%`])) await q(`DROP TABLE IF EXISTS ${r.relname}`);
});

describe('partition-maint (S6-F1)', () => {
  it('creates the partitions ahead (now .. now + premake periods), idempotently; coverage is contiguous from now', async () => {
    await setup('2026-12-01', '2026-12-01'); // only DEFAULT
    const r1 = await maint('2026-12-15T10:00:00Z').run();
    expect(r1.created).toEqual([`${table}_p202612`, `${table}_p202701`, `${table}_p202702`, `${table}_p202703`]);
    expect(r1.coveredUntil).toBe(T('2027-04-01T00:00:00Z'));
    const r2 = await maint('2026-12-15T10:00:00Z').run();
    expect(r2.created).toEqual([]);
    expect(r2.ok).toBe(true);
    // a new month: one more
    expect((await maint('2027-01-02T00:00:00Z').run()).created).toEqual([`${table}_p202704`]);
  });

  it('retention drops exactly the partitions whose newest possible row is older than retentionDays; the rest keep their rows', async () => {
    await setup('2026-01-01', '2027-01-01'); // 12 months, one row each
    const before = await count();
    const r = await maint('2026-12-15T00:00:00Z', { retentionDays: 90 }).run();
    // cut-off 2026-09-16: partitions ending on or before it (Jan .. Aug)
    expect(r.dropped.sort()).toEqual(['01', '02', '03', '04', '05', '06', '07', '08'].map((m) => `${table}_p2026${m}`));
    expect(await count()).toBe(before - 8);
    expect(await partitions()).toContain(`${table}_p202609`);
    expect(r.skipped).toEqual([]);
  });

  it('outbox safety: a partition with an unpublished row is kept (counted), the others go', async () => {
    await setup('2026-01-01', '2026-04-01');
    await q(`INSERT INTO ${table} (at) VALUES ('2026-02-20T00:00:00Z')`); // published_at NULL in February
    const r = await maint('2026-12-15T00:00:00Z', { safety: 'outbox_unpublished', retentionDays: 7 }).run();
    expect(r.dropped.sort()).toEqual([`${table}_p202601`, `${table}_p202603`]);
    expect(r.skipped).toEqual([{ partition: `${table}_p202602`, reason: 'unpublished_rows' }]);
    await q(`UPDATE ${table} SET published_at = now() WHERE published_at IS NULL`);
    expect((await maint('2026-12-15T00:00:00Z', { safety: 'outbox_unpublished', retentionDays: 7 }).run()).dropped).toEqual([`${table}_p202602`]);
  });

  it('dlq safety: unreplayed dead letters keep a partition until the hard limit', async () => {
    await setup('2026-01-01', '2026-02-01');
    await q(`INSERT INTO ${table} (at) VALUES ('2026-01-20T00:00:00Z')`); // replayed_at NULL
    const keep = await maint('2026-06-01T00:00:00Z', { safety: 'dlq_unreplayed', retentionDays: 90, hardRetentionDays: 365 }).run();
    expect(keep.skipped).toEqual([{ partition: `${table}_p202601`, reason: 'unreplayed_dead_letters' }]);
    const gone = await maint('2027-03-01T00:00:00Z', { safety: 'dlq_unreplayed', retentionDays: 90, hardRetentionDays: 365 }).run();
    expect(gone.dropped).toContain(`${table}_p202601`);
  });

  it('the job was down when a period started: rows landed in DEFAULT; the next pass moves them into their own partition, none lost', async () => {
    await setup('2026-10-01', '2026-12-01'); // Oct, Nov only: December has no partition
    for (let i = 0; i < 50; i++) await q(`INSERT INTO ${table} (at) VALUES ($1)`, [new Date(T('2026-12-03T00:00:00Z') + i * 3_600_000)]);
    await q(`INSERT INTO ${table} (at) VALUES ('2027-01-05T00:00:00Z')`); // and one in January
    expect(Number((await q(`SELECT count(*) AS n FROM ${table}_default`))[0].n)).toBe(51);
    const before = await count();
    const r = await maint('2027-01-06T00:00:00Z').run();
    expect(r.split).toEqual([{ partition: `${table}_p202612`, rows: 50 }, { partition: `${table}_p202701`, rows: 1 }]);
    expect(r.defaultRows).toBe(0);
    expect(await count()).toBe(before);
    expect(Number((await q(`SELECT count(*) AS n FROM ${table}_p202612`))[0].n)).toBe(50);
    expect(await partitions()).toContain(`${table}_default`); // re-attached
  });

  it('a leftover detached partition (a crash between DETACH and DROP) is dropped once expired; a fresh one is left alone', async () => {
    await setup('2026-01-01', '2026-03-01');
    await q(`ALTER TABLE ${table} DETACH PARTITION ${table}_p202601`);
    await q(`CREATE TABLE ${table}_p202612 (LIKE ${table})`); // detached and not expired
    const r = await maint('2026-12-15T00:00:00Z', { retentionDays: 90 }).run();
    expect(r.dropped.sort()).toEqual([`${table}_p202601`, `${table}_p202602`]);
    expect(r.skipped).toEqual(expect.arrayContaining([{ partition: `${table}_p202612`, reason: 'detached_table_in_the_way' }, { partition: `${table}_p202612`, reason: 'detached_not_expired' }]));
    expect((await q(`SELECT to_regclass($1) IS NULL AS gone`, [`${table}_p202601`]))[0].gone).toBe(true);
  });

  it('DDL waiting for a lock gives up after lock_timeout, so a writer queued behind it waits at most about that long', async () => {
    await setup('2026-01-01', '2026-03-01');
    const reader = await pool.connect();
    const writer = createPool({ url: URL_TEST, name: 'pmt-writer', max: 1 });
    try {
      await reader.query('BEGIN');
      await reader.query(`SELECT count(*) FROM ${table}`); // ACCESS SHARE on the parent until COMMIT
      const m = maint('2026-12-15T00:00:00Z', { retentionDays: 90 }, 1_000);
      const t0 = Date.now();
      const run = m.run();
      await new Promise((r) => setTimeout(r, 200)); // the DETACH is now queued behind the reader
      const w0 = Date.now();
      await writer.query(`INSERT INTO ${table} (at) VALUES ('2026-02-10T00:00:00Z')`); // queued behind the DETACH
      const writerWaitMs = Date.now() - w0;
      const r = await run;
      console.log(`[lock_timeout] maintainer gave up after ~${Date.now() - t0} ms, the writer waited ${writerWaitMs} ms`);
      expect(writerWaitMs).toBeLessThan(1_000 + 600);
      expect(r.ok).toBe(false);
      expect(r.errors.join(' ')).toMatch(/lock timeout/);
      expect(r.dropped).toEqual([]);
    } finally {
      await reader.query('COMMIT');
      reader.release();
      await writer.end();
    }
    expect((await maint('2026-12-15T00:00:00Z', { retentionDays: 90 }).run()).dropped.sort()).toEqual([`${table}_p202601`, `${table}_p202602`]);
  });

  it('two instances at once: one does the work, the other skips the table (advisory lock)', async () => {
    await setup('2026-12-01', '2026-12-01');
    const [a, b] = await Promise.all([maint('2026-12-15T00:00:00Z').run(), maint('2026-12-15T00:00:00Z').run()]);
    const created = [...a.created, ...b.created].sort();
    expect(created).toEqual([`${table}_p202612`, `${table}_p202701`, `${table}_p202702`, `${table}_p202703`]); // each exactly once
    expect(a.errors.concat(b.errors).filter((e) => !/already exists/.test(e))).toEqual([]);
  });

  it('retention by DROP vs by DELETE on the same rows (timing logged)', async () => {
    await setup('2026-01-01', '2026-01-01');
    await q(`SELECT ep_ensure_partition_for($1, 'month', '2026-01-15')`, [table]);
    await q(`SELECT ep_ensure_partition_for($1, 'month', '2026-02-15')`, [table]);
    await q(`INSERT INTO ${table} (at, published_at) SELECT '2026-01-01'::timestamptz + (g * interval '10 seconds'), now() FROM generate_series(1, 200000) g`);
    await q(`INSERT INTO ${table} (at, published_at) SELECT '2026-02-01'::timestamptz + (g * interval '10 seconds'), now() FROM generate_series(1, 200000) g`);
    const d0 = Date.now();
    await q(`DELETE FROM ${table} WHERE at >= '2026-02-01' AND at < '2026-03-01'`);
    const deleteMs = Date.now() - d0;
    const r0 = Date.now();
    const r = await maint('2026-12-15T00:00:00Z', { retentionDays: 90 }).run();
    const dropMs = Date.now() - r0;
    console.log(`[retention] DELETE of 200000 rows: ${deleteMs} ms (dead tuples left for vacuum); DETACH + DROP of a 200000-row partition (whole pass): ${dropMs} ms`);
    expect(r.dropped).toContain(`${table}_p202601`);
    expect(dropMs).toBeLessThan(1_000);
  });
});
