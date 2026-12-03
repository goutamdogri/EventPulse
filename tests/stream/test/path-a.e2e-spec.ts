// S4-F7 e2e: Path A (ClickHouse materialized views) against the SQL reference over events_raw FINAL.
// Rows are inserted into events_raw exactly like the raw sink does (Ch.insertBatch, one dedup token per batch), each
// test with its own tenant, so the tests share the test database without interfering.
import { execFile } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { resolve } from 'node:path';
import { promisify } from 'node:util';
import { applyMigrations, Ch, loadChConfig, loadMigrations } from '@eventpulse/clickhouse';
import { backfillPathA, compareAggs, fetchAggregates, fetchTopTypes } from '@eventpulse/agg-queries';
import type { AggRow } from '@eventpulse/agg-queries';
import { WINDOW_NAMES } from '@eventpulse/windowing';
import { eventAt, generateEvents, toRawRow } from '../src/fixtures.js';
import type { FixtureEvent } from '../src/fixtures.js';

const REPO = resolve(import.meta.dirname, '../../..');
const ch = new Ch(loadChConfig(process.env, 'stream-tests'));
const tenantId = (tag: string) => `patha_${tag}_${randomUUID().slice(0, 8)}`;

afterAll(() => ch.close());

/** Insert like the raw sink: batches of `batch` rows, each with its own token (unless token = null). */
async function insert(events: FixtureEvent[], opts: { batch?: number; token?: string | null } = {}) {
  const batch = opts.batch ?? 500;
  for (let i = 0; i < events.length; i += batch) {
    const rows = events.slice(i, i + batch).map((e, j) => toRawRow(e, i + j));
    const token = opts.token === null ? undefined : `${opts.token ?? `t-${randomUUID()}`}:${i}`;
    await ch.insertBatch('events_raw', rows, { dedupToken: token });
  }
}

const range = { from: '2026-11-27T22:00:00Z', to: '2026-11-28T02:00:00Z' };
const both = async (tenant: string, window: string, r = range) => {
  const q = { tenant, window, ...r };
  return { ref: await fetchAggregates(ch, 'reference', q), a: await fetchAggregates(ch, 'path-a', q) };
};
const at = (rows: AggRow[], type: string, iso: string) => rows.find((x) => x.type === type && x.windowStart === new Date(iso).toISOString());

describe('Path A vs the SQL reference', () => {
  it('a seeded fixture across midnight: 1m, 1h and 5m sliding match exactly (tolerance 0)', async () => {
    const tenant = tenantId('golden');
    const events = generateEvents({ tenant, n: 3000, seed: 42 });
    await insert(events);
    for (const w of WINDOW_NAMES) {
      const { ref, a } = await both(tenant, w);
      const res = compareAggs(ref, a, { tolerance: 0 });
      expect(res.diffs, `window ${w}`).toEqual([]);
      expect(ref.length, `window ${w} has windows`).toBeGreaterThan(0);
    }
    // Every event in exactly one 1m and one 1h window, and in 5 sliding windows (none of them cut by the range).
    const total = (rows: AggRow[]) => rows.reduce((s, r) => s + r.cnt, 0);
    expect(total((await both(tenant, '1m')).ref)).toBe(3000);
    expect(total((await both(tenant, '1h')).a)).toBe(3000);
    const sliding = await both(tenant, '5m_s1m', { from: '2026-11-27T22:56:00Z', to: '2026-11-28T02:00:00Z' });
    expect(total(sliding.a)).toBe(5 * 3000);
    // The sum is exact: the fixture values are multiples of 0.25.
    const expectedSum = events.reduce((s, e) => s + (typeof e.payload.value === 'number' ? e.payload.value : 0), 0);
    expect((await both(tenant, '1h')).a.reduce((s, r) => s + r.sum, 0)).toBe(expectedSum);
  });

  it('window boundaries: :59.999 vs :00.000, across the hour and UTC midnight, in both paths', async () => {
    const tenant = tenantId('edges');
    const id = () => randomUUID();
    await insert([
      eventAt(tenant, 'x', '2026-11-27T23:58:59.999Z', 1, id()),
      eventAt(tenant, 'x', '2026-11-27T23:59:00.000Z', 2, id()),
      eventAt(tenant, 'x', '2026-11-27T23:59:59.999Z', 3, id()),
      eventAt(tenant, 'x', '2026-11-28T00:00:00.000Z', 4, id()),
    ]);
    const m = await both(tenant, '1m');
    for (const rows of [m.ref, m.a]) {
      expect(at(rows, 'x', '2026-11-27T23:58:00Z')).toMatchObject({ cnt: 1, sum: 1 });
      expect(at(rows, 'x', '2026-11-27T23:59:00Z')).toMatchObject({ cnt: 2, sum: 5, min: 2, max: 3 });
      expect(at(rows, 'x', '2026-11-28T00:00:00Z')).toMatchObject({ cnt: 1, sum: 4 });
    }
    const h = await both(tenant, '1h');
    for (const rows of [h.ref, h.a]) {
      expect(at(rows, 'x', '2026-11-27T23:00:00Z')).toMatchObject({ cnt: 3, sum: 6 });
      expect(at(rows, 'x', '2026-11-28T00:00:00Z')).toMatchObject({ cnt: 1, sum: 4 });
    }
    const s = await both(tenant, '5m');
    expect(compareAggs(s.ref, s.a, { tolerance: 0 }).equal).toBe(true);
    // [23:55, 00:00) holds the three events before midnight; [23:56, 00:01) all four.
    expect(at(s.a, 'x', '2026-11-27T23:55:00Z')).toMatchObject({ cnt: 3 });
    expect(at(s.a, 'x', '2026-11-27T23:56:00Z')).toMatchObject({ cnt: 4, min: 1, max: 4 });
    expect(at(s.a, 'x', '2026-11-28T00:00:00Z')).toMatchObject({ cnt: 1 });
  });

  it('events without a numeric value are counted, but not in sum / min / max (NULL when none has one)', async () => {
    const tenant = tenantId('novalue');
    await insert([eventAt(tenant, 'x', '2026-11-28T00:10:05Z', null, randomUUID()), eventAt(tenant, 'x', '2026-11-28T00:10:06Z', null, randomUUID()), eventAt(tenant, 'y', '2026-11-28T00:10:07Z', 7, randomUUID()), eventAt(tenant, 'y', '2026-11-28T00:10:08Z', null, randomUUID())]);
    const m = await both(tenant, '1m');
    for (const rows of [m.ref, m.a]) {
      expect(at(rows, 'x', '2026-11-28T00:10:00Z')).toMatchObject({ cnt: 2, valueCnt: 0, sum: 0, min: null, max: null });
      expect(at(rows, 'y', '2026-11-28T00:10:00Z')).toMatchObject({ cnt: 2, valueCnt: 1, sum: 7, min: 7, max: 7 });
    }
  });

  it('a late event (occurred an hour before the others, inserted after them) updates its old window: Path A is additive', async () => {
    const tenant = tenantId('late');
    await insert(generateEvents({ tenant, n: 200, seed: 5, fromMs: Date.UTC(2026, 10, 28, 1, 0), toMs: Date.UTC(2026, 10, 28, 1, 30) }));
    const before = await both(tenant, '1h', { from: '2026-11-28T00:00:00Z', to: '2026-11-28T02:00:00Z' });
    expect(at(before.a, 'click', '2026-11-28T00:00:00Z')).toBeUndefined();
    await insert([eventAt(tenant, 'click', '2026-11-28T00:15:00Z', 9, randomUUID())]);
    const after = await both(tenant, '1h', { from: '2026-11-28T00:00:00Z', to: '2026-11-28T02:00:00Z' });
    expect(at(after.a, 'click', '2026-11-28T00:00:00Z')).toMatchObject({ cnt: 1, sum: 9 });
    expect(compareAggs(after.ref, after.a, { tolerance: 0 }).equal).toBe(true); // no watermark, no finality: it just counts
  });

  it('an event RE-SENT in another batch is counted twice by Path A; the reference (FINAL) counts it once (documented weakness)', async () => {
    const tenant = tenantId('dup');
    const events = generateEvents({ tenant, n: 100, seed: 9 });
    await insert(events);
    const dup = events[17];
    await insert([dup]); // a new batch, a new token: a client re-send / DLQ replay reaching events_raw again
    const { ref, a } = await both(tenant, '1m');
    const res = compareAggs(ref, a, { tolerance: 0 });
    const win = new Date(Math.floor(dup.occurredAtMs / 60_000) * 60_000).toISOString();
    expect(res.diffs).toHaveLength(1);
    expect(res.diffs[0]).toMatchObject({ kind: 'value', type: dup.type, windowStart: win });
    expect(res.diffs[0].fields.find((f) => f.field === 'cnt')).toEqual({ field: 'cnt', left: at(ref, dup.type, win)!.cnt, right: at(ref, dup.type, win)!.cnt + 1 });
  });

  it('a batch RETRIED with the same dedup token (the raw sink after a crash) is counted once by Path A too', async () => {
    const tenant = tenantId('retry');
    const events = generateEvents({ tenant, n: 300, seed: 11 });
    // Tokens unique to this run: ClickHouse remembers the last 1000 tokens, so a fixed token reused by a later run of
    // this test would have its NEW rows dropped (the reason the raw sink's tokens carry the Kafka topic id).
    await insert(events, { token: `same-${tenant}` });
    await insert(events, { token: `same-${tenant}` }); // same batches, same tokens: dropped by events_raw AND by the views
    const raw = await ch.query<{ n: string }>('SELECT count() AS n FROM events_raw WHERE tenant_id = {t:String}', { t: tenant });
    expect(Number(raw[0].n)).toBe(300);
    for (const w of ['1m', '1h']) {
      const { ref, a } = await both(tenant, w);
      expect(compareAggs(ref, a, { tolerance: 0 }).diffs, `window ${w}`).toEqual([]);
    }
  });

  it('two different batches that aggregate to identical rows are both counted (view dedup keys on the source insert, not on content)', async () => {
    const tenant = tenantId('lookalike');
    await insert([eventAt(tenant, 'x', '2026-11-28T00:20:10Z', 5, randomUUID())], { token: null });
    await insert([eventAt(tenant, 'x', '2026-11-28T00:20:20Z', 5, randomUUID())], { token: null });
    await insert([eventAt(tenant, 'x', '2026-11-28T00:20:30Z', 5, randomUUID())]);
    await insert([eventAt(tenant, 'x', '2026-11-28T00:20:40Z', 5, randomUUID())]);
    const { ref, a } = await both(tenant, '1m');
    expect(at(a, 'x', '2026-11-28T00:20:00Z')).toMatchObject({ cnt: 4, sum: 20 });
    expect(compareAggs(ref, a, { tolerance: 0 }).equal).toBe(true);
  });

  it('top types: Path A equals the reference', async () => {
    const tenant = tenantId('top');
    await insert(generateEvents({ tenant, n: 500, seed: 13, types: ['a', 'b', 'c', 'd'] }));
    const q = { tenant, from: '2026-11-27T23:00:00Z', to: '2026-11-28T01:00:00Z', limit: 3 };
    const ref = await fetchTopTypes(ch, 'reference', q);
    expect(ref).toHaveLength(3);
    expect(await fetchTopTypes(ch, 'path-a', q)).toEqual(ref);
  });

  it('tenant scoping: another tenant\'s rows never appear', async () => {
    const t1 = tenantId('scope1');
    const t2 = tenantId('scope2');
    await insert([eventAt(t1, 'x', '2026-11-28T00:30:00Z', 1, randomUUID())]);
    await insert([eventAt(t2, 'x', '2026-11-28T00:30:00Z', 100, randomUUID())]);
    const { ref, a } = await both(t1, '1m');
    expect([ref, a].map((rows) => at(rows, 'x', '2026-11-28T00:30:00Z'))).toEqual([expect.objectContaining({ cnt: 1, sum: 1 }), expect.objectContaining({ cnt: 1, sum: 1 })]);
  });
});

describe('tools/agg-compare', () => {
  const run = (args: string[]) =>
    promisify(execFile)(process.execPath, [resolve(REPO, 'tools/agg-compare/src/cli.ts'), ...args], { env: process.env }).then(
      (r) => ({ code: 0, out: r.stdout }),
      (e: any) => ({ code: e.code as number, out: `${e.stdout}${e.stderr}` }),
    );

  it('exit 0 on equal sources, 1 when a window differs (also path-b: these rows never went through the processor), 64 on usage', async () => {
    const tenant = tenantId('cli');
    await insert(generateEvents({ tenant, n: 200, seed: 21 }));
    const base = ['compare', '--tenant', tenant, '--from', range.from, '--to', range.to];
    for (const w of ['1m', '1h', '5m']) expect((await run([...base, '--window', w])).code, `window ${w}`).toBe(0);

    // A difference: one extra state row written straight into the 1m target (as if the view saw an event raw never kept).
    await ch.command(
      `INSERT INTO agg_1m_mv_target SELECT {t:String}, 'click', toDateTime('2026-11-28 00:42:00', 'UTC'), countState(), countIfState(1 = 1), sumIfState(toFloat64(1), 1 = 1), minIfState(toFloat64(1), 1 = 1), maxIfState(toFloat64(1), 1 = 1), maxState(now64(3, 'UTC')) FROM numbers(1)`,
      { t: tenant },
    );
    const diff = await run([...base, '--window', '1m']);
    expect(diff.code).toBe(1);
    expect(diff.out).toMatch(/click @ 2026-11-28T00:42:00.000Z/);
    expect(diff.out).toContain('DIFFERENT');
    const b = await run([...base, '--right', 'path-b']);
    expect(b.code).toBe(1);
    expect(b.out).toMatch(/missing in path-b/);
    expect((await run(['compare-all', '--tenant', tenant, '--from', range.from, '--to', range.to])).code).toBe(1);
    expect((await run(['compare', '--tenant', tenant])).code).toBe(64);
  });
});

describe('Path A backfill', () => {
  it('copies the rows inserted before the views existed, exactly once', async () => {
    const db = `eventpulse_bf_test_${randomUUID().slice(0, 8)}`;
    const admin = new Ch({ ...loadChConfig(process.env, 'stream-tests'), database: 'default' });
    await admin.command(`CREATE DATABASE ${db}`);
    const tmp = new Ch({ ...loadChConfig(process.env, 'stream-tests'), database: db });
    try {
      const all = loadMigrations(resolve(REPO, 'clickhouse/migrations'));
      await applyMigrations(tmp, all.filter((m) => m.version === 1)); // events_raw only: no views yet
      const tenant = tenantId('bf');
      const before = generateEvents({ tenant, n: 400, seed: 31 });
      await tmp.insertBatch('events_raw', before.map((e, i) => toRawRow(e, i)), { dedupToken: 'bf-1' });
      await new Promise((r) => setTimeout(r, 1100)); // view creation must be strictly later than these inserts
      await applyMigrations(tmp, all); // the views appear now and miss the 400 rows
      const after = generateEvents({ tenant, n: 100, seed: 32 });
      await new Promise((r) => setTimeout(r, 1100));
      await tmp.insertBatch('events_raw', after.map((e, i) => toRawRow(e, 400 + i)), { dedupToken: 'bf-2' });

      const q = { tenant, window: '1h', ...range };
      const total = async () => (await fetchAggregates(tmp, 'path-a', q)).reduce((s, r) => s + r.cnt, 0);
      expect(await total()).toBe(100); // only what was inserted after the views

      const res = await backfillPathA(tmp);
      expect(res.map((r) => [r.target, r.rows, r.skipped])).toEqual([['agg_1m_mv_target', 400, undefined], ['agg_1h_mv_target', 400, undefined]]);
      expect(await total()).toBe(500);
      for (const w of WINDOW_NAMES) expect(compareAggs(await fetchAggregates(tmp, 'reference', { ...q, window: w }), await fetchAggregates(tmp, 'path-a', { ...q, window: w }), { tolerance: 0 }).equal, `window ${w}`).toBe(true);

      const again = await backfillPathA(tmp); // a second copy would double every window: refused
      expect(again.every((r) => r.skipped)).toBe(true);
      expect(await total()).toBe(500);
    } finally {
      await tmp.close();
      await admin.command(`DROP DATABASE IF EXISTS ${db} SYNC`);
      await admin.close();
    }
  });
});
