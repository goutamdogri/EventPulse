// S4-F6 e2e: sink-clickhouse role agg (aggregates.out -> agg_1m / agg_1h / agg_5m_s1m) against real Kafka, the Schema
// Registry and ClickHouse (eventpulse_test). Rows REPLACE by version: retried batches, interleaved and out-of-order
// versions and crashes all end with the highest version per key, never a sum of versions.
import { randomUUID } from 'node:crypto';
import { pointsOf } from '@eventpulse/fault-injector';
import { AggProbe, aggRecord, createTopic, deleteTopic, fullyCommitted, metricValue, produceAggregates, sleep, spawnChSink, waitChSinkReady, waitFor } from './helpers.js';
import type { ChSinkProcess } from './helpers.js';
import type { AggregateRecordV1 } from '../src/agg/decoder.js';

const probe = new AggProbe();
const procs: ChSinkProcess[] = [];
const topics: string[] = [];
const T = Date.parse('2026-11-28T00:00:00Z');
const MIN = 60_000;

async function newTopic(partitions: number) {
  const t = await createTopic(partitions);
  topics.push(t);
  return t;
}

function start(env: Record<string, string>) {
  const p = spawnChSink({ SINK_ROLES: 'agg', DEDUP_POLL_MS: '0', ...env });
  procs.push(p);
  return p;
}

afterEach(async () => {
  for (const p of procs.splice(0)) {
    if (p.proc.exitCode === null && p.proc.signalCode === null) p.proc.kill('SIGKILL');
    await p.exited;
  }
});
afterAll(async () => {
  for (const t of topics) await deleteTopic(t);
  await probe.close();
});

async function setup(partitions = 3) {
  const id = randomUUID().slice(0, 8);
  const topic = await newTopic(partitions);
  const dlq = await newTopic(1);
  return { id, tenant: `aggsink_${id}`, topic, env: { AGG_TOPIC: topic, AGG_GROUP_ID: `agg-e2e-${id}`, DLQ_TOPIC: dlq, CH_FLUSH_INTERVAL_MS: '500' } };
}

/**
 * `keys` windows per table; per key the processor's history v(2) early cnt 1, v(6) early cnt 3, v(7) final cnt 3,
 * plus a STALE lower version produced last (v4, early cnt 2: an older record that arrives late, e.g. from a replay).
 */
function history(tenant: string, keys: number) {
  const recs: AggregateRecordV1[] = [];
  const expected = new Map<string, { cnt: number; version: number; is_final: number }>();
  for (const window of ['1m', '1h', '5m_s1m'] as const) {
    for (let k = 0; k < keys; k++) {
      const start = window === '1h' ? T + k * 60 * MIN : T + k * MIN;
      const o = { window, start, type: k % 2 ? 'view' : 'click', partition: k % 3 };
      recs.push(aggRecord(tenant, { ...o, cnt: 1 }), aggRecord(tenant, { ...o, cnt: 3 }), aggRecord(tenant, { ...o, cnt: 3, isFinal: true }), aggRecord(tenant, { ...o, cnt: 2 }));
      expected.set(`${window}|${o.type}|${start}|${o.partition}`, { cnt: 3, version: 7, is_final: 1 });
    }
  }
  return { recs, expected };
}

const TABLES = { '1m': 'agg_1m', '1h': 'agg_1h', '5m_s1m': 'agg_5m_s1m' } as const;

async function finalRows(tenant: string) {
  const out = new Map<string, { cnt: number; version: number; is_final: number }>();
  for (const [w, t] of Object.entries(TABLES)) {
    for (const r of await probe.rows(tenant, t)) out.set(`${w}|${r.type}|${Date.parse(`${r.window_start.replace(' ', 'T')}Z`)}|${r.src_partition}`, { cnt: r.cnt, version: r.version, is_final: r.is_final });
  }
  return out;
}

describe('agg sink (replace by version)', () => {
  it('[G16.highest-version] interleaved and out-of-order versions for many keys in three tables: the highest version wins with FINAL before any merge, and plainly after OPTIMIZE FINAL', async () => {
    const t = await setup();
    const { recs, expected } = history(t.tenant, 200);
    // Interleave keys: round-robin over the keys' histories, so a batch holds versions of many keys.
    const byKey = new Map<string, AggregateRecordV1[]>();
    for (const r of recs) byKey.set(`${r.window}|${r.window_start}|${r.type}`, [...(byKey.get(`${r.window}|${r.window_start}|${r.type}`) ?? []), r]);
    const interleaved: AggregateRecordV1[] = [];
    for (let i = 0; i < 4; i++) for (const h of byKey.values()) interleaved.push(h[i]);
    await produceAggregates(t.topic, interleaved);

    const sink = start({ ...t.env, CH_BATCH_MAX_ROWS: '250' });
    await waitChSinkReady(sink);
    await waitFor(async () => fullyCommitted(t.env.AGG_GROUP_ID, t.topic), 60_000, 'agg topic drained');

    expect(await finalRows(t.tenant)).toEqual(expected);
    const stored = (await Promise.all(Object.values(TABLES).map((tb) => probe.count(t.tenant, tb)))).reduce((a, b) => a + b, 0);
    expect(stored).toBeGreaterThan(expected.size); // versions not merged yet: FINAL is what makes the read correct
    for (const tb of Object.values(TABLES)) await probe.optimize(tb);
    const plain = new Map<string, number>();
    for (const [w, tb] of Object.entries(TABLES)) for (const r of await probe.rows(t.tenant, tb, false)) plain.set(`${w}|${r.type}|${r.window_start}|${r.src_partition}`, r.version);
    expect(plain.size).toBe(expected.size); // one row per key after the merge
    expect(new Set(plain.values())).toEqual(new Set([7]));

    const m = await sink.metrics();
    expect(metricValue(m, 'ep_ch_sink_agg_rows_by_kind_total', { kind: 'final' })).toBe(expected.size);
    expect(metricValue(m, 'ep_ch_sink_agg_rows_by_kind_total', { kind: 'early' })).toBe(expected.size * 3);
    expect(metricValue(m, 'ep_ch_sink_agg_visibility_lag_seconds_count')).toBe(recs.length);
  });

  it('[G16.retried-batch] retried identical batches (a second group re-reading the same records): every insert is dropped by its token, 0 rows written', async () => {
    const t = await setup(3);
    const { recs, expected } = history(t.tenant, 150); // 1800 records
    await produceAggregates(t.topic, recs);
    const env = { ...t.env, CH_BATCH_MAX_ROWS: '100', CH_FLUSH_INTERVAL_MS: '3000', DEDUP_POLL_MS: '500' };
    const first = start(env);
    await waitFor(async () => fullyCommitted(env.AGG_GROUP_ID, t.topic), 60_000, 'first pass');
    await first.stop();
    const counts = await Promise.all(Object.values(TABLES).map((tb) => probe.count(t.tenant, tb)));

    const again = start({ ...env, AGG_GROUP_ID: `${env.AGG_GROUP_ID}-again` }); // same records, same batch cuts, same tokens
    await waitFor(async () => fullyCommitted(`${env.AGG_GROUP_ID}-again`, t.topic), 60_000, 'second pass');
    await sleep(2_500); // query_log flush
    await waitFor(async () => (await (await fetch(`http://localhost:${again.port}/debug/stats?fresh=1`)).json()).agg.dedup.rows === recs.length, 20_000, 'every re-insert seen as a dedup hit');
    expect(await Promise.all(Object.values(TABLES).map((tb) => probe.count(t.tenant, tb)))).toEqual(counts);
    expect(await finalRows(t.tenant)).toEqual(expected);
  });

  describe('crash at every agg-sink point, restart: the highest version of every key, nothing lost', () => {
    it('every agg-sink crash point is covered here', () => {
      expect(pointsOf('agg-sink').map((p) => p.name)).toEqual(['agg-sink:after-insert-before-commit', 'agg-sink:after-commit']);
    });

    it.each(pointsOf('agg-sink').map((p) => p.name))('[G16.agg-sink-crash] %s', async (point) => {
      const t = await setup(3);
      const { recs, expected } = history(t.tenant, 300);
      await produceAggregates(t.topic, recs);
      const env = { ...t.env, CH_BATCH_MAX_ROWS: '200', CONSUMER_SESSION_TIMEOUT_MS: '10000' };
      const crashing = start({ ...env, DEBUG_FAULTS: 'true', FAULTS: `${point}@4` });
      const exit = await Promise.race([crashing.exited, sleep(60_000).then(() => null)]);
      expect(exit?.signal, crashing.log.join('').slice(-2000)).toBe('SIGKILL');
      expect(crashing.log.join('')).toContain(`CRASH_AT=${point}`);
      start(env);
      await waitFor(async () => fullyCommitted(env.AGG_GROUP_ID, t.topic), 90_000, `${point}: recovery`);
      expect(await finalRows(t.tenant)).toEqual(expected);
    });
  });

  it('a record whose window has no table is dead-lettered; the rest is stored', async () => {
    const t = await setup(1);
    const good = aggRecord(t.tenant, { start: T, cnt: 5, isFinal: true });
    const bad = { ...aggRecord(t.tenant, { start: T, cnt: 1 }), window: '15m' };
    await produceAggregates(t.topic, [bad, good]);
    const sink = start(t.env);
    await waitFor(async () => fullyCommitted(t.env.AGG_GROUP_ID, t.topic), 60_000, 'drained');
    expect((await probe.rows(t.tenant)).map((r) => [r.cnt, r.version])).toEqual([[5, 11]]);
    expect(metricValue(await sink.metrics(), 'ep_ch_sink_dlq_total', { role: 'agg', reason: 'unknown_window' })).toBe(1);
  });
});
