// S4-F1 e2e: sink-clickhouse (role raw) against real Kafka, ClickHouse (eventpulse_test) and Postgres (dlq_meta).
// Each test: its own topic, group and tenant.
import { randomUUID } from 'node:crypto';
import { Pool } from 'pg';
import { CRASH_POINTS, pointsOf } from '@eventpulse/fault-injector';
import { compareAggs, fetchAggregates } from '@eventpulse/agg-queries';
import {
  ChProbe,
  createTopic,
  createTopicNamed,
  deleteTopic,
  fixedEvents,
  fullyCommitted,
  metricValue,
  produceFixed,
  produceRaw,
  readTopic,
  setChProxy,
  sleep,
  spawnChSink,
  waitChSinkReady,
  waitFor,
} from './helpers.js';
import type { ChSinkProcess } from './helpers.js';

const probe = new ChProbe();
const pg = new Pool({ connectionString: process.env.DATABASE_URL, max: 2 });
pg.on('error', () => undefined);
const procs: ChSinkProcess[] = [];
const topics: string[] = [];

function setup(partitions = 3) {
  const id = randomUUID().slice(0, 8);
  return { tenant: `chsink_${id}`, group: `ch-e2e-${id}`, dlqTopic: `ch-e2e-dlq-${id}`, partitions };
}

async function newTopic(partitions: number) {
  const t = await createTopic(partitions);
  topics.push(t);
  return t;
}

function start(env: Record<string, string>) {
  const p = spawnChSink(env);
  procs.push(p);
  return p;
}

afterEach(async () => {
  await setChProxy(true).catch(() => undefined);
  for (const p of procs.splice(0)) {
    if (p.proc.exitCode === null && p.proc.signalCode === null) p.proc.kill('SIGKILL');
    await p.exited;
  }
});

afterAll(async () => {
  for (const t of topics) await deleteTopic(t);
  await probe.close();
  await pg.end();
});

describe('sink-clickhouse raw', () => {
  it('stores every event of events.raw in events_raw, columns mapped (value, has_value, UTC times, source offsets)', async () => {
    const s = setup();
    const topic = await newTopic(s.partitions);
    const dlqTopic = await newTopic(1);
    const events = fixedEvents(10_000, '2026-11-28T10:15:30.250+05:30');
    events[0].payload = { i: 0, note: 'no value field' };
    await produceFixed(topic, s.tenant, events);

    const sink = start({ CONSUMER_TOPIC: topic, CONSUMER_GROUP_ID: s.group, DLQ_TOPIC: dlqTopic, CH_BATCH_MAX_ROWS: '2000', CH_FLUSH_INTERVAL_MS: '500' });
    await waitChSinkReady(sink);
    await waitFor(async () => (await probe.countFinal(s.tenant)) >= events.length && (await fullyCommitted(s.group, topic)), 90_000, 'all rows stored and committed');

    expect(await probe.count(s.tenant)).toBe(events.length); // no duplicate even before a merge
    const rows = await probe.rows(s.tenant);
    const byId = new Map(rows.map((r) => [r.event_id, r]));
    expect(byId.size).toBe(events.length);
    const first = byId.get(events[0].event_id)!;
    expect(first).toMatchObject({ value: 0, has_value: 0, occurred_at: '2026-11-28 04:45:30.250', received_at: '2026-11-28 09:00:00.000', schema_version: 1, source: null });
    const e7 = byId.get(events[7].event_id)!;
    expect([e7.value, e7.has_value, e7.type]).toEqual([7, 1, 'page.view']);
    expect(JSON.parse(e7.payload)).toEqual({ value: 7, i: 7 });
    expect(new Set(rows.map((r) => r.kafka_partition)).size).toBe(s.partitions);

    const st = await sink.stats();
    expect(st.raw.rowsWritten).toBe(events.length);
    const m = await sink.metrics();
    expect(metricValue(m, 'ep_ch_sink_rows_inserted_total', { role: 'raw' })).toBe(events.length);
    expect(metricValue(m, 'ep_ch_sink_flush_reason_total', { role: 'raw', reason: 'rows' })).toBeGreaterThan(0);
  });

  it('flushes a small trickle by time (CH_FLUSH_INTERVAL_MS), not only when a batch is full', async () => {
    const s = setup(1);
    const topic = await newTopic(1);
    const dlqTopic = await newTopic(1);
    const sink = start({ CONSUMER_TOPIC: topic, CONSUMER_GROUP_ID: s.group, DLQ_TOPIC: dlqTopic, CH_BATCH_MAX_ROWS: '10000', CH_FLUSH_INTERVAL_MS: '700' });
    await waitChSinkReady(sink);
    const t0 = Date.now();
    await produceFixed(topic, s.tenant, fixedEvents(5));
    await waitFor(async () => (await probe.countFinal(s.tenant)) === 5, 20_000, '5 rows stored by the time trigger');
    expect(Date.now() - t0).toBeLessThan(10_000);
    expect(metricValue(await sink.metrics(), 'ep_ch_sink_flush_reason_total', { role: 'raw', reason: 'time' })).toBeGreaterThan(0);
  });

  it('a retried batch (error after the insert was acked) is dropped by its dedup token, not stored twice', async () => {
    const s = setup(1);
    const topic = await newTopic(1);
    const dlqTopic = await newTopic(1);
    await produceFixed(topic, s.tenant, fixedEvents(1500));
    const sink = start({
      CONSUMER_TOPIC: topic,
      CONSUMER_GROUP_ID: s.group,
      DLQ_TOPIC: dlqTopic,
      CH_BATCH_MAX_ROWS: '500',
      CH_RETRY_BASE_MS: '200',
      CH_RETRY_MAX_MS: '500',
      DEBUG_FAULTS: 'true',
      FAULT_ERRORS: 'raw-sink:after-insert-before-commit=ECONNRESETx2',
    });
    await waitChSinkReady(sink);
    await waitFor(async () => (await fullyCommitted(s.group, topic)) && (await probe.countFinal(s.tenant)) === 1500, 60_000, 'drained');
    expect(await probe.count(s.tenant)).toBe(1500); // without FINAL: nothing stored twice
    // Two retried batches of 500, both dropped by ClickHouse (read from system.query_log, flushed every 2 s).
    await waitFor(async () => (await (await fetch(`http://localhost:${sink.port}/debug/stats?fresh=1`)).json()).dedup.blocks === 2, 20_000, 'dedup hits in query_log');
    expect((await sink.stats()).dedup.rows).toBe(1000);
    const m = await sink.metrics();
    expect(metricValue(m, 'ep_ch_sink_dedup_token_hits_total', { role: 'raw' })).toBe(2);
    expect(metricValue(m, 'ep_ch_sink_retries_total', { role: 'raw', error: 'ECONNRESET' })).toBe(2);
  });

  it('the same events re-sent in another batch shape: copies until a merge, exact under FINAL and after OPTIMIZE (documented)', async () => {
    const s = setup(1);
    const topic = await newTopic(1);
    const dlqTopic = await newTopic(1);
    const events = fixedEvents(600);
    await produceFixed(topic, s.tenant, events);
    const sink = start({ CONSUMER_TOPIC: topic, CONSUMER_GROUP_ID: s.group, DLQ_TOPIC: dlqTopic, CH_BATCH_MAX_ROWS: '400', CH_FLUSH_INTERVAL_MS: '300' });
    await waitChSinkReady(sink);
    await waitFor(async () => (await fullyCommitted(s.group, topic)) && (await probe.countFinal(s.tenant)) === 600, 60_000, 'first copy');
    await produceFixed(topic, s.tenant, events.slice(100, 400), 70); // a client re-send: new offsets, other batches
    await waitFor(() => fullyCommitted(s.group, topic), 60_000, 'second copy consumed');
    await sleep(500);

    expect(await probe.countFinal(s.tenant)).toBe(600);
    expect(await probe.distinctIds(s.tenant)).toBe(600);
    const raw = await probe.count(s.tenant);
    expect(raw).toBeGreaterThanOrEqual(600);
    expect(raw).toBeLessThanOrEqual(900);
    await probe.optimize();
    expect(await probe.count(s.tenant)).toBe(600);
  });

  it('a poison record goes to the DLQ with a dlq_meta row; the partition keeps flowing', async () => {
    const s = setup(1);
    const topic = await newTopic(1);
    const dlqTopic = await newTopic(1);
    await produceFixed(topic, s.tenant, fixedEvents(50));
    await produceRaw(topic, [{ key: 'poison', value: '{not json' }]);
    await produceFixed(topic, s.tenant, fixedEvents(50));
    const sink = start({ CONSUMER_TOPIC: topic, CONSUMER_GROUP_ID: s.group, DLQ_TOPIC: dlqTopic, CH_FLUSH_INTERVAL_MS: '300' });
    await waitChSinkReady(sink);
    await waitFor(async () => (await fullyCommitted(s.group, topic)) && (await probe.countFinal(s.tenant)) === 100, 60_000, 'good rows stored past the poison');

    const dlq = await readTopic(dlqTopic, 15_000, (r) => r.length >= 1);
    expect(dlq).toHaveLength(1);
    expect(dlq[0].value?.toString()).toBe('{not json');
    expect(dlq[0].headers).toMatchObject({ 'dlq.error_class': 'PERMANENT_PARSE', 'dlq.error_code': 'invalid_json', 'dlq.original_topic': topic, 'dlq.original_offset': '50', 'dlq.consumer_group': s.group });
    const meta = await pg.query('select error_class, error_code, source_offset from dlq_meta where source_topic = $1', [topic]);
    expect(meta.rows).toEqual([{ error_class: 'PERMANENT_PARSE', error_code: 'invalid_json', source_offset: '50' }]);
    expect(metricValue(await sink.metrics(), 'ep_ch_sink_dlq_total', { role: 'raw', reason: 'invalid_json' })).toBe(1);
  });

  it('ClickHouse unreachable: the partition pauses and lag grows, nothing is dead-lettered or lost; it drains after recovery', async () => {
    const s = setup(2);
    const topic = await newTopic(2);
    const dlqTopic = await newTopic(1);
    const sink = start({
      CONSUMER_TOPIC: topic,
      CONSUMER_GROUP_ID: s.group,
      DLQ_TOPIC: dlqTopic,
      CLICKHOUSE_URL: 'http://localhost:18123',
      CLICKHOUSE_REQUEST_TIMEOUT_MS: '3000',
      CH_FLUSH_INTERVAL_MS: '300',
      CH_RETRY_BASE_MS: '300',
      CH_RETRY_MAX_MS: '1000',
      CH_UNHEALTHY_AFTER_MS: '2000',
    });
    await waitChSinkReady(sink);
    await produceFixed(topic, s.tenant, fixedEvents(1000));
    await waitFor(async () => (await probe.countFinal(s.tenant)) === 1000, 30_000, 'first 1000');

    await setChProxy(false);
    await produceFixed(topic, s.tenant, fixedEvents(2000));
    await waitFor(async () => (await sink.stats()).raw.partitions && Object.values((await sink.stats()).raw.partitions).some((p: any) => p.retrying && p.paused), 30_000, 'a partition paused and retrying');
    await sleep(3000);
    const r = await fetch(`http://localhost:${sink.port}/readyz`);
    expect(r.status).toBe(503); // inserts failing for > CH_UNHEALTHY_AFTER_MS
    expect(await probe.countFinal(s.tenant)).toBe(1000);
    expect(await fullyCommitted(s.group, topic)).toBe(false);

    await setChProxy(true);
    await waitFor(async () => (await probe.countFinal(s.tenant)) === 3000 && (await fullyCommitted(s.group, topic)), 60_000, 'drained after recovery');
    expect(await probe.count(s.tenant)).toBe(3000);
    const m = await sink.metrics();
    expect(metricValue(m, 'ep_ch_sink_retries_total', { role: 'raw' })).toBeGreaterThan(0);
    expect(metricValue(m, 'ep_ch_sink_dlq_total', { role: 'raw' })).toBe(0);
    await waitChSinkReady(sink, 20_000);
  });

  it('a topic deleted and recreated (offsets from 0 again) is not mistaken for a retry: its batches get new tokens', async () => {
    const s = setup(1);
    const topic = `ch-e2e-recreated-${randomUUID()}`;
    topics.push(topic);
    const dlqTopic = await newTopic(1);
    const common = { CONSUMER_TOPIC: topic, DLQ_TOPIC: dlqTopic, CH_BATCH_MAX_ROWS: '500', CH_FLUSH_INTERVAL_MS: '300', DEDUP_POLL_MS: '0' };

    await createTopicNamed(topic, 1);
    await produceFixed(topic, s.tenant, fixedEvents(500));
    const first = start({ ...common, CONSUMER_GROUP_ID: `${s.group}-a` });
    await waitChSinkReady(first);
    await waitFor(async () => (await probe.countFinal(s.tenant)) === 500, 60_000, 'first incarnation stored');
    await first.stop();

    await deleteTopic(topic);
    await sleep(3000);
    await createTopicNamed(topic, 1); // same name, new topic id, offsets 0..499 again: the same batch cuts
    const tenant2 = `${s.tenant}_again`;
    await produceFixed(topic, tenant2, fixedEvents(500));
    const second = start({ ...common, CONSUMER_GROUP_ID: `${s.group}-b` });
    await waitChSinkReady(second);
    await waitFor(async () => (await probe.countFinal(tenant2)) === 500, 60_000, 'second incarnation stored (not dropped as a duplicate token)');
    expect(second.log.join('')).toMatch(new RegExp(`dedup token prefix ${topic}@[A-Za-z0-9_-]+`));
  });

  it('SIGTERM flushes what is buffered and commits before leaving', async () => {
    const s = setup(1);
    const topic = await newTopic(1);
    const dlqTopic = await newTopic(1);
    const sink = start({ CONSUMER_TOPIC: topic, CONSUMER_GROUP_ID: s.group, DLQ_TOPIC: dlqTopic, CH_FLUSH_INTERVAL_MS: '600000' });
    await waitChSinkReady(sink);
    await produceFixed(topic, s.tenant, fixedEvents(300));
    await waitFor(async () => (await sink.stats()).raw.partitions['0']?.buffered === 300, 20_000, '300 buffered');
    expect(await probe.countFinal(s.tenant)).toBe(0);
    const exit = await sink.stop();
    expect(exit.code).toBe(0);
    expect(await probe.countFinal(s.tenant)).toBe(300);
    expect(await fullyCommitted(s.group, topic)).toBe(true);
  });

  describe('crash at every raw-sink point, restart: nothing lost, nothing stored twice', () => {
    it('every raw-sink crash point is covered here', () => {
      expect(pointsOf('raw-sink').map((p) => p.name)).toEqual(CRASH_POINTS.filter((p) => p.name.startsWith('raw-sink:')).map((p) => p.name));
    });

    it.each(pointsOf('raw-sink').map((p) => [p.name]))('%s', async (point) => {
      const s = setup(3);
      const topic = await newTopic(3);
      const dlqTopic = await newTopic(1);
      const N = 6000;
      await produceFixed(topic, s.tenant, fixedEvents(N));
      const common = { CONSUMER_TOPIC: topic, CONSUMER_GROUP_ID: s.group, DLQ_TOPIC: dlqTopic, CH_BATCH_MAX_ROWS: '500', CH_FLUSH_INTERVAL_MS: '2000', CONSUMER_SESSION_TIMEOUT_MS: '10000' };

      // @N = the Nth hit of the point in the process (3 partitions flush concurrently, so "the Nth batch" is not
      // a stable unit here); after-fetch is hit once per fetched chunk, earlier than the per-batch points.
      const nth = point === 'raw-sink:after-fetch' ? 2 : 4;
      const crashing = start({ ...common, DEBUG_FAULTS: 'true', FAULTS: `${point}@${nth}` });
      const exit = await Promise.race([crashing.exited, sleep(60_000).then(() => null)]);
      expect(exit?.signal, crashing.log.join('').slice(-2000)).toBe('SIGKILL');
      expect(crashing.log.join('')).toContain(`CRASH_AT=${point}`);

      const recovered = start(common);
      await waitFor(async () => (await probe.countFinal(s.tenant)) >= N && (await fullyCommitted(s.group, topic)), 120_000, `${point}: recovery`);
      expect(await probe.countFinal(s.tenant)).toBe(N);
      expect(await probe.distinctIds(s.tenant)).toBe(N);
      // The re-read backlog is cut into the same 500-row batches, so the re-inserted batch carries the same token and
      // is dropped: no copy exists even before a merge.
      expect(await probe.count(s.tenant)).toBe(N);
      // S4-F7: the re-inserted batch is dropped by the Path A views too (deduplicate_blocks_in_dependent_materialized_views),
      // so Path A still equals the reference after the crash, in every window.
      for (const window of ['1m', '1h']) {
        const q = { tenant: s.tenant, window, from: new Date(Date.now() - 3 * 3_600_000), to: new Date(Date.now() + 3_600_000) };
        const res = compareAggs(await fetchAggregates(probe.ch, 'reference', q), await fetchAggregates(probe.ch, 'path-a', q), { tolerance: 0 });
        expect(res.diffs, `${point}: path-a vs reference, ${window}`).toEqual([]);
      }
      await recovered.stop();
    });
  });
});
