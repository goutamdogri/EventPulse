// S3-F5 / G6: a failing message cannot block a partition indefinitely and is never silently dropped (S4-F9: the
// sink is sink-clickhouse).
//
// What failing means changed with the sink. consumer-sink retried single ROWS through retry topics
// (events.retry.{1,2,3}); sink-clickhouse retries whole BATCHES in place (S4-F1):
//   - bad DATA (undecodable, or a row ClickHouse rejects as data): bisect the batch down to the row, dead-letter it
//     (events.dlq + one dlq_meta row), insert the rest. Never retried.
//   - anything else (ClickHouse down or slow, the registry down, an unknown error): the partition is PAUSED and the
//     SAME batch is retried with the SAME dedup token after a backoff, until it succeeds. Never dead-lettered, never
//     skipped: the lag grows, the other partitions keep going.
// Real sink processes, throw-away source and DLQ topics, the test databases. Failures are injected with FAULT_ERRORS
// on batches holding a row whose payload carries a marker; the outage cuts ClickHouse with Toxiproxy (proxy "ch").
import { randomUUID } from 'node:crypto';
import {
  StoreProbe,
  createTopic,
  createTopicNamed,
  deleteTopic,
  fullyCommitted,
  metricValue,
  producePoison,
  produceFixed,
  rawStats,
  readTopic,
  sleep,
  spawnSink,
  waitFor,
  waitReady,
} from '../src/harness.js';
import type { FixedEvent, SinkProcess } from '../src/harness.js';
import { setChProxy } from '../../../services/sink-clickhouse/test/helpers.js';

const ev = (tag: string, i: number): FixedEvent => ({ event_id: randomUUID(), type: 'retry.e2e', occurred_at: '2026-11-28T09:00:00.000Z', schema_version: 1, payload: { i, tag } });
/** CLICKHOUSE_URL through Toxiproxy (proxy "ch": localhost:18123 -> clickhouse:8123, make toxiproxy). */
const CH_VIA_PROXY = 'http://localhost:18123';

describe('S3-F5 failure handling (real sink-clickhouse process)', () => {
  const store = new StoreProbe();
  const procs: SinkProcess[] = [];
  const topics: string[] = [];
  const lanes: { tenant: string; dlq: string }[] = [];

  /** Fresh source + DLQ topics and a group for one test. */
  async function lane() {
    const source = await createTopic(3);
    const id = randomUUID().slice(0, 8);
    const dlq = await createTopicNamed(`${source}-dlq`, 1);
    topics.push(source, dlq);
    const tenant = `retry_${id}`;
    lanes.push({ tenant, dlq });
    const group = `retry-e2e-${id}`;
    const start = async (extra: Record<string, string> = {}) => {
      const p = spawnSink({ CONSUMER_TOPIC: source, CONSUMER_GROUP_ID: group, DLQ_TOPIC: dlq, CH_BATCH_MAX_ROWS: '100', ...extra });
      procs.push(p);
      await waitReady(p);
      return p;
    };
    const dlqMeta = () => store.dlqMeta(dlq);
    return { source, dlq, tenant, group, start, dlqMeta };
  }

  afterEach(async () => {
    await setChProxy(true).catch(() => undefined);
    await Promise.all(procs.splice(0).map((p) => p.stop()));
  });

  afterAll(async () => {
    await Promise.all(topics.map(deleteTopic));
    for (const l of lanes) await store.cleanup(l.tenant, { dlqTopic: l.dlq });
    await store.end();
  });

  it('[G6.permanent] an unparseable record: one DLQ record + one dlq_meta row with full metadata, never retried', async () => {
    const l = await lane();
    const sink = await l.start();
    await producePoison('invalid-json', 'k', l.source);
    await waitFor(async () => (await l.dlqMeta()).length === 1, 30_000, 'dlq_meta row');
    const [m] = await l.dlqMeta();
    expect(m).toMatchObject({ source_topic: l.source, failed_topic: l.source, dlq_topic: l.dlq, error_class: 'PERMANENT_PARSE', error_code: 'invalid_json', attempts: 0, tenant_id: null, replayed_at: null });
    expect(Number(m.dlq_offset)).toBe(0);
    const [rec] = await readTopic(l.dlq, 10_000, (r) => r.length >= 1);
    expect(rec.headers['dlq.original_offset']).toBe(String(m.source_offset));
    await waitFor(async () => fullyCommitted(l.group, l.source), 10_000, 'committed past the poison record');
    expect(metricValue(await sink.metrics(), 'ep_ch_sink_retries_total')).toBe(0);
  });

  it('[G6.transient-recovers] a batch failing with a retryable error is retried (same batch, same token) and stored once; the other partitions do not wait', async () => {
    const l = await lane();
    const sink = await l.start({ DEBUG_FAULTS: 'true', FAULT_ERRORS: 'raw-sink:before-insert=ECONNRESETx3:marker=retry-me', CH_RETRY_BASE_MS: '1000', CH_RETRY_MAX_MS: '1000' });
    const bad = ev('retry-me', 0);
    const healthy = Array.from({ length: 200 }, (_, i) => ev('ok', i + 1));
    await produceFixed(l.source, l.tenant, [bad, ...healthy]);
    // The batch with the marked row fails 3 times (about 3 s of backoff); the partitions without it are stored first.
    await waitFor(async () => (await store.countTenant(l.tenant)) > 0, 10_000, 'healthy partitions stored');
    const early = await store.countTenant(l.tenant);
    expect(early).toBeLessThan(201);
    expect(await store.get(l.tenant, bad.event_id)).toBeUndefined();
    await waitFor(async () => (await store.countTenant(l.tenant)) === 201 && (await fullyCommitted(l.group, l.source)), 30_000, 'the retried batch stored');
    const fp = await store.fingerprint(l.tenant);
    expect(fp).toMatchObject({ rows: 201, distinct: 201 });
    const m = await sink.metrics();
    expect(metricValue(m, 'ep_ch_sink_retries_total', { error: 'ECONNRESET' })).toBe(3);
    expect(await l.dlqMeta()).toEqual([]); // a transient error is never dead-lettered
  });

  it('[G6.never-recovers] a batch that keeps failing blocks ONLY its partition, is never dead-lettered or skipped, and is stored once the cause is fixed', async () => {
    const l = await lane();
    const sink = await l.start({ DEBUG_FAULTS: 'true', FAULT_ERRORS: 'raw-sink:before-insert=ECONNRESETx*:marker=never' });
    const bad = ev('never', 0);
    const healthy = Array.from({ length: 100 }, (_, i) => ev('ok', i + 1));
    await produceFixed(l.source, l.tenant, [bad, ...healthy]);
    await sleep(8_000);
    const stats = await rawStats(sink);
    const stuck = Object.entries(stats.partitions).filter(([, p]: [string, any]) => p.retrying);
    expect(stuck).toHaveLength(1); // one partition, retrying the same batch
    expect((stuck[0][1] as any).paused).toBe(true);
    expect((stuck[0][1] as any).attempt).toBeGreaterThan(3);
    expect(await store.get(l.tenant, bad.event_id)).toBeUndefined();
    expect(await l.dlqMeta()).toEqual([]);
    expect(await fullyCommitted(l.group, l.source)).toBe(false); // nothing skipped: its offset is not committed
    // The operator fixes the cause (here: disarm the fault): the SAME batch goes through.
    expect((await fetch(`http://localhost:${sink.port}/debug/faults`, { method: 'DELETE' })).ok).toBe(true);
    await waitFor(async () => (await store.countTenant(l.tenant)) === 101 && (await fullyCommitted(l.group, l.source)), 30_000, 'stored after the fix');
    expect(await l.dlqMeta()).toEqual([]);
  });

  it('[G6.outage] ClickHouse unreachable for 15 s: the partitions pause; ZERO dead letters; everything stored after', async () => {
    const l = await lane();
    const sink = await l.start({ CLICKHOUSE_URL: CH_VIA_PROXY, CH_RETRY_BASE_MS: '200', CH_RETRY_MAX_MS: '1000' });
    try {
      await setChProxy(false);
      await produceFixed(l.source, l.tenant, Array.from({ length: 300 }, (_, i) => ev('outage', i)));
      await sleep(15_000);
      expect(await l.dlqMeta()).toEqual([]);
      expect(metricValue(await sink.metrics(), 'ep_ch_sink_retries_total')).toBeGreaterThan(0);
      expect(metricValue(await sink.metrics(), 'ep_ch_sink_clickhouse_up')).toBe(0);
      expect(await store.countTenant(l.tenant)).toBe(0);
      await setChProxy(true);
      await waitFor(async () => (await store.countTenant(l.tenant)) === 300 && (await fullyCommitted(l.group, l.source)), 60_000, 'stored after the outage');
      expect(await l.dlqMeta()).toEqual([]);
      expect(await store.storedCopies(l.tenant)).toBe(300); // retried with the same tokens: nothing stored twice
    } finally {
      await setChProxy(true);
    }
  });

  it('[G6.poison-in-batch] 1 row ClickHouse rejects among 500: the batch is bisected, 499 stored, 1 dead letter, nothing retried', async () => {
    const l = await lane();
    const sink = await l.start({ CH_BATCH_MAX_ROWS: '500', CH_FLUSH_INTERVAL_MS: '3000', DEBUG_FAULTS: 'true', FAULT_ERRORS: 'raw-sink:before-insert=TYPE_MISMATCHx*:marker=bad-row' });
    const good = Array.from({ length: 499 }, (_, i) => ev('batch', i));
    const bad = ev('bad-row', 499);
    await produceFixed(l.source, l.tenant, [...good.slice(0, 250), bad, ...good.slice(250)]);
    await waitFor(async () => (await store.countTenant(l.tenant)) === 499 && (await l.dlqMeta()).length === 1, 60_000, '499 rows + 1 dead letter');
    expect((await l.dlqMeta())[0]).toMatchObject({ error_class: 'PERMANENT_DB', error_code: 'TYPE_MISMATCH', attempts: 0, tenant_id: l.tenant, event_id: bad.event_id });
    const m = await sink.metrics();
    expect(metricValue(m, 'ep_ch_sink_batches_total', { outcome: 'bisected' })).toBeGreaterThan(0);
    expect(metricValue(m, 'ep_ch_sink_retries_total')).toBe(0);
  });
});
