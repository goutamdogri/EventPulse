// S4-F2 golden test, end to end: the recorded log produced to a (throw-away) events topic, consumed by the REAL raw
// sink (into events_raw of the test database) and the REAL processor. The processor's state (GET /debug/state,
// summed over partitions) must equal the SQL reference over events_raw FINAL, window by window, exactly.
import { randomUUID } from 'node:crypto';
import { compareAggs, fetchAggregates } from '@eventpulse/agg-queries';
import { Ch, loadChConfig } from '@eventpulse/clickhouse';
import { WINDOW_NAMES, mergeAcrossPartitions } from '@eventpulse/windowing';
import { GOLDEN_FILE, loadGolden, snapshotToAggRows } from '../src/golden.js';
import type { GoldenEvent } from '../src/golden.js';
import {
  ChProbe,
  createTopic,
  deleteTopic,
  metricValue,
  processedEvents,
  produceGolden,
  produceRaw,
  readTopic,
  sleep,
  spawnChSink,
  spawnProcessor,
  waitChSinkReady,
  waitFor,
  waitProcessorReady,
} from '../src/processes.js';
import type { ChSinkProcess, ProcessorProcess } from '../src/processes.js';

const golden = loadGolden();
const probe = new ChProbe();
const ch = new Ch(loadChConfig(process.env, 'stream-golden'));
const procs: (ChSinkProcess | ProcessorProcess)[] = [];
const topics: string[] = [];
const range = { from: '2026-11-27T22:00:00Z', to: '2026-11-28T02:00:00Z' };
// The golden log is SHUFFLED over two hours, and these tests compare the processor's COMPLETE state: with the
// default 2 min lateness most of it would (correctly) go to the side output. A lateness of 10 years keeps every
// window in state; the lateness policy itself is tested in late.e2e-spec.ts and order-property.spec.ts.
const NO_EVICTION = { ALLOWED_LATENESS_MS: String(10 * 365 * 86_400_000) };

afterEach(async () => {
  for (const p of procs.splice(0)) {
    if (p.proc.exitCode === null && p.proc.signalCode === null) p.proc.kill('SIGKILL');
    await p.exited;
  }
});
afterAll(async () => {
  for (const t of topics) await deleteTopic(t);
  await probe.close();
  await ch.close();
});

/** The golden log under fresh tenant names (each test run writes its own rows into the shared test database). */
function renamed(tag: string): { events: GoldenEvent[]; tenants: string[] } {
  const suffix = `_${tag}_${randomUUID().slice(0, 6)}`;
  const events = golden.map((e) => ({ ...e, tenant_id: `${e.tenant_id}${suffix}` }));
  return { events, tenants: [...new Set(events.map((e) => e.tenant_id))] };
}

async function setup(tag: string) {
  const topic = await createTopic(6);
  const dlq = await createTopic(1);
  const late = await createTopic(1);
  const agg = await createTopic(1);
  topics.push(topic, dlq, late, agg);
  const id = randomUUID().slice(0, 8);
  return { topic, dlq, late, agg, sinkGroup: `golden-sink-${id}`, procGroup: `golden-proc-${id}`, ...renamed(tag) };
}

/** Processor state of a tenant (merged across partitions) vs the SQL reference, for every window spec. */
async function expectEqualToReference(p: ProcessorProcess, tenant: string) {
  for (const window of WINDOW_NAMES) {
    const state = mergeAcrossPartitions(await p.state({ tenant, window }));
    const ref = await fetchAggregates(ch, 'reference', { tenant, window, ...range });
    const res = compareAggs(ref, snapshotToAggRows(state), { tolerance: 0 });
    expect(res.diffs, `${tenant} ${window}`).toEqual([]);
    expect(ref.length, `${tenant} ${window} has windows`).toBeGreaterThan(0);
  }
}

describe('golden log: processor state equals the SQL reference over events_raw', () => {
  it(`[G11.golden] ${GOLDEN_FILE.split('/').slice(-2).join('/')}: 1m, 1h and 5m sliding, every tenant, exactly`, async () => {
    const s = await setup('e2e');
    await produceGolden(s.topic, s.events, 'event'); // spread over all 6 partitions: per-partition sub-aggregates
    const sink = spawnChSink({ CONSUMER_TOPIC: s.topic, CONSUMER_GROUP_ID: s.sinkGroup, DLQ_TOPIC: s.dlq, CH_FLUSH_INTERVAL_MS: '300' });
    const proc = spawnProcessor({ CONSUMER_TOPIC: s.topic, CONSUMER_GROUP_ID: s.procGroup, DLQ_TOPIC: s.dlq, LATE_TOPIC: s.late, AGG_TOPIC: s.agg, ...NO_EVICTION });
    procs.push(sink, proc);
    await Promise.all([waitChSinkReady(sink), waitProcessorReady(proc)]);
    await waitFor(async () => (await processedEvents(proc)) === s.events.length, 60_000, 'processor caught up');
    await waitFor(async () => {
      let n = 0;
      for (const t of s.tenants) n += await probe.countFinal(t);
      return n === s.events.length;
    }, 60_000, 'raw sink caught up');

    for (const t of s.tenants) await expectEqualToReference(proc, t);

    const st = await proc.stats();
    expect(st.assigned).toEqual([0, 1, 2, 3, 4, 5]);
    const m = await proc.metrics();
    expect(metricValue(m, 'ep_processor_events_total')).toBe(s.events.length);
    expect(metricValue(m, 'ep_processor_window_assignments_total', { window: '5m_s1m' })).toBe(5 * s.events.length);
    expect(metricValue(m, 'ep_processor_window_assignments_total', { window: '1m' })).toBe(s.events.length);
    expect(metricValue(m, 'ep_processor_state_entries')).toBeGreaterThan(0);
  });

  it.each([
    ['CHECKPOINT_ENABLED=false (v1): the restart rebuilds the state from the earliest offset', 'false'],
    ['checkpoints: the restart restores the last checkpoint and replays only what came after it', 'true'],
  ])('[G14.restart] a restart (SIGKILL), %s: equal again, not an undercount', async (_name, checkpoints) => {
    const s = await setup(`restart${checkpoints === 'true' ? 'cp' : 'v1'}`);
    const CP = { CHECKPOINT_ENABLED: checkpoints };
    await produceGolden(s.topic, s.events, 'tenant');
    const sink = spawnChSink({ CONSUMER_TOPIC: s.topic, CONSUMER_GROUP_ID: s.sinkGroup, DLQ_TOPIC: s.dlq, CH_FLUSH_INTERVAL_MS: '300' });
    procs.push(sink);
    const first = spawnProcessor({ CONSUMER_TOPIC: s.topic, CONSUMER_GROUP_ID: s.procGroup, DLQ_TOPIC: s.dlq, LATE_TOPIC: s.late, AGG_TOPIC: s.agg, ...NO_EVICTION, ...CP });
    procs.push(first);
    await waitProcessorReady(first);
    await waitFor(async () => (await processedEvents(first)) === s.events.length, 60_000, 'first run caught up');
    await sleep(6_000); // the auto-commit (5 s, v1) / the checkpoints (500 ms) record the processed offsets
    first.proc.kill('SIGKILL');
    await first.exited;

    const second = spawnProcessor({ CONSUMER_TOPIC: s.topic, CONSUMER_GROUP_ID: s.procGroup, DLQ_TOPIC: s.dlq, LATE_TOPIC: s.late, AGG_TOPIC: s.agg, CONSUMER_SESSION_TIMEOUT_MS: '10000', ...NO_EVICTION, ...CP });
    procs.push(second);
    await waitProcessorReady(second);
    await waitFor(async () => (await processedEvents(second)) === s.events.length, 90_000, 'second run rebuilt');
    await waitFor(async () => (await Promise.all(s.tenants.map((t) => probe.countFinal(t)))).reduce((a, b) => a + b, 0) === s.events.length, 60_000, 'raw sink caught up');
    for (const t of s.tenants) await expectEqualToReference(second, t);
    const m = await second.metrics();
    if (checkpoints === 'false') expect(metricValue(m, 'ep_processor_partition_rebuilds_total')).toBeGreaterThan(0);
    else {
      expect(metricValue(m, 'ep_processor_restore_total', { outcome: 'restored' })).toBe(6);
      expect(metricValue(m, 'ep_processor_partition_rebuilds_total')).toBe(0);
      expect(metricValue(m, 'ep_processor_replayed_events_total')).toBe(0); // checkpointed after the last event
    }
  });

  it('an undecodable record is dead-lettered by the processor (group header) and does not stop its partition', async () => {
    const s = await setup('poison');
    const topic = await createTopic(1);
    topics.push(topic);
    const few = s.events.slice(0, 50);
    await produceGolden(topic, few.slice(0, 25));
    await produceRaw(topic, [{ key: 'poison', value: '{not json' }]);
    await produceGolden(topic, few.slice(25));
    const proc = spawnProcessor({ CONSUMER_TOPIC: topic, CONSUMER_GROUP_ID: s.procGroup, DLQ_TOPIC: s.dlq, LATE_TOPIC: s.late, AGG_TOPIC: s.agg, ...NO_EVICTION });
    procs.push(proc);
    await waitProcessorReady(proc);
    await waitFor(async () => (await processedEvents(proc)) === 50, 60_000, 'past the poison');
    const dlq = await readTopic(s.dlq, 15_000, (r) => r.length >= 1);
    expect(dlq).toHaveLength(1);
    expect(dlq[0].headers).toMatchObject({ 'dlq.consumer_group': s.procGroup, 'dlq.error_code': 'invalid_json', 'dlq.original_offset': '25' });
    expect(metricValue(await proc.metrics(), 'ep_processor_dlq_total', { reason: 'invalid_json' })).toBe(1);
  });
});
