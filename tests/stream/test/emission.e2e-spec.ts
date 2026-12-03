// S4-F4 e2e: what the REAL processor publishes to its aggregate topic (a throw-away stand-in for aggregates.out).
import { randomUUID } from 'node:crypto';
import { parseWindowSpecs } from '@eventpulse/windowing';
import { loadGolden, naiveAggregate } from '../src/golden.js';
import type { GoldenEvent } from '../src/golden.js';
import {
  aggregateReader,
  createTopic,
  createTopicNamed,
  deleteTopic,
  metricValue,
  processedEvents,
  produceGolden,
  readTopic,
  sleep,
  spawnProcessor,
  timeline,
  waitFor,
  waitProcessorReady,
} from '../src/processes.js';
import type { ProcessorProcess } from '../src/processes.js';

const specs = parseWindowSpecs();
const procs: ProcessorProcess[] = [];
const topics: string[] = [];

afterEach(async () => {
  for (const p of procs.splice(0)) {
    if (p.proc.exitCode === null && p.proc.signalCode === null) p.proc.kill('SIGKILL');
    await p.exited;
  }
});
afterAll(async () => {
  for (const t of topics) await deleteTopic(t);
});

interface Emitted {
  key: string;
  partition: number;
  offset: number;
  v: {
    tenant_id: string;
    type: string;
    window: string;
    window_start: number;
    cnt: number;
    value_cnt: number;
    sum_value: number;
    min_value: number | null;
    max_value: number | null;
    version: number;
    is_final: boolean;
    kind: 'early' | 'final' | 'late_update';
    watermark_ms: number | null;
    contributions: number;
  };
}

async function setup(partitions = 1) {
  const src = await createTopic(partitions);
  const late = await createTopic(1);
  const agg = await createTopic(3);
  const dlq = await createTopic(1);
  topics.push(src, late, agg, dlq);
  return { src, late, agg, dlq, id: randomUUID().slice(0, 8) };
}

async function readAggregates(topic: string, until: (r: Emitted[]) => boolean, timeoutMs = 30_000): Promise<Emitted[]> {
  const recs = await readTopic(topic, timeoutMs, (rs) => until(rs.map(parse)));
  return recs.map(parse).sort((a, b) => a.partition - b.partition || a.offset - b.offset);
}
let decode: (b: Buffer) => any;
beforeAll(async () => {
  decode = await aggregateReader(); // the processor writes Avro aggregates.out-value (S4-F6)
});
const parse = (r: { key: string | null; partition: number; offset: string; value: Buffer | null }): Emitted => ({ key: r.key!, partition: r.partition, offset: Number(r.offset), v: decode(r.value!) });

const byKey = (rs: Emitted[]) => {
  const m = new Map<string, Emitted[]>();
  for (const r of rs) m.set(r.key, [...(m.get(r.key) ?? []), r]);
  return m;
};

const flush = async (p: ProcessorProcess) => {
  const r = await fetch(`http://localhost:${p.port}/debug/flush?watermark=inf`, { method: 'POST' });
  expect(r.status).toBe(200);
  return r.json();
};

/** The last record of every window, as the naive reference's rows. */
const lastAsRows = (rs: Emitted[]) =>
  Object.fromEntries(
    [...byKey(rs).values()].map((list) => {
      const l = list.at(-1)!.v;
      return [`${l.tenant_id}|${l.type}|${l.window}|${l.window_start}`, [l.cnt, l.value_cnt, l.sum_value, l.min_value, l.max_value]];
    }),
  );
const naiveRows = (events: GoldenEvent[]) => Object.fromEntries(naiveAggregate(events, specs).map((r) => [`${r.tenantId}|${r.type}|${r.window}|${r.windowStart}`, [r.cnt, r.valueCnt, r.sum, r.min, r.max]]));

describe('emission to the aggregate topic', () => {
  it('[G12.versions] a live stream (3 min of event time) with early updates: versions only grow per window, one final each, the last record equals the reference', async () => {
    const t = await setup(1);
    const tenant = `emit_${t.id}`;
    const proc = spawnProcessor({ CONSUMER_TOPIC: t.src, CONSUMER_GROUP_ID: `emit-${t.id}`, DLQ_TOPIC: t.dlq, LATE_TOPIC: t.late, AGG_TOPIC: t.agg, EARLY_EMIT_INTERVAL_MS: '200' });
    procs.push(proc);
    await waitProcessorReady(proc);
    const events = timeline(tenant, '2026-11-28T00:00:00Z', 180, 1);
    for (let i = 0; i < events.length; i += 6) {
      await produceGolden(t.src, events.slice(i, i + 6)); // ~6 events of event time per produce, while the processor runs
      await sleep(40);
    }
    await waitFor(async () => (await processedEvents(proc)) === events.length, 30_000, 'processed');
    await flush(proc);
    const windows = Object.keys(naiveRows(events)).length;
    const rs = await readAggregates(t.agg, (r) => new Set(r.filter((x) => x.v.kind === 'final').map((x) => x.key)).size >= windows);

    for (const [key, list] of byKey(rs)) {
      const versions = list.map((x) => x.v.version);
      expect(versions, key).toEqual([...versions].sort((a, b) => a - b));
      expect(new Set(versions).size, `${key}: strictly increasing`).toBe(versions.length);
      expect(list.filter((x) => x.v.kind === 'final'), `${key}: one final`).toHaveLength(1);
      expect(list.at(-1)!.v.is_final).toBe(true);
      for (const x of list) expect(x.v.version).toBe(2 * x.v.contributions + (x.v.is_final ? 1 : 0));
    }
    expect(rs.filter((x) => x.v.kind === 'late_update')).toEqual([]); // the stream is in order: nothing late
    expect(rs.filter((x) => x.v.kind === 'early').length).toBeGreaterThan(0);
    expect(lastAsRows(rs)).toEqual(naiveRows(events));
    // A window's records share one key, so one output partition: they are in order there.
    for (const list of byKey(rs).values()) expect(new Set(list.map((x) => x.partition)).size).toBe(1);

    const m = await proc.metrics();
    expect(metricValue(m, 'ep_processor_emits_total', { kind: 'final' })).toBe(windows);
    expect(metricValue(m, 'ep_processor_emits_total', { kind: 'early' })).toBe(rs.filter((x) => x.v.kind === 'early').length);
    expect(metricValue(m, 'ep_processor_early_emit_coalesced_total')).toBeGreaterThan(0);
  });

  it('[G12.late-update] EARLY_EMIT=false: only finals and late updates; a late event within the lateness re-emits its window with a higher version', async () => {
    const t = await setup(1);
    const tenant = `noearly_${t.id}`;
    const proc = spawnProcessor({ CONSUMER_TOPIC: t.src, CONSUMER_GROUP_ID: `noearly-${t.id}`, DLQ_TOPIC: t.dlq, LATE_TOPIC: t.late, AGG_TOPIC: t.agg, EARLY_EMIT: 'false' });
    procs.push(proc);
    await waitProcessorReady(proc);
    const base = timeline(tenant, '2026-11-28T00:00:00Z', 121, 1); // up to 00:02:00: watermark 00:01:50
    await produceGolden(t.src, base);
    await waitFor(async () => (await processedEvents(proc)) === base.length, 30_000, 'base');
    const late: GoldenEvent = { event_id: randomUUID(), tenant_id: tenant, type: 'click', occurred_at: '2026-11-28T00:00:30.000Z', received_at: new Date().toISOString(), payload: { value: 100 } };
    await produceGolden(t.src, [late]); // [00:00, 00:01) fired at 00:01, kept until 00:03: a late update
    await waitFor(async () => (await processedEvents(proc)) === base.length + 1, 30_000, 'late');
    await flush(proc);
    const all = [...base, late];
    const windows = Object.keys(naiveRows(all)).length;
    const rs = await readAggregates(t.agg, (r) => new Set(r.filter((x) => x.v.kind === 'final').map((x) => x.key)).size >= windows && r.some((x) => x.v.kind === 'late_update'));

    expect(new Set(rs.map((x) => x.v.kind))).toEqual(new Set(['final', 'late_update']));
    const minute = rs.filter((x) => x.v.window === '1m' && x.v.window_start === Date.parse('2026-11-28T00:00:00Z'));
    expect(minute.map((x) => [x.v.kind, x.v.cnt, x.v.version])).toEqual([['final', 60, 121], ['late_update', 61, 123]]);
    expect(lastAsRows(rs)).toEqual(naiveRows(all));
    expect(metricValue(await proc.metrics(), 'ep_processor_reemits_total', { window: '1m' })).toBe(1);
  });

  it('[G16.deterministic] determinism: the same input into a fresh state twice gives the SAME finals and the same last record per window', async () => {
    const t = await setup(1);
    const tenant = `det_${t.id}`;
    // A shuffled log over two hours, so plenty of late updates and side output; one partition (one order of events).
    const events = loadGolden().filter((e) => e.tenant_id === 'golden_acme').map((e) => ({ ...e, tenant_id: tenant }));
    await produceGolden(t.src, events);
    const runs: Emitted[][] = [];
    for (let run = 0; run < 2; run++) {
      const agg = await createTopic(3);
      topics.push(agg);
      const proc = spawnProcessor({ CONSUMER_TOPIC: t.src, CONSUMER_GROUP_ID: `det-${t.id}-${run}`, DLQ_TOPIC: t.dlq, LATE_TOPIC: t.late, AGG_TOPIC: agg, EARLY_EMIT: 'false', CONSUMER_MAX_BATCH_SIZE: run === 0 ? '1000' : '37' });
      procs.push(proc);
      await waitProcessorReady(proc);
      await waitFor(async () => (await processedEvents(proc)) === events.length, 60_000, `run ${run}`);
      const f = await flush(proc);
      expect(f.pending).toBe(0);
      const finals = (await proc.stats()).partitions['0'].built.final;
      const total = Object.values(finals as Record<string, number>).reduce((a, b) => a + b, 0);
      runs.push(await readAggregates(agg, (r) => r.filter((x) => x.v.kind === 'final').length >= total));
      await proc.stop();
    }
    const finalsOf = (rs: Emitted[]) =>
      rs
        .filter((x) => x.v.kind === 'final')
        .map((x) => JSON.stringify([x.key, x.v.version, x.v.cnt, x.v.value_cnt, x.v.sum_value, x.v.min_value, x.v.max_value]))
        .sort();
    expect(finalsOf(runs[0]).length).toBeGreaterThan(50);
    expect(finalsOf(runs[1])).toEqual(finalsOf(runs[0]));
    expect(lastAsRows(runs[1])).toEqual(lastAsRows(runs[0]));
  });

  it('[G16.outbox-backpressure] the aggregate topic missing at first: output waits in the outbox (backpressure), is published once it exists, nothing merged twice', async () => {
    const t = await setup(1);
    const tenant = `outbox_${t.id}`;
    const missing = `emit-missing-${t.id}`;
    topics.push(missing);
    const proc = spawnProcessor({
      CONSUMER_TOPIC: t.src, CONSUMER_GROUP_ID: `outbox-${t.id}`, DLQ_TOPIC: t.dlq, LATE_TOPIC: t.late, AGG_TOPIC: missing,
      EARLY_EMIT: 'false', EMIT_SEND_TIMEOUT_MS: '1500', MAX_PENDING_EMITS: '5',
    });
    procs.push(proc);
    await waitProcessorReady(proc);
    const events = timeline(tenant, '2026-11-28T00:00:00Z', 600, 1); // 10 min of event time: many windows fire
    await produceGolden(t.src, events);
    await waitFor(async () => metricValue(await proc.metrics(), 'ep_processor_emit_errors_total') >= 2, 30_000, 'flushes failing (topic missing)');
    const st = await proc.stats();
    expect(st.partitions['0'].outbox.aggregates).toBeGreaterThan(5);
    expect(st.partitions['0'].backpressured).toBe(true);
    expect(metricValue(await proc.metrics(), 'ep_processor_backpressure_pauses_total')).toBeGreaterThanOrEqual(1);

    await createTopicNamed(missing, 3); // the topic appears: the kept output drains, the partition resumes
    await waitFor(async () => (await processedEvents(proc)) === events.length, 60_000, 'all processed after resuming');
    const f = await flush(proc);
    expect(f.pending).toBe(0);
    expect((await proc.stats()).partitions['0'].events).toBe(events.length); // each event merged exactly once
    const windows = Object.keys(naiveRows(events)).length;
    const rs = await readAggregates(missing, (r) => new Set(r.filter((x) => x.v.kind === 'final').map((x) => x.key)).size >= windows);
    expect(lastAsRows(rs)).toEqual(naiveRows(events));
  });
});
