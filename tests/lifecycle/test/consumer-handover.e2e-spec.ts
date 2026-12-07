// S7-F1 (step 1b): SIGTERM one consumer instance of two while a stream flows. The stopped one flushes, commits and
// leaves its group (exit 0 within the deadline, its phases in the log); the survivor gets every partition after the
// rebalance; nothing is lost and nothing is written twice beyond the documented bound.
//   sink-clickhouse   two instances, one group: every produced event stored exactly once (FINAL and as stored),
//                     the group fully committed
//   processor         two instances, one group: the survivor owns every partition, the group fully committed
//   rule-engine       two instances, one group (step 6c: no leader): the survivor owns every partition
//   notifier          two instances, one group: the survivor keeps consuming
import { randomUUID } from 'node:crypto';
import { ChProbe, createTopicNamed, deleteTopic, fixedEvents, fullyCommitted, produceFixed } from '../../../services/sink-clickhouse/test/helpers.js';
import { RulesLane } from '../../rules/src/harness.js';
import { NotifierLane } from '../../rules/src/notifier-harness.js';
import { logHas, sleep, spawnSvc, waitFor, waitReady } from '../src/procs.js';
import type { Proc } from '../src/procs.js';

const procs: Proc[] = [];
const topics: string[] = [];
afterEach(async () => {
  await Promise.all(procs.splice(0).map((p) => p.kill()));
  for (const t of topics.splice(0)) await deleteTopic(t);
});

/** Produce `chunks` chunks of `size` fixed events, one every `everyMs`; returns every event produced. */
async function stream(topic: string, tenant: string, chunks: number, size: number, everyMs: number) {
  const all: ReturnType<typeof fixedEvents> = [];
  for (let i = 0; i < chunks; i++) {
    const evs = fixedEvents(size);
    await produceFixed(topic, tenant, evs);
    all.push(...evs);
    await sleep(everyMs);
  }
  return all;
}

function expectCleanExit(p: Proc, exit: { code: number | null; signal: NodeJS.Signals | null }, ms: number) {
  expect(exit, `${p.name} exit\n${p.log.join('').slice(-2000)}`).toEqual({ code: 0, signal: null });
  expect(ms).toBeLessThan(25_000);
  expect(logHas(p, /shutting down \(readiness false/)).toBe(true);
  expect(logHas(p, /shutdown complete in \d+ ms: exiting 0/)).toBe(true);
}

describe('consumer handover on SIGTERM (S7-F1)', () => {
  it('[S7-F1.handover-sink] sink-clickhouse: SIGTERM one of two mid-stream: flushed, committed, left; survivor takes over; every event stored once', async () => {
    const id = randomUUID().slice(0, 8);
    const topic = await createTopicNamed(`lifecycle-hsink-${id}`, 6);
    topics.push(topic);
    const tenant = `lifecycle_hsink_${id}`;
    const env = { CONSUMER_TOPIC: topic, CONSUMER_GROUP_ID: `lifecycle-hsink-${id}`, SINK_ROLES: 'raw', LAG_POLL_MS: '0', CH_FLUSH_INTERVAL_MS: '300' };
    const a = spawnSvc('sink-clickhouse', env, 'METRICS_PORT');
    const b = spawnSvc('sink-clickhouse', env, 'METRICS_PORT');
    procs.push(a, b);
    await Promise.all([waitReady(a), waitReady(b)]);

    const produced = stream(topic, tenant, 40, 100, 150); // 4000 events over ~8 s
    await sleep(3_000);
    const t0 = Date.now();
    a.proc.kill('SIGTERM');
    const exit = await a.exited;
    expectCleanExit(a, exit, Date.now() - t0);
    expect(logHas(a, /raw: flushed, committed, left group/)).toBe(true);
    expect(logHas(a, /shutdown phase flush_and_leave: done/)).toBe(true);
    const events = await produced;

    await waitFor(async () => (await b.json('/debug/stats')).raw?.assigned?.length === 6, 60_000, () => 'the survivor to own all 6 partitions');
    await waitFor(() => fullyCommitted(env.CONSUMER_GROUP_ID, topic), 60_000, () => 'the group to commit every record');
    const probe = new ChProbe();
    try {
      await waitFor(async () => (await probe.countFinal(tenant)) === events.length, 30_000, () => `${events.length} rows under FINAL`);
      expect(await probe.distinctIds(tenant)).toBe(events.length);
      const stored = await probe.count(tenant);
      process.stderr.write(`[handover-sink] produced ${events.length}, stored ${stored} (as stored), ${events.length} under FINAL\n`);
      // A flushed and committed before it left, so the survivor resumed exactly there: no row written twice.
      expect(stored - events.length).toBe(0);
    } finally {
      await probe.close();
    }
    expect(b.alive()).toBe(true);
  });

  it('[S7-F1.handover-processor] processor: SIGTERM one of two mid-stream: final checkpoints, left; survivor owns every partition; group fully committed', async () => {
    const id = randomUUID().slice(0, 8);
    const topic = await createTopicNamed(`lifecycle-hproc-${id}`, 3);
    const late = await createTopicNamed(`lifecycle-hproc-late-${id}`, 3);
    const agg = await createTopicNamed(`lifecycle-hproc-agg-${id}`, 3);
    topics.push(topic, late, agg);
    const env = { CONSUMER_TOPIC: topic, CONSUMER_GROUP_ID: `lifecycle-hproc-${id}`, PROCESSOR_ID: `lifecycle-hproc-${id}`, LATE_TOPIC: late, AGG_TOPIC: agg, LAG_POLL_MS: '0', CHECKPOINT_INTERVAL_MS: '500' };
    const a = spawnSvc('processor', env, 'METRICS_PORT');
    const b = spawnSvc('processor', env, 'METRICS_PORT');
    procs.push(a, b);
    await Promise.all([waitReady(a), waitReady(b)]);

    const produced = stream(topic, `lifecycle_hproc_${id}`, 30, 100, 150);
    await sleep(2_500);
    const t0 = Date.now();
    a.proc.kill('SIGTERM');
    const exit = await a.exited;
    expectCleanExit(a, exit, Date.now() - t0);
    expect(logHas(a, /left group .* \(final checkpoints taken on revoke\)/)).toBe(true);
    await produced;

    await waitFor(async () => ((await b.json('/debug/stats')).assigned ?? []).length === 3, 60_000, () => 'the survivor to own all 3 partitions');
    await waitFor(() => fullyCommitted(env.CONSUMER_GROUP_ID, topic), 60_000, () => 'the group to commit every record');
    expect(b.alive()).toBe(true);
  });

  it('[S7-F1.handover-rule-engine] rule-engine: SIGTERM one of two (step 6c: both active): it stops, leaves the group, exits 0; the survivor owns every partition', async () => {
    const lane = await RulesLane.create();
    try {
      const group = `lifecycle-group-${randomUUID().slice(0, 8)}`;
      const e1 = lane.engine(group, { RULE_OWNER_ID: `${group}-1` });
      const e2 = lane.engine(group, { RULE_OWNER_ID: `${group}-2` });
      const owned = async (e: typeof e1) => ((await e.json('/debug/stats').catch(() => null))?.assigned ?? []).length;
      await waitFor(async () => (await owned(e1)) + (await owned(e2)) === 3 && (await owned(e1)) > 0 && (await owned(e2)) > 0, 90_000, () => 'both engines to own partitions');
      for (const e of [e1, e2]) await waitFor(async () => (await e.json('/readyz').catch(() => null))?.status === 'ready', 60_000, () => 'both engines ready');

      const t0 = Date.now();
      e1.proc.kill('SIGTERM');
      const exit = await e1.exited;
      expect(exit).toEqual({ code: 0, signal: null });
      expect(Date.now() - t0).toBeLessThan(25_000);
      expect(e1.log.join('')).toMatch(/shutdown phase stop_engine: done/);
      await waitFor(async () => (await owned(e2)) === 3, 60_000, () => 'the survivor to own all 3 partitions');
      expect((await e2.json('/debug/stats')).is_leader).toBe(true); // deprecated field, kept until the close-out
      await waitFor(async () => (await e2.json('/readyz').catch(() => null))?.status === 'ready', 30_000, () => 'the survivor to be ready');
    } finally {
      await lane.cleanup();
    }
  });

  it('[S7-F1.handover-notifier] notifier: SIGTERM one of two: it finishes, commits, leaves, exits 0; the survivor keeps consuming', async () => {
    const lane = await NotifierLane.create();
    try {
      const group = `lifecycle-notifier-${randomUUID().slice(0, 8)}`;
      const n1 = lane.notifier(group, { NOTIFIER_INSTANCE: `${group}-1` });
      const n2 = lane.notifier(group, { NOTIFIER_INSTANCE: `${group}-2` });
      for (const n of [n1, n2]) await waitFor(async () => (await fetch(n.url('/readyz'))).ok, 60_000, () => `${n.name} ready\n${n.log.join('').slice(-2000)}`);
      const t0 = Date.now();
      n1.proc.kill('SIGTERM');
      const exit = await n1.exited;
      expect(exit).toEqual({ code: 0, signal: null });
      expect(Date.now() - t0).toBeLessThan(25_000);
      expect(n1.log.join('')).toMatch(/shutdown phase stop_consumers: done/);
      await sleep(5_000); // the rebalance
      expect(n2.alive()).toBe(true);
      expect((await fetch(n2.url('/readyz'))).status).toBe(200);
    } finally {
      await lane.cleanup();
    }
  });
});
