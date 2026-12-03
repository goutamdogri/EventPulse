// S4-F3 e2e: the watermark and lateness policy of the REAL processor, the side output topic, and sink-clickhouse role
// "late" writing late_events. Throw-away topics and groups; defaults out-of-orderness 10 s, lateness 2 min.
import { randomUUID } from 'node:crypto';
import { Ch, loadChConfig } from '@eventpulse/clickhouse';
import {
  createTopic,
  deleteTopic,
  metricValue,
  processedEvents,
  produceGolden,
  produceToPartition,
  readTopic,
  sleep,
  spawnChSink,
  spawnProcessor,
  timeline,
  waitChSinkReady,
  waitFor,
  waitProcessorReady,
} from '../src/processes.js';
import type { ChSinkProcess, ProcessorProcess } from '../src/processes.js';
import type { GoldenEvent } from '../src/golden.js';

const ch = new Ch(loadChConfig(process.env, 'stream-late'));
const procs: (ChSinkProcess | ProcessorProcess)[] = [];
const topics: string[] = [];
const MIN = 60_000;

afterEach(async () => {
  for (const p of procs.splice(0)) {
    if (p.proc.exitCode === null && p.proc.signalCode === null) p.proc.kill('SIGKILL');
    await p.exited;
  }
});
afterAll(async () => {
  for (const t of topics) await deleteTopic(t);
  await ch.close();
});

async function topicsFor(partitions: number) {
  const src = await createTopic(partitions);
  const late = await createTopic(partitions);
  const dlq = await createTopic(1);
  const agg = await createTopic(partitions);
  topics.push(src, late, dlq, agg);
  return { src, late, dlq, agg, id: randomUUID().slice(0, 8) };
}

const at = (tenant: string, iso: string, value: number): GoldenEvent => ({ event_id: randomUUID(), tenant_id: tenant, type: 'click', occurred_at: iso, received_at: new Date().toISOString(), payload: { value } });
const window1m = async (p: ProcessorProcess, tenant: string, startIso: string) => (await p.state({ tenant, window: '1m' })).find((r) => r.windowStart === Date.parse(startIso));

describe('late events: within the lateness they update, beyond it they go to the side output and late_events', () => {
  it('[G12.lateness][G13.side-output] 5 s and 1 min behind the watermark: counted; 3 min and 1 h behind: side output with lateness and rejected windows', async () => {
    const t = await topicsFor(1);
    const tenant = `late_${t.id}`;
    const proc = spawnProcessor({ CONSUMER_TOPIC: t.src, CONSUMER_GROUP_ID: `late-proc-${t.id}`, DLQ_TOPIC: t.dlq, LATE_TOPIC: t.late, AGG_TOPIC: t.agg });
    const sink = spawnChSink({ SINK_ROLES: 'late', LATE_TOPIC: t.late, AGG_TOPIC: t.agg, LATE_GROUP_ID: `late-sink-${t.id}`, DLQ_TOPIC: t.dlq, CH_FLUSH_INTERVAL_MS: '300' });
    procs.push(proc, sink);
    await Promise.all([waitProcessorReady(proc), waitChSinkReady(sink)]);

    // One event every 6 s from 00:00:00 to 00:10:00: the watermark ends at 00:10:00 - 10 s = 00:09:50.
    const base = timeline(tenant, '2026-11-28T00:00:00Z', 101, 6);
    await produceGolden(t.src, base);
    await waitFor(async () => (await processedEvents(proc)) === base.length, 60_000, 'base processed');
    await waitFor(async () => (await proc.stats()).watermark.global === Date.parse('2026-11-28T00:09:50Z'), 20_000, 'watermark at 00:09:50');

    const late = [
      at(tenant, '2026-11-28T00:09:45Z', 1), // 5 s behind: its 1m window [00:09, 00:10) is still open
      at(tenant, '2026-11-28T00:08:50Z', 2), // 1 min behind: [00:08, 00:09) fired, kept until 00:11 -> updated
      at(tenant, '2026-11-28T00:06:50Z', 4), // 3 min behind: [00:06, 00:07) evicted at 00:09 -> rejected; 1h counts it
      at(tenant, '2026-11-27T23:09:50Z', 8), // 1 h behind: every window long evicted
    ];
    await produceGolden(t.src, late);
    await waitFor(async () => (await processedEvents(proc)) === base.length + late.length, 30_000, 'late events processed');

    // Within the policy: merged.
    expect(await window1m(proc, tenant, '2026-11-28T00:09:00Z')).toMatchObject({ cnt: 11, fired: false });
    expect(await window1m(proc, tenant, '2026-11-28T00:08:00Z')).toMatchObject({ cnt: 11, fired: true });
    // Beyond: the evicted window is not recreated, nothing is counted into it.
    expect(await window1m(proc, tenant, '2026-11-28T00:06:00Z')).toBeUndefined();
    const hour = (await proc.state({ tenant, window: '1h' })).find((r) => r.windowStart === Date.parse('2026-11-28T00:00:00Z'))!;
    expect(hour.cnt).toBe(101 + 3); // the base, +5 s, +1 min and the 3 min event (its 1h window is open)
    expect((await proc.state({ tenant, window: '1h' })).find((r) => r.windowStart === Date.parse('2026-11-27T23:00:00Z'))).toBeUndefined();

    // The side output: exactly the two events beyond the policy, once each.
    const side = await readTopic(t.late, 15_000, (r) => r.length >= 2);
    expect(side).toHaveLength(2);
    expect(side.map((r) => r.key).sort()).toEqual([`${tenant}|${late[2].event_id}`, `${tenant}|${late[3].event_id}`].sort());

    // late_events (sink-clickhouse role late): the decoded records, with lateness and the windows that rejected them.
    await waitFor(async () => (await ch.query('SELECT 1 FROM late_events FINAL WHERE tenant_id = {t:String}', { t: tenant })).length === 2, 30_000, 'late_events rows');
    const rows = await ch.query<{ event_id: string; lateness_ms: string; rejected_windows: string[]; reason: string; watermark_at: string; value: number }>(
      'SELECT event_id, lateness_ms, rejected_windows, reason, watermark_at, value FROM late_events FINAL WHERE tenant_id = {t:String} ORDER BY lateness_ms',
      { t: tenant },
    );
    expect(rows.map((r) => [r.event_id, Number(r.lateness_ms), [...r.rejected_windows].sort(), r.reason, r.watermark_at, r.value])).toEqual([
      [late[2].event_id, 3 * MIN, ['1m', '5m_s1m'], 'beyond_lateness', '2026-11-28 00:09:50.000', 4],
      [late[3].event_id, 60 * MIN, ['1h', '1m', '5m_s1m'], 'beyond_lateness', '2026-11-28 00:09:50.000', 8],
    ]);

    const m = await proc.metrics();
    expect(metricValue(m, 'ep_processor_late_events_total', { outcome: 'accepted', bucket: '<5m' })).toBe(1); // the 1 min one
    expect(metricValue(m, 'ep_processor_late_events_total', { outcome: 'side_output' })).toBe(2);
    expect(metricValue(m, 'ep_processor_side_output_total', { reason: 'beyond_lateness' })).toBe(2);
    expect(metricValue(m, 'ep_processor_fired_windows_total', { window: '1m' })).toBeGreaterThanOrEqual(9);
    expect(metricValue(m, 'ep_processor_evicted_windows_total', { window: '1m' })).toBeGreaterThanOrEqual(7);
    expect(metricValue(m, 'ep_processor_watermark_ms', { scope: 'global' })).toBe(Date.parse('2026-11-28T00:09:50Z'));
  });

  it('[G13.replay] the side output survives replay: the same late records (same keys) and late_events keeps one row each', async () => {
    const t = await topicsFor(1);
    const tenant = `latereplay_${t.id}`;
    const base = timeline(tenant, '2026-11-28T00:00:00Z', 101, 6);
    const old = [at(tenant, '2026-11-27T23:30:00Z', 3)];
    await produceGolden(t.src, base);
    await produceGolden(t.src, old);
    const sink = spawnChSink({ SINK_ROLES: 'late', LATE_TOPIC: t.late, AGG_TOPIC: t.agg, LATE_GROUP_ID: `late-sink-${t.id}`, DLQ_TOPIC: t.dlq, CH_FLUSH_INTERVAL_MS: '300' });
    procs.push(sink);
    for (let run = 0; run < 2; run++) {
      // a fresh group each run: the whole topic is processed again (a replay / backfill of the processor)
      const proc = spawnProcessor({ CONSUMER_TOPIC: t.src, CONSUMER_GROUP_ID: `late-proc-${t.id}-${run}`, DLQ_TOPIC: t.dlq, LATE_TOPIC: t.late, AGG_TOPIC: t.agg });
      procs.push(proc);
      await waitFor(async () => (await processedEvents(proc)) === 102, 60_000, `run ${run}`);
      await proc.stop();
    }
    const side = await readTopic(t.late, 15_000, (r) => r.length >= 2);
    expect(side).toHaveLength(2);
    expect(new Set(side.map((r) => r.key)).size).toBe(1);
    await waitChSinkReady(sink);
    await waitFor(async () => (await ch.query('SELECT 1 FROM late_events WHERE tenant_id = {t:String}', { t: tenant })).length >= 1, 30_000, 'stored');
    await sleep(1000);
    const final = await ch.query<{ n: string }>('SELECT count() AS n FROM late_events FINAL WHERE tenant_id = {t:String}', { t: tenant });
    expect(Number(final[0].n)).toBe(1);
  });
});

describe('idle partitions and the global watermark', () => {
  // p1 stops at 00:00:30 (watermark 00:00:20) while p0 KEEPS receiving events (a trickle, one per 200 ms, event time
  // +1 s each), as in the plan: "stop producing to one partition while traffic continues on the others".
  // (If EVERY partition goes silent, the watermark holds: the default IDLE_ADVANCE=off, see docs/design/processor.md.)
  async function scenario(env: Record<string, string>) {
    const t = await topicsFor(2);
    const tenant = `idle_${t.id}`;
    await produceToPartition(t.src, 0, timeline(tenant, '2026-11-28T00:00:00Z', 121, 1));
    await produceToPartition(t.src, 1, timeline(`${tenant}_b`, '2026-11-28T00:00:00Z', 31, 1));
    const proc = spawnProcessor({ CONSUMER_TOPIC: t.src, CONSUMER_GROUP_ID: `idle-proc-${t.id}`, DLQ_TOPIC: t.dlq, LATE_TOPIC: t.late, AGG_TOPIC: t.agg, IDLE_TIMEOUT_MS: '2000', ...env });
    procs.push(proc);
    await waitProcessorReady(proc);
    await waitFor(async () => (await processedEvents(proc)) === 152, 60_000, 'processed');
    let next = Date.parse('2026-11-28T00:02:01Z');
    let stop = false;
    const trickle = (async () => {
      while (!stop) {
        await produceToPartition(t.src, 0, [{ ...at(tenant, new Date(next).toISOString(), 1) }]);
        next += 1000;
        await sleep(200);
      }
    })();
    return {
      t,
      tenant,
      proc,
      latestP0: () => next - 1000,
      stopTrickle: async () => {
        stop = true;
        await trickle;
      },
    };
  }

  it('[G12.idle-partition] detection on: the silent, caught-up partition leaves the minimum and windows fire; it rejoins on new events (late_after_idle)', async () => {
    const { t, tenant, proc, latestP0, stopTrickle } = await scenario({});
    try {
      await waitFor(async () => ((await proc.stats()).watermark.global ?? 0) > Date.parse('2026-11-28T00:02:00Z'), 20_000, 'watermark past the idle partition, following p0');
      const st = await proc.stats();
      expect(st.watermark.partitions['1']).toMatchObject({ idle: true, caughtUp: true });
      expect(st.watermark.partitions['0']).toMatchObject({ idle: false });
      expect(st.watermark.global).toBeLessThanOrEqual(latestP0() - 10_000);
      expect(await window1m(proc, tenant, '2026-11-28T00:00:00Z')).toMatchObject({ fired: true });
      expect(metricValue(await proc.metrics(), 'ep_processor_partition_idle', { partition: '1' })).toBe(1);

      // p0 jumps to 00:10:00 (watermark 00:09:50); then p1 (idle, out of the minimum) wakes up with an event from
      // 00:00:10, whose 1m and 5m windows were evicted long ago.
      await stopTrickle();
      await produceToPartition(t.src, 0, timeline(tenant, new Date(latestP0() + 1000).toISOString(), (Date.parse('2026-11-28T00:10:00Z') - latestP0()) / 1000, 1));
      await waitFor(async () => (await proc.stats()).watermark.global === Date.parse('2026-11-28T00:09:50Z'), 30_000, 'p0 at 00:10:00');
      const before = (await proc.stats()).watermark.global;
      await produceToPartition(t.src, 1, [at(`${tenant}_b`, '2026-11-28T00:00:10Z', 1)]);
      const side = await readTopic(t.late, 15_000, (r) => r.length >= 1);
      expect(side).toHaveLength(1);
      expect(side[0].headers.reason).toBe('late_after_idle');
      expect((await proc.stats()).watermark.global).toBeGreaterThanOrEqual(before); // not pulled back
    } finally {
      await stopTrickle();
    }
  });

  it('detection off: the silent partition freezes the watermark, and the windows never fire (W4)', async () => {
    const { tenant, proc, stopTrickle } = await scenario({ WATERMARK_IDLE_DETECTION: 'false' });
    try {
      await sleep(4000); // twice the idle timeout, with p0 still moving
      const st = await proc.stats();
      expect(st.watermark.global).toBe(Date.parse('2026-11-28T00:00:20Z'));
      expect(st.watermark.partitions['1']).toMatchObject({ idle: false, caughtUp: true });
      expect(await window1m(proc, tenant, '2026-11-28T00:00:00Z')).toMatchObject({ fired: false });
    } finally {
      await stopTrickle();
    }
  });
});

describe('more than one processor in a group WITHOUT checkpoints (no watermark sharing)', () => {
  it('each instance warns that its watermark ignores the partitions it does not own', async () => {
    const t = await topicsFor(2);
    const env = { CONSUMER_TOPIC: t.src, CONSUMER_GROUP_ID: `multi-proc-${t.id}`, DLQ_TOPIC: t.dlq, LATE_TOPIC: t.late, AGG_TOPIC: t.agg, CONSUMER_SESSION_TIMEOUT_MS: '10000', CHECKPOINT_ENABLED: 'false' };
    const a = spawnProcessor(env);
    const b = spawnProcessor(env);
    procs.push(a, b);
    await Promise.all([waitProcessorReady(a), waitProcessorReady(b)]);
    await waitFor(async () => (await a.stats()).assigned.length === 1 && (await b.stats()).assigned.length === 1, 60_000, 'one partition each');
    await waitFor(async () => [a, b].every((p) => p.log.join('').includes('its watermark ignores the others')), 20_000, 'both warned');
    for (const p of [a, b]) {
      expect(metricValue(await p.metrics(), 'ep_processor_watermark_partial')).toBe(1);
      expect((await p.stats()).watermark.partial).toBe(true);
    }
  });
});
