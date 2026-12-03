// S4-F5 e2e, the central proof: RECOVERY EQUIVALENCE. After a crash, the restart restores the last checkpoint and
// replays what came after it; Path B (agg_* FINAL) must equal a run that never crashed, in every window spec.
// Records published after the last checkpoint are published AGAIN (same key, same version) and the sink replaces
// them: counted, and > 0 where the protocol says so.
//
//   crash points (processor:*)   ONE source partition, with events late beyond the lateness (side output): within a
//                                partition the replay is deterministic, so Path B equals the baseline run EXACTLY
//   random SIGKILLs              THREE partitions, no late events: Path B equals the SQL reference
// Why not late events across partitions: after a restart the partitions catch up at different speeds, so the global
// watermark (their minimum) lags the fastest one, and an event that a live, lock-step run declared late beyond the
// policy can be accepted during the catch-up (docs/design/processor.md, the cross-partition caveat). That is true of
// any backlog, not of checkpoints; per partition, the engine's own floor keeps an evicted window evicted.
import { mkdirSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { randomUUID } from 'node:crypto';
import { compareAggs, fetchAggregates } from '@eventpulse/agg-queries';
import type { AggRow } from '@eventpulse/agg-queries';
import { pointsOf } from '@eventpulse/fault-injector';
import { WINDOWS, pipeline, streamEvents } from '../src/pipeline.js';
import type { Pipeline } from '../src/pipeline.js';
import { groupOffsets, metricValue, produceGolden, readTopic, sleep } from '../src/processes.js';
import type { GoldenEvent } from '../src/golden.js';

const RECOVERY_SLO_MS = 30_000;
const RANGE = { from: '2026-11-27T22:00:00Z', to: '2026-11-28T05:00:00Z' };
const ENV = { EARLY_EMIT: 'true', EARLY_EMIT_INTERVAL_MS: '100', CHECKPOINT_INTERVAL_MS: '300', CONSUMER_MAX_BATCH_SIZE: '60', CONSUMER_SESSION_TIMEOUT_MS: '10000' };
const measurements: Record<string, unknown>[] = [];
const pipes: Pipeline[] = [];
afterEach(async () => {
  for (const p of pipes.splice(0)) await p.close();
});
afterAll(() => {
  mkdirSync(resolve(import.meta.dirname, '../../../docs/generated'), { recursive: true });
  writeFileSync(
    resolve(import.meta.dirname, '../../../docs/generated/recovery-measurements.json'),
    `${JSON.stringify({ generatedAt: new Date().toISOString(), sloMs: RECOVERY_SLO_MS, note: 'tests/stream/test/recovery.e2e-spec.ts: restore + catch-up after a crash, per scenario', scenarios: measurements }, null, 2)}\n`,
  );
});

/** 2400 events over 20 min of event time, plus (withLate) 30 events 14 min late at the 15-minute mark (side output). */
function input(tenant: string, withLate = true) {
  const events = streamEvents(tenant, 2400, '2026-11-28T00:00:00Z', 1200, 81);
  const late: GoldenEvent[] = Array.from({ length: 30 }, (_, i) => ({
    event_id: randomUUID(), tenant_id: tenant, type: 'click', occurred_at: new Date(Date.parse('2026-11-28T00:01:00Z') + i * 1000).toISOString(), received_at: '2026-11-28T00:15:00.000Z', payload: { value: 1 },
  })).slice(0, withLate ? 30 : 0);
  return { events, late, total: events.length + late.length };
}

/** Produce the input in 20 paced chunks (the processor works while it arrives), the late events after chunk 15. */
async function produceStream(p: Pipeline, ev: ReturnType<typeof input>) {
  const chunk = ev.events.length / 20;
  for (let i = 0; i < 20; i++) {
    await produceGolden(p.topics.src, ev.events.slice(i * chunk, (i + 1) * chunk));
    if (i === 15 && ev.late.length > 0) await produceGolden(p.topics.src, ev.late);
    await sleep(150);
  }
}

/** Path B rows of every window spec (tenant-free, comparable across pipelines). */
async function pathB(p: Pipeline): Promise<Record<string, AggRow[]>> {
  return Object.fromEntries(await Promise.all(WINDOWS.map(async (w) => [w, await fetchAggregates(p.ch, 'path-b', { tenant: p.tenant, window: w, ...RANGE })] as const)));
}

/** Aggregate records on the output topic sharing (key, version) with another one: re-emissions after a restore. */
async function duplicateEmissions(p: Pipeline) {
  const total = (await groupOffsets(p.groups.agg, p.topics.agg)).reduce((s, x) => s + Number(x.end), 0);
  const recs = await readTopic(p.topics.agg, 30_000, (r) => r.length >= total);
  const seen = new Set<string>();
  let dups = 0;
  for (const r of recs) {
    const k = `${r.key}@${r.headers.version}`;
    if (seen.has(k)) dups++;
    else seen.add(k);
  }
  return { records: recs.length, duplicates: dups };
}

let baseline: Record<string, AggRow[]>;

beforeAll(async () => {
  const p = await pipeline({ tag: 'recovbase', partitions: 1, processorEnv: ENV });
  try {
    const ev = input(p.tenant);
    await produceStream(p, ev);
    await p.settle(ev.total);
    baseline = await pathB(p);
    // Sanity: the 1h windows (nothing late for them) equal the SQL reference; the 1m / 5m ones miss the late events.
    expect((await p.diffs('path-b'))['1h']).toEqual([]);
    expect(metricValue(await p.proc.metrics(), 'ep_processor_side_output_total')).toBe(ev.late.length);
  } finally {
    await p.close();
  }
}, 240_000);

const NTH: Record<string, number> = {
  'processor:after-update': 6,
  'processor:before-checkpoint': 4,
  'processor:during-checkpoint': 4,
  'processor:after-checkpoint-before-emit': 2,
  'processor:after-emit-before-checkpoint': 6,
  'processor:after-side-output-before-checkpoint': 1,
};

async function runWithCrash(name: string, crash: { point: string } | { afterMs: number }) {
  const atPoint = 'point' in crash;
  const faults: Record<string, string> = atPoint ? { DEBUG_FAULTS: 'true', FAULTS: `${crash.point}@${NTH[crash.point]}` } : {};
  const partitions = atPoint ? 1 : 3;
  const p = await pipeline({ tag: 'recov', partitions, processorEnv: { ...ENV, ...faults } });
  pipes.push(p);
  const ev = input(p.tenant, atPoint);
  const producing = produceStream(p, ev);
  const first = p.proc;
  if ('afterMs' in crash) {
    await sleep(crash.afterMs);
    first.proc.kill('SIGKILL');
  }
  const exit = await Promise.race([first.exited, sleep(60_000).then(() => null)]);
  expect(exit?.signal, `${name}: did not die\n${first.log.join('').slice(-3000)}`).toBe('SIGKILL');
  if ('point' in crash) expect(first.log.join('')).toContain(`CRASH_AT=${crash.point}`);

  const t0 = Date.now();
  const second = await p.startProcessor({ DEBUG_FAULTS: 'false', FAULTS: '' });
  await producing;
  await p.settle(ev.total);
  const st = await second.stats();
  const parts = Object.values(st.partitions as Record<string, { checkpoint: { restoredFrom?: unknown; recovery: { doneMs: number | null } | null } }>);
  const recoveryMs = Math.max(0, ...parts.map((x) => x.checkpoint.recovery?.doneMs ?? 0));
  const m = await second.metrics();
  if (atPoint) {
    const got = await pathB(p);
    for (const w of WINDOWS) expect(compareAggs(baseline[w], got[w], { tolerance: 1e-9 }).diffs, `${name}: window ${w} vs the run without a crash`).toEqual([]);
    expect(metricValue(m, 'ep_processor_side_output_total')).toBeLessThanOrEqual(ev.late.length); // the restarted process' share
  } else {
    const d = await p.diffs('path-b');
    for (const w of WINDOWS) expect(d[w], `${name}: window ${w} vs the SQL reference`).toEqual([]);
  }
  const emissions = await duplicateEmissions(p);
  const result = {
    scenario: name,
    partitions,
    restoredPartitions: metricValue(m, 'ep_processor_restore_total', { outcome: 'restored' }),
    freshPartitions: metricValue(m, 'ep_processor_restore_total', { outcome: 'fresh' }),
    replayedRecords: metricValue(m, 'ep_processor_replayed_events_total'),
    recoveryMs,
    restartToSettledMs: Date.now() - t0,
    duplicateEmissions: emissions.duplicates,
    aggregateRecords: emissions.records,
    fenced: metricValue(m, 'ep_processor_checkpoints_total', { outcome: 'fenced' }),
  };
  measurements.push(result);
  expect(result.recoveryMs).toBeLessThan(RECOVERY_SLO_MS);
  expect(result.fenced).toBe(0);
  return result;
}

describe('recovery equivalence: crash, restore, replay = never crashed', () => {
  it('[G14.points-covered] every processor crash point is covered here', () => {
    expect(pointsOf('processor').map((x) => x.name).sort()).toEqual(Object.keys(NTH).sort());
  });

  it.each(Object.keys(NTH))('[G14.crash-point] %s', async (point) => {
    const r = await runWithCrash(point, { point });
    expect(r.restoredPartitions + r.freshPartitions).toBe(1);
    if (point === 'processor:after-emit-before-checkpoint') expect(r.duplicateEmissions).toBeGreaterThan(0); // replacement absorbed them
    if (point === 'processor:after-checkpoint-before-emit') expect(r.restoredPartitions).toBeGreaterThan(0);
  });

  it.each([900, 1700, 2600])('[G14.random-kill] a SIGKILL at a random moment (%i ms into the stream), 3 partitions: equal to the reference', async (ms) => {
    const jitter = Math.floor(Math.random() * 400);
    const r = await runWithCrash(`random kill at ${ms + jitter} ms`, { afterMs: ms + jitter });
    expect(r.restoredPartitions + r.freshPartitions).toBe(3);
  });
});
