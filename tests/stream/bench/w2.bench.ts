// W2 "Crash the processor mid-window": the measurement harness. Started by loadtests/k6/stage-4/W2/run.sh through
// vitest.config.w2.ts (vitest only because it resolves the suite's helpers; nothing here is a pass/fail test).
//
// Every run builds the whole Stage 4 pipeline on throw-away topics (tests/stream/src/pipeline.ts):
//   paced producer -> source topic (1 partition) -> processor -> aggregate topic -> sink-clickhouse agg -> agg_* tables
// and streams RATE events/s for DURATION_S seconds (event time runs 60x faster: 1 h of events), plus LATE_N events
// far beyond the lateness at 75 % of the stream (side output). The processor runs on METRICS_PORT so that Prometheus
// scrapes it (job eventpulse-processor).
//
//   baseline   no crash: the reference Path B, the checkpoint cost, and a determinism check between repeats
//   point      at CRASH_AT x DURATION, arm one crash point (POST /debug/faults?faults=<point>@1): the next hit kills it
//   sweep      CHECKPOINT_INTERVAL_MS = each of INTERVALS, a plain SIGKILL at a seeded random moment in 40..60 %
//
// After the crash the processor is restarted at once (fault injection off). Per run it records: the downtime, the
// restore and recovery times, the records replayed, the duplicate emissions on the aggregate topic (same key and
// version), the differences of Path B against the baseline in every window spec, and the checkpoint cost before the
// crash. Output (W2_OUT): runs.tsv (one time window per run, for Prometheus), summary.tsv (one row per run),
// runs.jsonl (everything, plus the processor's log tail when a run failed).
import { appendFileSync, existsSync, mkdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { compareAggs, fetchAggregates } from '@eventpulse/agg-queries';
import type { AggRow } from '@eventpulse/agg-queries';
import { createKafka, encodeEvent, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import { mulberry32, seededUuid } from '../src/fixtures.js';
import type { GoldenEvent } from '../src/golden.js';
import { RANGE, WINDOWS, pipeline, streamEvents } from '../src/pipeline.js';
import type { Pipeline } from '../src/pipeline.js';
import { groupOffsets, metricValue, readTopic, sleep } from '../src/processes.js';
import type { ProcessorProcess } from '../src/processes.js';

const env = process.env;
const num = (k: string, d: number) => (env[k] === undefined || env[k] === '' ? d : Number(env[k]));
const list = (k: string, d: string) => (env[k] || d).split(/[\s,]+/).filter(Boolean);

const OUT = env.W2_OUT ?? '';
const REPS = num('REPS', 3);
const RATE = num('RATE', 2000);
const DURATION_S = num('DURATION_S', 60);
const SPAN_S = num('SPAN_S', 3600);
const LATE_N = num('LATE_N', 200);
const CRASH_AT = num('CRASH_AT', 0.5);
const INTERVAL_MS = num('INTERVAL_MS', 5000);
const INTERVALS = list('INTERVALS', '500 2000 5000 15000').map(Number);
const POINTS = list('POINTS', 'after-update before-checkpoint during-checkpoint after-checkpoint-before-emit after-emit-before-checkpoint after-side-output-before-checkpoint');
const PHASES = list('PHASES', 'baseline point sweep');
const METRICS_PORT = env.METRICS_PORT || '8042';
const SESSION_TIMEOUT_MS = env.SESSION_TIMEOUT_MS || '10000';
const HIT_TIMEOUT_MS = num('HIT_TIMEOUT_MS', 40_000);
const SEED = num('SEED', 2);
const FROM = '2026-11-28T00:00:00Z';

interface Cell {
  run: number;
  rep: number;
  phase: 'baseline' | 'point' | 'sweep';
  scenario: string;
  intervalMs: number;
  crashAtS: number | null;
}

/** The plan: per repeat a baseline first, then every point and sweep cell in an order rotated per repeat. */
function plan(): Cell[] {
  const cells: Cell[] = [];
  for (let rep = 1; rep <= REPS; rep++) {
    const rand = mulberry32(SEED * 1000 + rep);
    const rest: Omit<Cell, 'run' | 'rep'>[] = [];
    if (PHASES.includes('point')) for (const pt of POINTS) rest.push({ phase: 'point', scenario: pt, intervalMs: INTERVAL_MS, crashAtS: CRASH_AT * DURATION_S });
    if (PHASES.includes('sweep')) for (const iv of INTERVALS) rest.push({ phase: 'sweep', scenario: 'sigkill', intervalMs: iv, crashAtS: Math.round((0.4 + 0.2 * rand()) * DURATION_S * 10) / 10 });
    const k = rest.length ? ((rep - 1) * 3) % rest.length : 0;
    const order = [...rest.slice(k), ...rest.slice(0, k)];
    if (PHASES.includes('baseline')) cells.push({ run: 0, rep, phase: 'baseline', scenario: 'none', intervalMs: INTERVAL_MS, crashAtS: null });
    for (const c of order) cells.push({ run: 0, rep, ...c });
  }
  return cells.map((c, i) => ({ ...c, run: i + 1 }));
}

const PROC_ENV = (intervalMs: number): Record<string, string> => ({
  EARLY_EMIT: 'true',
  EARLY_EMIT_INTERVAL_MS: '1000',
  CHECKPOINT_INTERVAL_MS: String(intervalMs),
  CONSUMER_SESSION_TIMEOUT_MS: SESSION_TIMEOUT_MS,
  LAG_POLL_MS: '1000',
  METRICS_PORT,
});

/** The stream of one run: RATE x DURATION_S events over SPAN_S of event time, and LATE_N events ~44 min late. */
function input(tenant: string) {
  const events = streamEvents(tenant, RATE * DURATION_S, FROM, SPAN_S, SEED);
  const rand = mulberry32(SEED + 99);
  const lateAt = Math.floor(events.length * 0.75);
  const receivedAt = events[lateAt]?.received_at ?? FROM;
  const late: GoldenEvent[] = Array.from({ length: LATE_N }, (_, i) => ({
    event_id: seededUuid(rand),
    tenant_id: tenant,
    type: 'click',
    occurred_at: new Date(Date.parse(FROM) + 60_000 + i * 1000).toISOString(),
    received_at: receivedAt,
    payload: { value: 1 },
  }));
  return { events, late, lateAt, total: events.length + late.length };
}

/** One producer for the whole run; RATE events/s in 100 ms steps, catching up if a send was slow. */
async function produceStream(topic: string, ev: ReturnType<typeof input>) {
  const producer = createKafka({ ...loadKafkaClientConfig(env, 'w2-producer'), logLevel: 'error' }).producer({ kafkaJS: { acks: -1, idempotent: true }, 'linger.ms': 5 } as any);
  await producer.connect();
  const encode = (e: GoldenEvent) => {
    const enc = encodeEvent({
      tenantId: e.tenant_id,
      event: { event_id: e.event_id, type: e.type, occurred_at: e.occurred_at, schema_version: 1, payload: e.payload },
      receivedAt: new Date(e.received_at),
      requestId: 'w2',
      keyMode: 'event',
    });
    return { key: enc.key, value: enc.value, headers: enc.headers };
  };
  const t0 = Date.now();
  let sent = 0;
  let lateSent = ev.late.length === 0;
  try {
    while (sent < ev.events.length) {
      const due = Math.min(ev.events.length, Math.floor(((Date.now() - t0) / 1000) * RATE));
      if (due > sent) {
        const upTo = lateSent ? due : Math.min(due, ev.lateAt);
        if (upTo > sent) await producer.send({ topic, messages: ev.events.slice(sent, upTo).map(encode) });
        sent = Math.max(sent, upTo);
        if (!lateSent && sent >= ev.lateAt) {
          await producer.send({ topic, messages: ev.late.map(encode) });
          lateSent = true;
        }
      }
      await sleep(100);
    }
  } finally {
    await producer.disconnect();
  }
  return { producedS: (Date.now() - t0) / 1000 };
}

interface Snap {
  at: number;
  events: number;
  ckOk: number;
  ckBytes: number;
  ckSecs: number;
  cpu: number;
  blob: number;
}

async function snap(p: ProcessorProcess): Promise<Snap> {
  const m = await p.metrics();
  return {
    at: Date.now(),
    events: metricValue(m, 'ep_processor_events_total'),
    ckOk: metricValue(m, 'ep_processor_checkpoints_total', { outcome: 'ok' }),
    ckBytes: metricValue(m, 'ep_processor_checkpoint_bytes_total'),
    ckSecs: metricValue(m, 'ep_processor_checkpoint_duration_seconds_sum'),
    cpu: metricValue(m, 'process_cpu_seconds_total'),
    blob: metricValue(m, 'ep_processor_checkpoint_size_bytes'),
  };
}

/** The checkpoint cost between two snapshots of one process. */
function cost(a: Snap, b: Snap) {
  const s = (b.at - a.at) / 1000;
  return {
    ckpts_per_s: (b.ckOk - a.ckOk) / s,
    ckpt_bytes_per_s: (b.ckBytes - a.ckBytes) / s,
    ckpt_busy_pct: ((b.ckSecs - a.ckSecs) / s) * 100,
    cpu_pct: ((b.cpu - a.cpu) / s) * 100,
    events_per_s: (b.events - a.events) / s,
    blob_bytes: b.blob,
  };
}

async function pathB(p: Pipeline): Promise<Record<string, AggRow[]>> {
  return Object.fromEntries(await Promise.all(WINDOWS.map(async (w) => [w, await fetchAggregates(p.ch, 'path-b', { tenant: p.tenant, window: w, ...RANGE })] as const)));
}

/** Records of the aggregate topic, and those sharing (key, version) with an earlier one: re-emissions, per kind. */
async function emissions(p: Pipeline) {
  const total = (await groupOffsets(p.groups.agg, p.topics.agg)).reduce((s, x) => s + Number(x.end), 0);
  const recs = await readTopic(p.topics.agg, 60_000, (r) => r.length >= total);
  const seen = new Set<string>();
  const dup: Record<string, number> = { early: 0, final: 0, late_update: 0 };
  let all = 0;
  for (const r of recs) {
    const k = `${r.key}@${r.headers.version}`;
    if (seen.has(k)) {
      all++;
      dup[r.headers.kind] = (dup[r.headers.kind] ?? 0) + 1;
    } else seen.add(k);
  }
  return { agg_records: recs.length, dup_emissions: all, dup_final: dup.final, dup_early: dup.early, dup_late_update: dup.late_update };
}

const RUNS_COLS = ['run', 'rep', 'phase', 'scenario', 'interval_ms', 'start_epoch', 'crash_epoch', 'ready_epoch', 'end_epoch', 'status'];
const SUMMARY_COLS = [
  'run', 'rep', 'phase', 'scenario', 'interval_ms', 'status', 'events', 'crash_at_s', 'arm_to_crash_ms', 'downtime_ms', 'restore_ms',
  'recovery_ms', 'crash_to_caught_up_ms', 'replayed', 'replay_s', 'agg_records', 'dup_emissions', 'dup_final', 'dup_early', 'dup_late_update',
  'diffs_1m', 'diffs_1h', 'diffs_5m_s1m', 'ref_diffs_1h', 'ckpts_per_s', 'ckpt_bytes_per_s', 'ckpt_busy_pct', 'blob_bytes', 'cpu_pct', 'events_per_s',
  'side_output', 'restored', 'fenced',
];
const fmt = (v: unknown) => (v === undefined || v === null ? '' : typeof v === 'number' ? (Number.isInteger(v) ? String(v) : v.toFixed(3)) : String(v));
const row = (cols: string[], o: Record<string, unknown>) => `${cols.map((c) => fmt(o[c])).join('\t')}\n`;

const cells = plan();
let baseline: Record<string, AggRow[]> | undefined;

beforeAll(() => {
  if (!OUT) throw new Error('W2_OUT is not set (run loadtests/k6/stage-4/W2/run.sh)');
  mkdirSync(OUT, { recursive: true });
  if (!existsSync(join(OUT, 'runs.tsv'))) writeFileSync(join(OUT, 'runs.tsv'), `${RUNS_COLS.join('\t')}\n`);
  if (!existsSync(join(OUT, 'summary.tsv'))) writeFileSync(join(OUT, 'summary.tsv'), `${SUMMARY_COLS.join('\t')}\n`);
  writeFileSync(join(OUT, 'plan.tsv'), `run\trep\tphase\tscenario\tinterval_ms\tcrash_at_s\n${cells.map((c) => `${c.run}\t${c.rep}\t${c.phase}\t${c.scenario}\t${c.intervalMs}\t${c.crashAtS ?? ''}`).join('\n')}\n`);
});

describe('W2 crash the processor mid-window', () => {
  it.each(cells.map((c) => [`#${c.run} rep ${c.rep} ${c.phase} ${c.scenario} ${c.intervalMs}ms`, c] as const))('%s', async (_name, c) => {
    const r: Record<string, unknown> = { run: c.run, rep: c.rep, phase: c.phase, scenario: c.scenario, interval_ms: c.intervalMs, crash_at_s: c.crashAtS };
    const startEpoch = Math.floor(Date.now() / 1000);
    let crashEpoch: number | undefined;
    let readyEpoch: number | undefined;
    let p: Pipeline | undefined;
    const logs: string[] = [];
    try {
      p = await pipeline({ tag: 'w2', partitions: 1, processorEnv: { ...PROC_ENV(c.intervalMs), DEBUG_FAULTS: 'true' } });
      const ev = input(p.tenant);
      r.events = ev.total;
      const first = p.proc;
      const s0 = await snap(first);
      const producing = produceStream(p.topics.src, ev);

      if (c.crashAtS !== null) {
        await sleep(c.crashAtS * 1000 - (Date.now() - s0.at));
        const s1 = await snap(first);
        Object.assign(r, cost(s0, s1));
        const armedAt = Date.now();
        if (c.phase === 'point') {
          const res = await fetch(`http://localhost:${first.port}/debug/faults?faults=${encodeURIComponent(`processor:${c.scenario}`)}@1`, { method: 'POST' });
          if (res.status !== 200) throw new Error(`arming ${c.scenario}: ${res.status} ${await res.text()}`);
        } else first.proc.kill('SIGKILL');
        const exit = await Promise.race([first.exited, sleep(HIT_TIMEOUT_MS).then(() => null)]);
        if (!exit) {
          r.status = 'NOT_HIT';
          first.proc.kill('SIGKILL');
          await first.exited;
        } else if (c.phase === 'point' && !first.log.join('').includes(`CRASH_AT=processor:${c.scenario}`)) {
          r.status = 'WRONG_EXIT';
        }
        const crashedAt = Date.now();
        crashEpoch = Math.floor(crashedAt / 1000);
        r.arm_to_crash_ms = crashedAt - armedAt;
        logs.push(first.log.join('').slice(-4000));

        const second = await p.startProcessor({ DEBUG_FAULTS: 'false' });
        const readyAt = Date.now();
        readyEpoch = Math.floor(readyAt / 1000);
        r.downtime_ms = readyAt - crashedAt;
        await producing;
        await p.settle(ev.total);
        const st = await second.stats();
        const parts = Object.values(st.partitions as Record<string, { checkpoint: { recovery: { restoreMs: number | null; doneMs: number | null } | null } }>);
        const rec = parts.map((x) => x.checkpoint.recovery).filter((x) => x !== null);
        r.restore_ms = rec.length ? Math.max(...rec.map((x) => x!.restoreMs ?? 0)) : null;
        r.recovery_ms = rec.length ? Math.max(...rec.map((x) => x!.doneMs ?? 0)) : null;
        if (typeof r.recovery_ms === 'number') r.crash_to_caught_up_ms = (r.downtime_ms as number) + (r.recovery_ms as number);
        const m = await second.metrics();
        r.replayed = metricValue(m, 'ep_processor_replayed_events_total');
        r.replay_s = (r.replayed as number) / RATE;
        r.restored = metricValue(m, 'ep_processor_restore_total', { outcome: 'restored' });
        r.fenced = metricValue(m, 'ep_processor_checkpoints_total', { outcome: 'fenced' });
        r.side_output = metricValue(m, 'ep_processor_side_output_total');
        logs.push(second.log.join('').slice(-4000));
      } else {
        await sleep(CRASH_AT * DURATION_S * 1000 - (Date.now() - s0.at));
        Object.assign(r, cost(s0, await snap(first)));
        await producing;
        await p.settle(ev.total);
        const m = await first.metrics();
        r.side_output = metricValue(m, 'ep_processor_side_output_total');
        r.fenced = metricValue(m, 'ep_processor_checkpoints_total', { outcome: 'fenced' });
        r.ref_diffs_1h = (await p.diffs('path-b'))['1h'].length;
      }

      const got = await pathB(p);
      if (!baseline && c.phase === 'baseline') baseline = got;
      if (baseline) for (const w of WINDOWS) r[`diffs_${w}`] = compareAggs(baseline[w], got[w], { tolerance: 1e-9 }).diffs.length;
      Object.assign(r, await emissions(p));
      r.status ??= 'OK';
    } catch (e) {
      r.status = 'ERROR';
      r.error = (e as Error).message.slice(0, 2000);
      if (p) logs.push(p.proc.log.join('').slice(-4000));
    } finally {
      await p?.close().catch(() => undefined);
    }
    const endEpoch = Math.floor(Date.now() / 1000);
    appendFileSync(join(OUT, 'runs.tsv'), row(RUNS_COLS, { ...r, start_epoch: startEpoch, crash_epoch: crashEpoch, ready_epoch: readyEpoch, end_epoch: endEpoch }));
    appendFileSync(join(OUT, 'summary.tsv'), row(SUMMARY_COLS, r));
    appendFileSync(join(OUT, 'runs.jsonl'), `${JSON.stringify({ ...r, start_epoch: startEpoch, crash_epoch: crashEpoch, ready_epoch: readyEpoch, end_epoch: endEpoch, logs: r.status === 'OK' ? undefined : logs })}\n`);
    console.log(`[w2] #${c.run} ${c.phase} ${c.scenario} ${c.intervalMs}ms: ${r.status} replayed=${fmt(r.replayed)} recovery_ms=${fmt(r.recovery_ms)} dups=${fmt(r.dup_emissions)} diffs=${fmt(r.diffs_1m)}/${fmt(r.diffs_1h)}/${fmt(r.diffs_5m_s1m)}`);
    await sleep(num('GAP_S', 5) * 1000);
  });
});
