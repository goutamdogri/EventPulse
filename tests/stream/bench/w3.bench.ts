// W3 "Late events": the measurement harness. Started by loadtests/k6/stage-4/W3/run.sh through vitest.config.w3.ts
// (vitest only because it resolves the suite's helpers; nothing here is a pass/fail test).
//
// Every run builds the Stage 4 pipeline on throw-away topics (tests/stream/src/pipeline.ts), plus a sink in role
// "late" for the side output:
//   paced producer -> source topic (1 partition) -> processor -> aggregate topic -> sink agg  -> agg_* (Path B)
//                                                 \                             -> late topic -> sink late -> late_events
//                    source topic -> sink raw -> events_raw (+ the Path A views, and the SQL reference reads it)
// It streams RATE on-time events/s for DURATION_S seconds (SPAN_S of event time: 2 h in 2 min by default) and, in
// the part of the stream between LATE_FROM and LATE_TO, injects LATE_N events whose occurred_at is DELAY behind the
// stream's event time at that moment. One run per DELAY level ("0" = a control run with no late events).
//
// After the end of input (flush) it records, per run: what the processor decided for the late events (accepted /
// side output, per window spec), the re-emissions (late_update records), the side output and the late_events rows,
// and how Path A (adds every row of events_raw), Path B (the processor) and the SQL reference differ, per window spec.
// Output (W3_OUT): runs.tsv (one time window per run), summary.tsv (one row per run), runs.jsonl (+ logs on failure).
import { appendFileSync, existsSync, mkdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { fetchAggregates } from '@eventpulse/agg-queries';
import type { AggRow, AggSource } from '@eventpulse/agg-queries';
import { createKafka, encodeEvent, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import { mulberry32, seededUuid } from '../src/fixtures.js';
import type { GoldenEvent } from '../src/golden.js';
import { RANGE, WINDOWS, pipeline, streamEvents } from '../src/pipeline.js';
import type { Pipeline } from '../src/pipeline.js';
import { fullyCommitted, groupOffsets, metricValue, sleep, spawnChSink, waitChSinkReady, waitFor } from '../src/processes.js';
import type { ChSinkProcess } from '../src/processes.js';

const env = process.env;
const num = (k: string, d: number) => (env[k] === undefined || env[k] === '' ? d : Number(env[k]));
const list = (k: string, d: string) => (env[k] || d).split(/[\s,]+/).filter(Boolean);

const OUT = env.W3_OUT ?? '';
const REPS = num('REPS', 3);
const RATE = num('RATE', 1000);
const DURATION_S = num('DURATION_S', 120);
const SPAN_S = num('SPAN_S', 7200);
const LATE_N = num('LATE_N', 300);
const LATE_FROM = num('LATE_FROM', 0.625);
const LATE_TO = num('LATE_TO', 0.917);
const DELAYS = list('DELAYS', '0 5s 1m 5m 1h');
const METRICS_PORT = env.METRICS_PORT || '8042';
const SEED = num('SEED', 3);
const FROM = '2026-11-28T00:00:00Z';
const TYPES = ['click', 'view', 'buy', 'scroll'];

/** "5s", "1m", "5m", "1h", "0" -> milliseconds. */
function parseDelay(s: string): number {
  const m = /^(\d+(?:\.\d+)?)(ms|s|m|h)?$/.exec(s);
  if (!m) throw new Error(`bad delay "${s}" (use 0, 5s, 1m, 5m, 1h)`);
  return Number(m[1]) * { ms: 1, s: 1000, m: 60_000, h: 3_600_000 }[(m[2] ?? 'ms') as 'ms' | 's' | 'm' | 'h'];
}

interface Cell {
  run: number;
  rep: number;
  delay: string;
  delayMs: number;
}

/** Every delay level once per repeat, in an order rotated by one per repeat. */
function plan(): Cell[] {
  const cells: Cell[] = [];
  for (let rep = 1; rep <= REPS; rep++) {
    const k = (rep - 1) % DELAYS.length;
    for (const d of [...DELAYS.slice(k), ...DELAYS.slice(0, k)]) cells.push({ run: 0, rep, delay: d, delayMs: parseDelay(d) });
  }
  return cells.map((c, i) => ({ ...c, run: i + 1 }));
}

/** The stream, and the late events with the on-time position after which each one is produced. */
function input(tenant: string, delayMs: number) {
  const n = RATE * DURATION_S;
  const events = streamEvents(tenant, n, FROM, SPAN_S, SEED);
  const t0 = Date.parse(FROM);
  const rand = mulberry32(SEED + 77);
  const count = delayMs > 0 ? LATE_N : 0;
  const late: { after: number; event: GoldenEvent }[] = Array.from({ length: count }, (_, k) => {
    const after = Math.floor((LATE_FROM + ((LATE_TO - LATE_FROM) * k) / count) * n);
    const base = t0 + Math.floor((after / n) * SPAN_S * 1000); // the stream's event time at that position (no jitter)
    const occurred = base - delayMs;
    return {
      after,
      event: {
        event_id: seededUuid(rand),
        tenant_id: tenant,
        type: TYPES[k % TYPES.length],
        occurred_at: new Date(occurred).toISOString(),
        received_at: new Date(base + 300).toISOString(),
        payload: { value: 1 },
      },
    };
  });
  return { events, late, total: events.length + late.length };
}

/** One producer for the run; RATE events/s in 100 ms steps. Each late event goes right after its on-time position. */
async function produceStream(topic: string, ev: ReturnType<typeof input>) {
  const producer = createKafka({ ...loadKafkaClientConfig(env, 'w3-producer'), logLevel: 'error' }).producer({ kafkaJS: { acks: -1, idempotent: true }, 'linger.ms': 5 } as any);
  await producer.connect();
  const encode = (e: GoldenEvent) => {
    const enc = encodeEvent({
      tenantId: e.tenant_id,
      event: { event_id: e.event_id, type: e.type, occurred_at: e.occurred_at, schema_version: 1, payload: e.payload },
      receivedAt: new Date(e.received_at),
      requestId: 'w3',
      keyMode: 'event',
    });
    return { key: enc.key, value: enc.value, headers: enc.headers };
  };
  const t0 = Date.now();
  let sent = 0;
  let nextLate = 0;
  try {
    while (sent < ev.events.length) {
      const due = Math.min(ev.events.length, Math.floor(((Date.now() - t0) / 1000) * RATE));
      if (due > sent) {
        // A late event goes right after the on-time event at its position, inside the batch: appended at the end it
        // would meet a watermark up to one batch (100 ms = 6 s of event time) further on than intended.
        const batch: ReturnType<typeof encode>[] = [];
        for (let i = sent; i < due; i++) {
          batch.push(encode(ev.events[i]));
          while (nextLate < ev.late.length && ev.late[nextLate].after <= i) batch.push(encode(ev.late[nextLate++].event));
        }
        await producer.send({ topic, messages: batch });
        sent = due;
      }
      await sleep(100);
    }
  } finally {
    await producer.disconnect();
  }
}

/** Windows of two sources that differ in their count, and the total count difference (a - b). */
function diff(a: AggRow[], b: AggRow[]) {
  const key = (r: AggRow) => `${r.type}|${r.windowStart}`;
  const ma = new Map(a.map((r) => [key(r), r.cnt]));
  const mb = new Map(b.map((r) => [key(r), r.cnt]));
  let windows = 0;
  let cnt = 0;
  for (const k of new Set([...ma.keys(), ...mb.keys()])) {
    const d = (ma.get(k) ?? 0) - (mb.get(k) ?? 0);
    if (d !== 0) windows++;
    cnt += d;
  }
  return { windows, cnt };
}

const short = (w: string) => (w === '5m_s1m' ? '5m' : w);
const RUNS_COLS = ['run', 'rep', 'delay', 'start_epoch', 'stream_epoch', 'late_from_epoch', 'late_to_epoch', 'end_epoch', 'status'];
const SUMMARY_COLS = [
  'run', 'rep', 'delay', 'status', 'events', 'late_sent', 'late_accepted', 'late_side_output',
  ...WINDOWS.flatMap((w) => [`acc_${short(w)}`, `rej_${short(w)}`]),
  'side_output', 'late_rows', 'late_update', ...WINDOWS.map((w) => `reemit_${short(w)}`), 'early', 'final', 'agg_records',
  ...WINDOWS.flatMap((w) => [`ab_win_${short(w)}`, `ab_cnt_${short(w)}`]),
  ...WINDOWS.flatMap((w) => [`rb_win_${short(w)}`, `rb_cnt_${short(w)}`]),
  ...WINDOWS.map((w) => `ra_win_${short(w)}`),
  'fired_1m', 'evicted_1m',
];
const fmt = (v: unknown) => (v === undefined || v === null ? '' : typeof v === 'number' ? (Number.isInteger(v) ? String(v) : v.toFixed(3)) : String(v));
const row = (cols: string[], o: Record<string, unknown>) => `${cols.map((c) => fmt(o[c])).join('\t')}\n`;

const cells = plan();

beforeAll(() => {
  if (!OUT) throw new Error('W3_OUT is not set (run loadtests/k6/stage-4/W3/run.sh)');
  mkdirSync(OUT, { recursive: true });
  if (!existsSync(join(OUT, 'runs.tsv'))) writeFileSync(join(OUT, 'runs.tsv'), `${RUNS_COLS.join('\t')}\n`);
  if (!existsSync(join(OUT, 'summary.tsv'))) writeFileSync(join(OUT, 'summary.tsv'), `${SUMMARY_COLS.join('\t')}\n`);
  writeFileSync(join(OUT, 'plan.tsv'), `run\trep\tdelay\tdelay_ms\n${cells.map((c) => `${c.run}\t${c.rep}\t${c.delay}\t${c.delayMs}`).join('\n')}\n`);
});

describe('W3 late events', () => {
  it.each(cells.map((c) => [`#${c.run} rep ${c.rep} delay ${c.delay}`, c] as const))('%s', async (_name, c) => {
    const r: Record<string, unknown> = { run: c.run, rep: c.rep, delay: c.delay };
    const startEpoch = Math.floor(Date.now() / 1000);
    let streamEpoch: number | undefined;
    let p: Pipeline | undefined;
    let lateSink: ChSinkProcess | undefined;
    try {
      p = await pipeline({ tag: 'w3', partitions: 1, processorEnv: { EARLY_EMIT: 'true', EARLY_EMIT_INTERVAL_MS: '1000', LAG_POLL_MS: '1000', METRICS_PORT } });
      const lateGroup = `w3-late-${p.id}`;
      lateSink = spawnChSink({ SINK_ROLES: 'late', LATE_TOPIC: p.topics.late, AGG_TOPIC: p.topics.agg, LATE_GROUP_ID: lateGroup, DLQ_TOPIC: p.topics.dlq, CH_FLUSH_INTERVAL_MS: '300' });
      await waitChSinkReady(lateSink);
      const ev = input(p.tenant, c.delayMs);
      r.events = ev.total;
      r.late_sent = ev.late.length;
      streamEpoch = Math.floor(Date.now() / 1000);
      await produceStream(p.topics.src, ev);
      await p.settle(ev.total);
      await waitFor(async () => fullyCommitted(lateGroup, p!.topics.late), 60_000, 'late sink drained');

      const m = await p.proc.metrics();
      r.late_accepted = metricValue(m, 'ep_processor_late_events_total', { outcome: 'accepted' });
      r.late_side_output = metricValue(m, 'ep_processor_late_events_total', { outcome: 'side_output' });
      for (const w of WINDOWS) {
        r[`acc_${short(w)}`] = metricValue(m, 'ep_processor_late_windows_total', { window: w, outcome: 'accepted' });
        r[`rej_${short(w)}`] = metricValue(m, 'ep_processor_late_windows_total', { window: w, outcome: 'rejected' });
        r[`reemit_${short(w)}`] = metricValue(m, 'ep_processor_reemits_total', { window: w });
      }
      r.side_output = metricValue(m, 'ep_processor_side_output_total');
      r.late_update = metricValue(m, 'ep_processor_emits_total', { kind: 'late_update' });
      r.early = metricValue(m, 'ep_processor_emits_total', { kind: 'early' });
      r.final = metricValue(m, 'ep_processor_emits_total', { kind: 'final' });
      r.fired_1m = metricValue(m, 'ep_processor_fired_windows_total', { window: '1m' });
      r.evicted_1m = metricValue(m, 'ep_processor_evicted_windows_total', { window: '1m' });
      r.late_rows = Number((await p.ch.query<{ n: string }>('SELECT count() AS n FROM late_events FINAL WHERE tenant_id = {t:String}', { t: p.tenant }))[0]?.n ?? 0);
      r.agg_records = (await groupOffsets(p.groups.agg, p.topics.agg)).reduce((s, x) => s + Number(x.end), 0);

      for (const w of WINDOWS) {
        const q = { tenant: p.tenant, window: w, ...RANGE };
        const [ref, a, b] = await Promise.all((['reference', 'path-a', 'path-b'] as AggSource[]).map((s) => fetchAggregates(p!.ch, s, q)));
        const ab = diff(a, b);
        const rb = diff(ref, b);
        r[`ab_win_${short(w)}`] = ab.windows;
        r[`ab_cnt_${short(w)}`] = ab.cnt;
        r[`rb_win_${short(w)}`] = rb.windows;
        r[`rb_cnt_${short(w)}`] = rb.cnt;
        r[`ra_win_${short(w)}`] = diff(ref, a).windows;
      }
      r.status = 'OK';
    } catch (e) {
      r.status = 'ERROR';
      r.error = (e as Error).message.slice(0, 2000);
      r.log = p?.proc.log.join('').slice(-4000);
    } finally {
      if (lateSink && lateSink.proc.exitCode === null) {
        lateSink.proc.kill('SIGKILL');
        await lateSink.exited;
      }
      await p?.close().catch(() => undefined);
    }
    const endEpoch = Math.floor(Date.now() / 1000);
    const lateWindow = streamEpoch === undefined || c.delayMs === 0 ? {} : { late_from_epoch: streamEpoch + Math.round(LATE_FROM * DURATION_S), late_to_epoch: streamEpoch + Math.round(LATE_TO * DURATION_S) };
    appendFileSync(join(OUT, 'runs.tsv'), row(RUNS_COLS, { ...r, start_epoch: startEpoch, stream_epoch: streamEpoch, ...lateWindow, end_epoch: endEpoch }));
    appendFileSync(join(OUT, 'summary.tsv'), row(SUMMARY_COLS, r));
    appendFileSync(join(OUT, 'runs.jsonl'), `${JSON.stringify({ ...r, start_epoch: startEpoch, end_epoch: endEpoch })}\n`);
    console.log(`[w3] #${c.run} delay ${c.delay}: ${r.status} accepted=${fmt(r.late_accepted)} side=${fmt(r.side_output)} late_update=${fmt(r.late_update)} A-B cnt=${fmt(r.ab_cnt_1m)}/${fmt(r.ab_cnt_1h)}/${fmt(r.ab_cnt_5m)}`);
    await sleep(num('GAP_S', 5) * 1000);
  });
});
