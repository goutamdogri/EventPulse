// W4 "Idle and skewed partitions": the measurement harness. Started by loadtests/k6/stage-4/W4/run.sh through
// vitest.config.w4.ts (vitest only because it resolves the suite's helpers; nothing here is a pass/fail test).
//
// Every run builds the Stage 4 pipeline on throw-away topics with a 3-partition source topic
// (tests/stream/src/pipeline.ts) and runs the processor on METRICS_PORT so that Prometheus scrapes it. Event time
// runs SPEED x faster than the wall clock (60x: one event-minute per wall second).
//
//   idle   events go to explicit partitions, RATE events/s spread over 3 partitions. At IDLE_AT the bench stops
//          sending to partition 2; at RESUME_AT partition 2 comes back with a backlog of BACKLOG_N events whose
//          occurred_at covers its silent period (an offline device catching up), then live events again.
//          Variants: off (WATERMARK_IDLE_DETECTION=false), on30 (IDLE_TIMEOUT_MS=30000, the default), on5 (5000).
//   skew   events keyed by tenant (KAFKA_KEY_MODE=tenant, as the API does), 20 tenants. uniform: each tenant 5 %;
//          hot80: one tenant 80 %, the 19 others share 20 %. At SKEW_RATES events/s.
//
// Every second the bench samples /debug/stats and /metrics (watermarks, idle flags, open windows, state, memory,
// lag, finals, busy time per partition) into samples.tsv. Per run it writes one row to summary.tsv, the run's time
// window to runs.tsv, and everything to runs.jsonl.
import { appendFileSync, existsSync, mkdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { fetchAggregates } from '@eventpulse/agg-queries';
import type { AggRow } from '@eventpulse/agg-queries';
import { createKafka, encodeEvent, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import { mulberry32, seededUuid } from '../src/fixtures.js';
import { RANGE, WINDOWS, pipeline } from '../src/pipeline.js';
import type { Pipeline } from '../src/pipeline.js';
import { metricValue, processedEvents, sleep, waitFor } from '../src/processes.js';
import type { ProcessorProcess } from '../src/processes.js';

const env = process.env;
const num = (k: string, d: number) => (env[k] === undefined || env[k] === '' ? d : Number(env[k]));
const list = (k: string, d: string) => (env[k] || d).split(/[\s,]+/).filter(Boolean);

const OUT = env.W4_OUT ?? '';
const REPS = num('REPS', 3);
const PHASES = list('PHASES', 'idle skew');
const SPEED = num('SPEED', 60);
const TYPES_N = num('TYPES', 25);
// idle
const IDLE_VARIANTS = list('IDLE_VARIANTS', 'off on30 on5');
const RATE = num('RATE', 1500);
const IDLE_DURATION_S = num('IDLE_DURATION_S', 120);
const IDLE_AT = num('IDLE_AT', 30);
const RESUME_AT = num('RESUME_AT', 100);
const BACKLOG_N = num('BACKLOG_N', 3000);
// skew
const SKEW_VARIANTS = list('SKEW_VARIANTS', 'uniform hot80');
const SKEW_RATES = list('SKEW_RATES', '2000 8000').map(Number);
const SKEW_DURATION_S = num('SKEW_DURATION_S', 60);
const TENANTS_N = num('TENANTS', 20);
const HOT_SHARE = num('HOT_SHARE', 0.8);

const METRICS_PORT = env.METRICS_PORT || '8042';
const SEED = num('SEED', 4);
const DRAIN_TIMEOUT_S = num('DRAIN_TIMEOUT_S', 300);
const FROM = '2026-11-28T00:00:00Z';
const PARTITIONS = 3;

interface Cell {
  run: number;
  rep: number;
  phase: 'idle' | 'skew';
  variant: string;
  rate: number;
}

/** Per repeat: every idle variant and every skew (variant, rate), in an order rotated by one per repeat. */
function plan(): Cell[] {
  const cells: Cell[] = [];
  for (let rep = 1; rep <= REPS; rep++) {
    const all: Omit<Cell, 'run' | 'rep'>[] = [];
    if (PHASES.includes('idle')) for (const v of IDLE_VARIANTS) all.push({ phase: 'idle', variant: v, rate: RATE });
    if (PHASES.includes('skew')) for (const r of SKEW_RATES) for (const v of SKEW_VARIANTS) all.push({ phase: 'skew', variant: v, rate: r });
    const k = all.length ? (rep - 1) % all.length : 0;
    for (const c of [...all.slice(k), ...all.slice(0, k)]) cells.push({ run: 0, rep, ...c });
  }
  return cells.map((c, i) => ({ ...c, run: i + 1 }));
}

function idleEnv(v: string): Record<string, string> {
  if (v === 'off') return { WATERMARK_IDLE_DETECTION: 'false' };
  const m = /^on(\d+)$/.exec(v);
  if (!m) throw new Error(`unknown idle variant "${v}" (off, on<seconds>)`);
  return { WATERMARK_IDLE_DETECTION: 'true', IDLE_TIMEOUT_MS: String(Number(m[1]) * 1000) };
}

type Msg = { key: string; value: Buffer | string; headers: Record<string, string>; partition?: number };

/** Paced producer. `plan(tauS, dtS)` returns the messages due for the wall-clock slice [tauS, tauS + dtS). */
async function produce(topic: string, durationS: number, slice: (tauS: number, dtS: number) => Msg[]) {
  const producer = createKafka({ ...loadKafkaClientConfig(env, 'w4-producer'), logLevel: 'error' }).producer({ kafkaJS: { acks: -1, idempotent: true }, 'linger.ms': 5 } as any);
  await producer.connect();
  const t0 = Date.now();
  let done = 0; // seconds of the stream already produced
  let sent = 0;
  try {
    while (done < durationS) {
      const now = Math.min(durationS, (Date.now() - t0) / 1000);
      if (now > done) {
        const msgs = slice(done, now - done);
        if (msgs.length > 0) await producer.send({ topic, messages: msgs as any });
        sent += msgs.length;
        done = now;
      }
      await sleep(100);
    }
  } finally {
    await producer.disconnect();
  }
  return sent;
}

/** Fractional carry, so a rate of 1500/s gives exactly 1500 events per second whatever the slice lengths. */
function counter() {
  let carry = 0;
  return (n: number) => {
    carry += n;
    const k = Math.floor(carry);
    carry -= k;
    return k;
  };
}

function encoder(rand: () => number, keyMode: 'tenant' | 'event') {
  return (tenant: string, occurredMs: number, partition?: number): Msg => {
    const enc = encodeEvent({
      tenantId: tenant,
      event: { event_id: seededUuid(rand), type: `type_${String(Math.floor(rand() * TYPES_N)).padStart(2, '0')}`, occurred_at: new Date(occurredMs).toISOString(), schema_version: 1, payload: { value: Math.floor(rand() * 40) / 4 } },
      receivedAt: new Date(occurredMs + 300),
      requestId: 'w4',
      keyMode,
    });
    return { key: enc.key, value: enc.value, headers: enc.headers, ...(partition === undefined ? {} : { partition }) };
  };
}

const evTime = (tauS: number) => Date.parse(FROM) + Math.floor(tauS * SPEED * 1000);

/** One sample per second of the processor's view, appended to samples.tsv and kept for the summary. */
const SAMPLE_COLS = [
  'run', 't_s', 'wm_global', 'wm_p0', 'wm_p1', 'wm_p2', 'idle_p2', 'spread_s', 'open_1m', 'open_5m', 'open_1h', 'state_entries', 'dedup_entries',
  'rss_bytes', 'heap_bytes', 'finals', 'events_p0', 'events_p1', 'events_p2', 'busy_p0', 'busy_p1', 'busy_p2', 'lag_p0', 'lag_p1', 'lag_p2',
];
type Sample = Record<string, number | null>;

async function sample(p: ProcessorProcess, run: number, t0: number): Promise<Sample | null> {
  try {
    const [st, m] = await Promise.all([p.stats(), p.metrics()]);
    const wm = st.watermark as { global: number | null; partitions: Record<string, { watermark: number | null; idle: boolean }> };
    const s: Sample = { run, t_s: Math.round((Date.now() - t0) / 100) / 10, wm_global: wm.global ?? null };
    const pw: number[] = [];
    for (let i = 0; i < PARTITIONS; i++) {
      const x = wm.partitions?.[String(i)];
      s[`wm_p${i}`] = x?.watermark ?? null;
      if (x?.watermark != null && !x.idle) pw.push(x.watermark);
      s[`events_p${i}`] = metricValue(m, 'ep_processor_events_total', { partition: String(i) });
      s[`busy_p${i}`] = metricValue(m, 'ep_processor_partition_busy_seconds_total', { partition: String(i) });
      s[`lag_p${i}`] = metricValue(m, 'ep_processor_consumer_lag', { partition: String(i) });
    }
    s.idle_p2 = wm.partitions?.['2']?.idle ? 1 : 0;
    // how far the minimum lags the fastest partition, in seconds of event time
    s.spread_s = wm.global != null && pw.length > 0 ? (Math.max(...pw) - wm.global) / 1000 : null;
    s.open_1m = metricValue(m, 'ep_processor_open_windows', { window: '1m' });
    s.open_5m = metricValue(m, 'ep_processor_open_windows', { window: '5m_s1m' });
    s.open_1h = metricValue(m, 'ep_processor_open_windows', { window: '1h' });
    s.state_entries = metricValue(m, 'ep_processor_state_entries');
    s.dedup_entries = metricValue(m, 'ep_processor_dedup_entries');
    s.rss_bytes = metricValue(m, 'process_resident_memory_bytes');
    s.heap_bytes = metricValue(m, 'nodejs_heap_size_used_bytes');
    s.finals = metricValue(m, 'ep_processor_emits_total', { kind: 'final' });
    return s;
  } catch {
    return null;
  }
}

function sampler(p: ProcessorProcess, run: number, t0: number, out: Sample[]) {
  let stop = false;
  const loop = (async () => {
    while (!stop) {
      const s = await sample(p, run, t0);
      if (s) {
        out.push(s);
        appendFileSync(join(OUT, 'samples.tsv'), `${SAMPLE_COLS.map((c) => (s[c] == null ? '' : String(s[c]))).join('\t')}\n`);
      }
      await sleep(1000);
    }
  })();
  return async () => {
    stop = true;
    await loop;
  };
}

const maxOf = (xs: Sample[], k: string) => Math.max(0, ...xs.map((s) => s[k] ?? 0));
const lastOf = (xs: Sample[], k: string) => (xs.length ? (xs[xs.length - 1][k] ?? 0) : 0);

/** The largest increase of a counter between two consecutive samples (per ~1 s). */
function maxStep(xs: Sample[], k: string) {
  let best = 0;
  for (let i = 1; i < xs.length; i++) best = Math.max(best, (xs[i][k] ?? 0) - (xs[i - 1][k] ?? 0));
  return best;
}

/** Seconds (wall) during which the global watermark did not move although some partition's did. */
function stuckSeconds(xs: Sample[], fromS: number, toS: number) {
  let stuck = 0;
  for (let i = 1; i < xs.length; i++) {
    const a = xs[i - 1];
    const b = xs[i];
    if ((b.t_s ?? 0) < fromS || (a.t_s ?? 0) > toS) continue;
    const globalMoved = (b.wm_global ?? 0) > (a.wm_global ?? 0);
    const anyMoved = [0, 1, 2].some((p) => (b[`wm_p${p}`] ?? 0) > (a[`wm_p${p}`] ?? 0));
    if (!globalMoved && anyMoved) stuck += (b.t_s ?? 0) - (a.t_s ?? 0);
  }
  return stuck;
}

function diffCnt(a: AggRow[], b: AggRow[]) {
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

const RUNS_COLS = ['run', 'rep', 'phase', 'variant', 'rate', 'start_epoch', 'stream_epoch', 'idle_epoch', 'resume_epoch', 'stream_end_epoch', 'end_epoch', 'status'];
const SUMMARY_COLS = [
  'run', 'rep', 'phase', 'variant', 'rate', 'status', 'events',
  // idle
  'idle_detected_s', 'stuck_s', 'max_spread_s', 'max_open_1m', 'max_open_5m', 'max_state_entries', 'max_dedup_entries', 'max_rss_mb', 'max_heap_mb',
  'max_finals_per_s', 'late_after_idle', 'beyond_lateness', 'backlog_accepted', 'rb_cnt_1m', 'rb_cnt_5m', 'rb_cnt_1h', 'rb_win_1m',
  // skew
  'share_p0', 'share_p1', 'share_p2', 'busy_share_p0', 'busy_share_p1', 'busy_share_p2', 'max_lag_p0', 'max_lag_p1', 'max_lag_p2',
  'top_share', 'top_busy_share', 'top_max_lag', 'other_max_lag', 'drain_s',
  'events_per_s', 'cpu_pct',
];
const fmt = (v: unknown) => (v === undefined || v === null ? '' : typeof v === 'number' ? (Number.isInteger(v) ? String(v) : v.toFixed(3)) : String(v));
const row = (cols: string[], o: Record<string, unknown>) => `${cols.map((c) => fmt(o[c])).join('\t')}\n`;

const cells = plan();

beforeAll(() => {
  if (!OUT) throw new Error('W4_OUT is not set (run loadtests/k6/stage-4/W4/run.sh)');
  mkdirSync(OUT, { recursive: true });
  if (!existsSync(join(OUT, 'runs.tsv'))) writeFileSync(join(OUT, 'runs.tsv'), `${RUNS_COLS.join('\t')}\n`);
  if (!existsSync(join(OUT, 'summary.tsv'))) writeFileSync(join(OUT, 'summary.tsv'), `${SUMMARY_COLS.join('\t')}\n`);
  if (!existsSync(join(OUT, 'samples.tsv'))) writeFileSync(join(OUT, 'samples.tsv'), `${SAMPLE_COLS.join('\t')}\n`);
  writeFileSync(join(OUT, 'plan.tsv'), `run\trep\tphase\tvariant\trate\n${cells.map((c) => `${c.run}\t${c.rep}\t${c.phase}\t${c.variant}\t${c.rate}`).join('\n')}\n`);
});

describe('W4 idle and skewed partitions', () => {
  it.each(cells.map((c) => [`#${c.run} rep ${c.rep} ${c.phase} ${c.variant} ${c.rate}/s`, c] as const))('%s', async (_name, c) => {
    const r: Record<string, unknown> = { run: c.run, rep: c.rep, phase: c.phase, variant: c.variant, rate: c.rate };
    const epochs: Record<string, number> = { start_epoch: Math.floor(Date.now() / 1000) };
    const samples: Sample[] = [];
    let p: Pipeline | undefined;
    try {
      const extra = c.phase === 'idle' ? idleEnv(c.variant) : {};
      p = await pipeline({ tag: 'w4', partitions: PARTITIONS, processorEnv: { EARLY_EMIT: 'true', EARLY_EMIT_INTERVAL_MS: '1000', LAG_POLL_MS: '1000', METRICS_PORT, ...extra } });
      const rand = mulberry32(SEED * 1000 + c.run);
      const tStream = Date.now();
      epochs.stream_epoch = Math.floor(tStream / 1000);
      const stopSampling = sampler(p.proc, c.run, tStream, samples);
      const cpu0 = metricValue(await p.proc.metrics(), 'process_cpu_seconds_total');
      let sent: number;

      if (c.phase === 'idle') {
        const enc = encoder(rand, 'event');
        const per = [counter(), counter(), counter()];
        let backlogDone = false;
        epochs.idle_epoch = epochs.stream_epoch + IDLE_AT;
        epochs.resume_epoch = epochs.stream_epoch + RESUME_AT;
        sent = await produce(p.topics.src, IDLE_DURATION_S, (tau, dt) => {
          const msgs: Msg[] = [];
          for (let part = 0; part < PARTITIONS; part++) {
            const silent = part === 2 && tau >= IDLE_AT && tau < RESUME_AT;
            const n = per[part]((RATE / PARTITIONS) * dt);
            if (silent) continue;
            for (let i = 0; i < n; i++) msgs.push(enc(p!.tenant, evTime(tau + (dt * i) / Math.max(1, n)) - Math.floor(rand() * 2000), part));
          }
          // partition 2 comes back: first what it "held back" during its silence (an offline device catching up)
          if (!backlogDone && tau >= RESUME_AT && BACKLOG_N > 0) {
            backlogDone = true;
            const a = evTime(IDLE_AT);
            const b = evTime(RESUME_AT);
            const backlog = Array.from({ length: BACKLOG_N }, (_, i) => enc(p!.tenant, a + Math.floor(((b - a) * i) / BACKLOG_N), 2));
            msgs.unshift(...backlog);
          }
          return msgs;
        });
      } else {
        const enc = encoder(rand, 'tenant');
        const tenants = [p.tenant, ...Array.from({ length: TENANTS_N - 1 }, (_, i) => `${p!.tenant}_o${String(i + 1).padStart(2, '0')}`)];
        const pick = () => (c.variant === 'hot80' ? (rand() < HOT_SHARE ? tenants[0] : tenants[1 + Math.floor(rand() * (TENANTS_N - 1))]) : tenants[Math.floor(rand() * TENANTS_N)]);
        const due = counter();
        sent = await produce(p.topics.src, SKEW_DURATION_S, (tau, dt) => {
          const n = due(c.rate * dt);
          return Array.from({ length: n }, (_, i) => enc(pick(), evTime(tau + (dt * i) / Math.max(1, n)) - Math.floor(rand() * 2000)));
        });
      }
      const tStreamEnd = Date.now();
      epochs.stream_end_epoch = Math.floor(tStreamEnd / 1000);
      r.events = sent;
      r.events_per_s = sent / ((tStreamEnd - tStream) / 1000);

      // drain: wait until the processor merged everything the producer sent (the backlog of a lagging partition)
      // (settle() alone gives up after 60 s; a saturated hot partition may need longer)
      await waitFor(async () => (await processedEvents(p!.proc)) >= sent, DRAIN_TIMEOUT_S * 1000, `processor merged ${sent}`);
      r.drain_s = Math.max(0, (Date.now() - tStreamEnd) / 1000);
      await p.settle(sent);
      await stopSampling();
      const m = await p.proc.metrics();
      r.cpu_pct = ((metricValue(m, 'process_cpu_seconds_total') - cpu0) / ((Date.now() - tStream) / 1000)) * 100;

      r.max_spread_s = maxOf(samples, 'spread_s');
      r.max_open_1m = maxOf(samples, 'open_1m');
      r.max_open_5m = maxOf(samples, 'open_5m');
      r.max_state_entries = maxOf(samples, 'state_entries');
      r.max_dedup_entries = maxOf(samples, 'dedup_entries');
      r.max_rss_mb = maxOf(samples, 'rss_bytes') / 1048576;
      r.max_heap_mb = maxOf(samples, 'heap_bytes') / 1048576;
      r.max_finals_per_s = maxStep(samples, 'finals');

      if (c.phase === 'idle') {
        const firstIdle = samples.find((s) => s.idle_p2 === 1 && (s.t_s ?? 0) >= IDLE_AT);
        r.idle_detected_s = firstIdle ? (firstIdle.t_s ?? 0) - IDLE_AT : null;
        r.stuck_s = stuckSeconds(samples, IDLE_AT, RESUME_AT);
        r.late_after_idle = metricValue(m, 'ep_processor_side_output_total', { reason: 'late_after_idle' });
        r.beyond_lateness = metricValue(m, 'ep_processor_side_output_total', { reason: 'beyond_lateness' });
        r.backlog_accepted = BACKLOG_N - (r.late_after_idle as number) - (r.beyond_lateness as number);
        for (const w of WINDOWS) {
          const q = { tenant: p.tenant, window: w, ...RANGE };
          const d = diffCnt(await fetchAggregates(p.ch, 'reference', q), await fetchAggregates(p.ch, 'path-b', q));
          r[`rb_cnt_${w === '5m_s1m' ? '5m' : w}`] = d.cnt;
          if (w === '1m') r.rb_win_1m = d.windows;
        }
      } else {
        const ev = [0, 1, 2].map((i) => lastOf(samples, `events_p${i}`));
        const busy = [0, 1, 2].map((i) => lastOf(samples, `busy_p${i}`));
        const evSum = ev.reduce((a, b) => a + b, 0) || 1;
        const busySum = busy.reduce((a, b) => a + b, 0) || 1;
        for (let i = 0; i < PARTITIONS; i++) {
          r[`share_p${i}`] = ev[i] / evSum;
          r[`busy_share_p${i}`] = busy[i] / busySum;
          r[`max_lag_p${i}`] = maxOf(samples, `lag_p${i}`);
        }
        // the busiest partition (by events), whatever its number: the hot tenant lands where its key hashes to
        const top = ev.indexOf(Math.max(...ev));
        r.top_share = r[`share_p${top}`];
        r.top_busy_share = r[`busy_share_p${top}`];
        r.top_max_lag = r[`max_lag_p${top}`];
        r.other_max_lag = Math.max(...[0, 1, 2].filter((i) => i !== top).map((i) => r[`max_lag_p${i}`] as number));
      }
      r.status = 'OK';
    } catch (e) {
      r.status = 'ERROR';
      r.error = (e as Error).message.slice(0, 2000);
      r.log = p?.proc.log.join('').slice(-4000);
    } finally {
      await p?.close().catch(() => undefined);
    }
    epochs.end_epoch = Math.floor(Date.now() / 1000);
    appendFileSync(join(OUT, 'runs.tsv'), row(RUNS_COLS, { ...r, ...epochs }));
    appendFileSync(join(OUT, 'summary.tsv'), row(SUMMARY_COLS, r));
    appendFileSync(join(OUT, 'runs.jsonl'), `${JSON.stringify({ ...r, ...epochs })}\n`);
    console.log(`[w4] #${c.run} ${c.phase} ${c.variant} ${c.rate}/s: ${r.status} stuck=${fmt(r.stuck_s)} spread=${fmt(r.max_spread_s)} open1m=${fmt(r.max_open_1m)} share_p=${fmt(r.share_p0)}/${fmt(r.share_p1)}/${fmt(r.share_p2)} lag=${fmt(r.max_lag_p0)}/${fmt(r.max_lag_p1)}/${fmt(r.max_lag_p2)}`);
    await sleep(num('GAP_S', 5) * 1000);
  });
});
