// W5 "Cardinality explosion", processor half: the measurement harness. Started by loadtests/k6/stage-4/W5/run.sh
// through vitest.config.w5.ts (vitest only because it resolves the suite's helpers; nothing here is a pass/fail test).
// The ClickHouse half (LowCardinality, sort key) is loadtests/k6/stage-4/W5/ch.sh.
//
// Every run builds the Stage 4 pipeline on throw-away topics with a 1-partition source topic
// (tests/stream/src/pipeline.ts) and runs the processor on METRICS_PORT so that Prometheus scrapes it. One tenant
// sends RATE events/s; each event's type is drawn uniformly from a pool of CARD types, so CARD sets how many
// distinct (tenant, type) keys the processor has to keep. Event time runs SPEED x faster than the wall clock
// (6x: one event-minute every 10 s), so the 1m and 5m_s1m windows reach their steady state within the run.
//
//   level   "<card>" (the default key bound) or "<card>/<bound>" (PROCESSOR_MAX_KEYS_PER_PARTITION=<bound>);
//           k / M suffixes allowed: 100, 10k, 30k, 1M, 1M/5M.
//
// Every second the bench samples /metrics (state entries and estimated bytes, open windows, dedup ids, memory,
// emitted records, pending emits, checkpoint size and time, key-bound rejections, lag, event-loop lag) into
// samples.tsv. Per run it writes one row to summary.tsv, the run's time window to runs.tsv, and everything to
// runs.jsonl. Path B vs the SQL reference is compared as total counts per window spec (a key-bound rejection is
// an event Path B does not count).
import { appendFileSync, existsSync, mkdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { createKafka, encodeEvent, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import { mulberry32, seededUuid } from '../src/fixtures.js';
import { PATH_B_TABLES } from '@eventpulse/agg-queries';
import { WINDOWS, pipeline } from '../src/pipeline.js';
import type { Pipeline } from '../src/pipeline.js';
import { fullyCommitted, processedEvents, sleep, waitFor } from '../src/processes.js';
import type { ProcessorProcess } from '../src/processes.js';

const env = process.env;
const num = (k: string, d: number) => (env[k] === undefined || env[k] === '' ? d : Number(env[k]));
const list = (k: string, d: string) => (env[k] || d).split(/[\s,]+/).filter(Boolean);
const count = (s: string) => {
  const m = /^(\d+(?:\.\d+)?)([kKmM]?)$/.exec(s);
  if (!m) throw new Error(`bad number "${s}" (e.g. 100, 10k, 1M)`);
  return Math.round(Number(m[1]) * (m[2] === '' ? 1 : /k/i.test(m[2]) ? 1e3 : 1e6));
};

const OUT = env.W5_OUT ?? '';
const REPS = num('REPS', 3);
const LEVELS = list('LEVELS', '100 10k 30k 1M 1M/5M');
const RATE = num('RATE', 5000);
const SPEED = num('SPEED', 6);
const DURATION_S = num('DURATION_S', 120);
const METRICS_PORT = env.METRICS_PORT || '8042';
const SEED = num('SEED', 5);
const DRAIN_TIMEOUT_S = num('DRAIN_TIMEOUT_S', 600);
const DEFAULT_BOUND = 1_000_000; // PROCESSOR_MAX_KEYS_PER_PARTITION's default (services/processor/src/config.ts)
const FROM = '2026-11-28T00:00:00Z';

interface Cell {
  run: number;
  rep: number;
  level: string;
  card: number;
  bound: number;
}

/** Per repeat: every level, in an order rotated by one per repeat. */
function plan(): Cell[] {
  const all = LEVELS.map((level) => {
    const [c, b] = level.split('/');
    return { level, card: count(c), bound: b ? count(b) : DEFAULT_BOUND };
  });
  const cells: Cell[] = [];
  for (let rep = 1; rep <= REPS; rep++) {
    const k = all.length ? (rep - 1) % all.length : 0;
    for (const c of [...all.slice(k), ...all.slice(0, k)]) cells.push({ run: 0, rep, ...c });
  }
  return cells.map((c, i) => ({ ...c, run: i + 1 }));
}

/** Sum of a metric's samples whose labels match (names with digits too, unlike the suite's metricValue). */
function mv(text: string, name: string, labels: Record<string, string> = {}): number {
  let sum = 0;
  for (const line of text.split('\n')) {
    if (!line.startsWith(name)) continue;
    const m = /^([a-zA-Z0-9_:]+)(\{([^}]*)\})? (\S+)$/.exec(line);
    if (!m || m[1] !== name) continue;
    const ls = Object.fromEntries((m[3] ?? '').split(',').filter(Boolean).map((kv) => kv.split('=').map((x) => x.replace(/"/g, '')) as [string, string]));
    if (Object.entries(labels).every(([k, v]) => ls[k] === v)) sum += Number(m[4]);
  }
  return sum;
}

type Msg = { key: string; value: Buffer | string; headers: Record<string, string> };

/** Paced producer. `slice(tauS, dtS)` returns the messages due for the wall-clock slice [tauS, tauS + dtS). */
async function produce(topic: string, durationS: number, slice: (tauS: number, dtS: number) => Msg[]) {
  const producer = createKafka({ ...loadKafkaClientConfig(env, 'w5-producer'), logLevel: 'error' }).producer({ kafkaJS: { acks: -1, idempotent: true }, 'linger.ms': 5 } as any);
  await producer.connect();
  const t0 = Date.now();
  let done = 0;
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

const evTime = (tauS: number) => Date.parse(FROM) + Math.floor(tauS * SPEED * 1000);

const SAMPLE_COLS = [
  'run', 't_s', 'state_entries', 'state_bytes_est', 'open_1m', 'open_5m', 'open_1h', 'dedup_entries', 'rss_bytes', 'heap_bytes',
  'events', 'emits', 'finals', 'pending_emits', 'backpressure_pauses', 'ckpt_bytes', 'ckpt_count', 'ckpt_sum_s', 'limit_rejections',
  'side_state_limit', 'lag', 'loop_lag_p99_s', 'cpu_s',
];
type Sample = Record<string, number | null>;

async function sample(p: ProcessorProcess, run: number, t0: number): Promise<Sample | null> {
  try {
    const m = await p.metrics();
    return {
      run,
      t_s: Math.round((Date.now() - t0) / 100) / 10,
      state_entries: mv(m, 'ep_processor_state_entries'),
      state_bytes_est: mv(m, 'ep_processor_state_bytes_estimate'),
      open_1m: mv(m, 'ep_processor_open_windows', { window: '1m' }),
      open_5m: mv(m, 'ep_processor_open_windows', { window: '5m_s1m' }),
      open_1h: mv(m, 'ep_processor_open_windows', { window: '1h' }),
      dedup_entries: mv(m, 'ep_processor_dedup_entries'),
      rss_bytes: mv(m, 'process_resident_memory_bytes'),
      heap_bytes: mv(m, 'nodejs_heap_size_used_bytes'),
      events: mv(m, 'ep_processor_events_total'),
      emits: mv(m, 'ep_processor_emits_total'),
      finals: mv(m, 'ep_processor_emits_total', { kind: 'final' }),
      pending_emits: mv(m, 'ep_processor_pending_emits'),
      backpressure_pauses: mv(m, 'ep_processor_backpressure_pauses_total'),
      ckpt_bytes: mv(m, 'ep_processor_checkpoint_size_bytes'),
      ckpt_count: mv(m, 'ep_processor_checkpoint_duration_seconds_count'),
      ckpt_sum_s: mv(m, 'ep_processor_checkpoint_duration_seconds_sum'),
      limit_rejections: mv(m, 'ep_processor_state_limit_rejections_total'),
      side_state_limit: mv(m, 'ep_processor_side_output_total', { reason: 'state_limit' }),
      lag: mv(m, 'ep_processor_consumer_lag'),
      loop_lag_p99_s: mv(m, 'nodejs_eventloop_lag_p99_seconds'),
      cpu_s: mv(m, 'process_cpu_seconds_total'),
    };
  } catch {
    return null; // the event loop may be blocked (a big checkpoint): skip this second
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
/** The largest increase of a counter per second between two consecutive samples. */
function maxRate(xs: Sample[], k: string) {
  let best = 0;
  for (let i = 1; i < xs.length; i++) {
    const dt = (xs[i].t_s ?? 0) - (xs[i - 1].t_s ?? 0);
    if (dt > 0) best = Math.max(best, ((xs[i][k] ?? 0) - (xs[i - 1][k] ?? 0)) / dt);
  }
  return best;
}

const RUNS_COLS = ['run', 'rep', 'level', 'card', 'bound', 'start_epoch', 'stream_epoch', 'stream_end_epoch', 'end_epoch', 'status'];
const SUMMARY_COLS = [
  'run', 'rep', 'level', 'card', 'bound', 'status', 'events', 'events_per_s', 'distinct_types',
  'max_state_entries', 'max_state_mb_est', 'max_open_1m', 'max_open_5m', 'max_open_1h', 'max_dedup_entries', 'max_rss_mb', 'max_heap_mb',
  'emits', 'emits_per_event', 'max_emits_per_s', 'max_pending_emits', 'backpressure_pauses',
  'max_ckpt_mb', 'ckpt_count', 'ckpt_avg_ms', 'max_loop_lag_ms', 'max_lag', 'drain_s', 'sink_drain_s', 'cpu_pct',
  'limit_rej_1m', 'limit_rej_5m', 'limit_rej_1h', 'side_state_limit', 'first_reject_s',
  'rb_cnt_1m', 'rb_cnt_5m', 'rb_cnt_1h', 'rb_pct_1m', 'rb_pct_5m', 'rb_pct_1h',
];
const fmt = (v: unknown) => (v === undefined || v === null ? '' : typeof v === 'number' ? (Number.isInteger(v) ? String(v) : v.toFixed(3)) : String(v));
const row = (cols: string[], o: Record<string, unknown>) => `${cols.map((c) => fmt(o[c])).join('\t')}\n`;

/** Events in a window spec: every event is in one 1m and one 1h window, and in 5 windows of 5m_s1m. */
const PER_EVENT: Record<string, number> = { '1m': 1, '1h': 1, '5m_s1m': 5 };
const short = (w: string) => (w === '5m_s1m' ? '5m' : w);

const cells = plan();

beforeAll(() => {
  if (!OUT) throw new Error('W5_OUT is not set (run loadtests/k6/stage-4/W5/run.sh)');
  mkdirSync(OUT, { recursive: true });
  if (!existsSync(join(OUT, 'runs.tsv'))) writeFileSync(join(OUT, 'runs.tsv'), `${RUNS_COLS.join('\t')}\n`);
  if (!existsSync(join(OUT, 'summary.tsv'))) writeFileSync(join(OUT, 'summary.tsv'), `${SUMMARY_COLS.join('\t')}\n`);
  if (!existsSync(join(OUT, 'samples.tsv'))) writeFileSync(join(OUT, 'samples.tsv'), `${SAMPLE_COLS.join('\t')}\n`);
  writeFileSync(join(OUT, 'plan.tsv'), `run\trep\tlevel\tcard\tbound\n${cells.map((c) => `${c.run}\t${c.rep}\t${c.level}\t${c.card}\t${c.bound}`).join('\n')}\n`);
});

describe('W5 cardinality explosion (processor)', () => {
  it.each(cells.map((c) => [`#${c.run} rep ${c.rep} level ${c.level}`, c] as const))('%s', async (_name, c) => {
    const r: Record<string, unknown> = { run: c.run, rep: c.rep, level: c.level, card: c.card, bound: c.bound };
    const epochs: Record<string, number> = { start_epoch: Math.floor(Date.now() / 1000) };
    const samples: Sample[] = [];
    let p: Pipeline | undefined;
    try {
      p = await pipeline({
        tag: 'w5',
        partitions: 1,
        processorEnv: {
          EARLY_EMIT: 'true',
          EARLY_EMIT_INTERVAL_MS: '1000',
          LAG_POLL_MS: '1000',
          CHECKPOINT_INTERVAL_MS: '5000', // the production default (the suite uses 500 ms)
          PROCESSOR_MAX_KEYS_PER_PARTITION: String(c.bound),
          METRICS_PORT,
        },
      });
      const rand = mulberry32(SEED * 1000 + c.run);
      const seen = new Set<number>();
      const tStream = Date.now();
      epochs.stream_epoch = Math.floor(tStream / 1000);
      const stopSampling = sampler(p.proc, c.run, tStream, samples);
      const cpu0 = mv(await p.proc.metrics(), 'process_cpu_seconds_total');
      let carry = 0;
      const width = String(c.card - 1).length;
      const sent = await produce(p.topics.src, DURATION_S, (tau, dt) => {
        carry += RATE * dt;
        const n = Math.floor(carry);
        carry -= n;
        const msgs: Msg[] = [];
        for (let i = 0; i < n; i++) {
          const t = Math.floor(rand() * c.card);
          seen.add(t);
          const enc = encodeEvent({
            tenantId: p!.tenant,
            event: { event_id: seededUuid(rand), type: `t_${String(t).padStart(width, '0')}`, occurred_at: new Date(evTime(tau + (dt * i) / Math.max(1, n)) - Math.floor(rand() * 2000)).toISOString(), schema_version: 1, payload: { value: Math.floor(rand() * 40) / 4 } },
            receivedAt: new Date(evTime(tau) + 300),
            requestId: 'w5',
            keyMode: 'tenant',
          });
          msgs.push({ key: enc.key, value: enc.value, headers: enc.headers });
        }
        return msgs;
      });
      const tStreamEnd = Date.now();
      epochs.stream_end_epoch = Math.floor(tStreamEnd / 1000);
      r.events = sent;
      r.events_per_s = sent / ((tStreamEnd - tStream) / 1000);
      r.distinct_types = seen.size;

      // drain: the processor may fall behind with a big state (emits, checkpoints)
      await waitFor(async () => (await processedEvents(p!.proc)) >= sent, DRAIN_TIMEOUT_S * 1000, `processor merged ${sent}`);
      r.drain_s = Math.max(0, (Date.now() - tStreamEnd) / 1000);
      await stopSampling(); // the peaks are those of the live stream, before settle() fires everything at once
      const m = await p.proc.metrics();
      r.cpu_pct = ((mv(m, 'process_cpu_seconds_total') - cpu0) / ((Date.now() - tStream) / 1000)) * 100;

      r.max_state_entries = maxOf(samples, 'state_entries');
      r.max_state_mb_est = maxOf(samples, 'state_bytes_est') / 1048576;
      r.max_open_1m = maxOf(samples, 'open_1m');
      r.max_open_5m = maxOf(samples, 'open_5m');
      r.max_open_1h = maxOf(samples, 'open_1h');
      r.max_dedup_entries = maxOf(samples, 'dedup_entries');
      r.max_rss_mb = maxOf(samples, 'rss_bytes') / 1048576;
      r.max_heap_mb = maxOf(samples, 'heap_bytes') / 1048576;
      r.emits = mv(m, 'ep_processor_emits_total');
      r.emits_per_event = (r.emits as number) / Math.max(1, sent);
      r.max_emits_per_s = maxRate(samples, 'emits');
      r.max_pending_emits = maxOf(samples, 'pending_emits');
      r.backpressure_pauses = mv(m, 'ep_processor_backpressure_pauses_total');
      r.max_ckpt_mb = maxOf(samples, 'ckpt_bytes') / 1048576;
      r.ckpt_count = lastOf(samples, 'ckpt_count');
      r.ckpt_avg_ms = (r.ckpt_count as number) > 0 ? (lastOf(samples, 'ckpt_sum_s') / (r.ckpt_count as number)) * 1000 : null;
      r.max_loop_lag_ms = maxOf(samples, 'loop_lag_p99_s') * 1000;
      r.max_lag = maxOf(samples, 'lag');
      for (const w of WINDOWS) r[`limit_rej_${short(w)}`] = mv(m, 'ep_processor_state_limit_rejections_total', { window: w });
      r.side_state_limit = mv(m, 'ep_processor_side_output_total', { reason: 'state_limit' });
      const firstRej = samples.find((s) => (s.limit_rejections ?? 0) > 0);
      r.first_reject_s = firstRej ? firstRej.t_s : null;

      // settle(), with DRAIN_TIMEOUT_S instead of its fixed 60 s: at 1M types the processor emits tens of thousands
      // of records per second and the flush below fires every open window at once, so the sink needs longer
      const fl = await fetch(`http://localhost:${p.proc.port}/debug/flush?watermark=inf`, { method: 'POST' });
      if (fl.status !== 200) throw new Error(`flush: ${fl.status}`);
      const tFlush = Date.now();
      await waitFor(async () => (await fullyCommitted(p!.groups.raw, p!.topics.src)) && (await fullyCommitted(p!.groups.agg, p!.topics.agg)), DRAIN_TIMEOUT_S * 1000, 'sink roles drained');
      r.sink_drain_s = (Date.now() - tFlush) / 1000;
      // reference - Path B, total counts per spec (a per-window diff of a million keys is not needed: the bound
      // only ever removes counts)
      const ref = await p.ch.query<{ n: string }>('SELECT count() AS n FROM events_raw FINAL WHERE tenant_id = {t:String}', { t: p.tenant });
      const refN = Number(ref[0]?.n ?? 0);
      for (const w of WINDOWS) {
        const b = await p.ch.query<{ n: string }>(`SELECT sum(cnt) AS n FROM ${PATH_B_TABLES[w]} FINAL WHERE tenant_id = {t:String}`, { t: p.tenant });
        const expect = refN * PER_EVENT[w];
        const d = expect - Number(b[0]?.n ?? 0);
        r[`rb_cnt_${short(w)}`] = d;
        r[`rb_pct_${short(w)}`] = expect > 0 ? (d / expect) * 100 : null;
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
    console.log(`[w5] #${c.run} ${c.level}: ${r.status} entries=${fmt(r.max_state_entries)} rss=${fmt(r.max_rss_mb)}MB ckpt=${fmt(r.max_ckpt_mb)}MB/${fmt(r.ckpt_avg_ms)}ms emits/ev=${fmt(r.emits_per_event)} rej=${fmt(r.side_state_limit)} lag=${fmt(r.max_lag)}`);
    await sleep(num('GAP_S', 5) * 1000);
  });
});
