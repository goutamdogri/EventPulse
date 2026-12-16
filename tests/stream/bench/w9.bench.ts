// W9 "ClickHouse slow or down": the measurement harness. Started by loadtests/k6/stage-4/W9/run.sh through
// vitest.config.w9.ts (vitest only because it resolves the suite's helpers; nothing here is a pass/fail test).
//
// Every run builds the Stage 4 pipeline on throw-away topics (tests/stream/src/pipeline.ts, 3 partitions) with the
// sink writing to ClickHouse THROUGH Toxiproxy (proxy "ch": localhost:18123 -> clickhouse:8123) and the production
// batch settings (10k rows / 1 s). A paced producer sends RATE events/s straight to Kafka (the ingest side) for
// WARM_S + FAULT_S + POST_S seconds; the fault is on from WARM_S to WARM_S + FAULT_S:
//
//   none     nothing (the baseline)
//   slow     Toxiproxy latency toxic, SLOW_MS on every ClickHouse response: ClickHouse is slow to answer
//   bw       Toxiproxy bandwidth toxic, BW_KBPS KB/s for the data the sink sends: inserts crawl
//   cut      the proxy disabled: connection refused, ClickHouse is "down"
//   ackloss  Toxiproxy timeout toxic on responses: ClickHouse receives and writes the insert, the answer never
//            arrives, the sink times out (CLICKHOUSE_REQUEST_TIMEOUT_MS) and retries the same batch, same token
//   cpu      docker update --cpus CPU_LIMIT on the ClickHouse container (restored afterwards): starved of CPU
//   kill     the bandwidth toxic for KILL_LEAD_S (so inserts are in the middle of their transfer), then
//            docker kill (SIGKILL) of the ClickHouse container; docker start when the fault ends
//
// Every second the bench samples the sink (lag, buffered rows, paused partitions, retries, rows inserted, token
// hits, readiness), the processor (events merged: Path B does not need ClickHouse to compute), the producer (sent,
// slowest send) and a direct ping of ClickHouse (not through the proxy) into samples.tsv. After the stream it waits
// for the sink to drain, settles Path B, and checks the stored data: every Kafka offset present (missing), copies of
// an offset (duplicated rows, and how many contiguous runs they form), reference vs Path A vs Path B totals.
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { appendFileSync, existsSync, mkdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { createKafka, encodeEvent, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import { mulberry32, seededUuid } from '../src/fixtures.js';
import { RANGE, WINDOWS, pipeline } from '../src/pipeline.js';
import type { Pipeline } from '../src/pipeline.js';
import { fullyCommitted, processedEvents, sleep, waitFor } from '../src/processes.js';

const env = process.env;
const num = (k: string, d: number) => (env[k] === undefined || env[k] === '' ? d : Number(env[k]));
const list = (k: string, d: string) => (env[k] || d).split(/[\s,]+/).filter(Boolean);
const run = promisify(execFile);

const OUT = env.W9_OUT ?? '';
const REPS = num('REPS', 3);
const FAULTS = list('FAULTS', 'none slow bw cut ackloss cpu kill');
const RATE = num('RATE', 2000);
const PARTITIONS = num('PARTITIONS', 3);
const WARM_S = num('WARM_S', 20);
const FAULT_S = num('FAULT_S', 60);
const POST_S = num('POST_S', 60);
const SLOW_MS = num('SLOW_MS', 2000);
const BW_KBPS = num('BW_KBPS', 100);
const CPU_LIMIT = env.CPU_LIMIT || '0.2';
const KILL_LEAD_S = num('KILL_LEAD_S', 5);
const CH_CPUS_RESTORE = env.CH_CPUS_RESTORE || ''; // the container's own limit, read by run.sh before the runs
const CH_CONTAINER = env.CH_CONTAINER || 'ep-clickhouse';
const TOXI = env.TOXI_URL ?? 'http://localhost:8474';
const CH_VIA_PROXY = env.CH_VIA_PROXY || 'http://localhost:18123';
const CH_DIRECT = env.CH_DIRECT_URL || 'http://localhost:8123';
const SINK_PORT = env.SINK_METRICS_PORT || '8032';
const METRICS_PORT = env.METRICS_PORT || '8042';
const DRAIN_TIMEOUT_S = num('DRAIN_TIMEOUT_S', 600);
const SEED = num('SEED', 9);
const FROM = '2026-11-28T00:00:00Z'; // event time = wall time since the stream started, inside RANGE, one day partition
const TYPES = 10;
const FAULT_END = WARM_S + FAULT_S;
const DURATION_S = WARM_S + FAULT_S + POST_S;

interface Cell {
  run: number;
  rep: number;
  fault: string;
}

/** Per repeat: every fault, in an order rotated by one per repeat (none stays in the matrix like the others). */
function plan(): Cell[] {
  const cells: Cell[] = [];
  for (let rep = 1; rep <= REPS; rep++) {
    const k = FAULTS.length ? (rep - 1) % FAULTS.length : 0;
    for (const fault of [...FAULTS.slice(k), ...FAULTS.slice(0, k)]) cells.push({ run: 0, rep, fault });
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

async function get(url: string, ms = 2000): Promise<Response | null> {
  try {
    return await fetch(url, { signal: AbortSignal.timeout(ms) });
  } catch {
    return null;
  }
}

// ---- faults -----------------------------------------------------------------------------------------------------

async function toxi(method: string, path: string, body?: unknown) {
  const r = await fetch(`${TOXI}${path}`, { method, headers: { 'content-type': 'application/json' }, body: body === undefined ? undefined : JSON.stringify(body) });
  if (!r.ok && !(method === 'DELETE' && r.status === 404)) throw new Error(`toxiproxy ${method} ${path}: ${r.status} ${await r.text()}`);
}
const addToxic = (name: string, type: string, stream: 'upstream' | 'downstream', attributes: Record<string, number>) =>
  toxi('POST', '/proxies/ch/toxics', { name, type, stream, toxicity: 1, attributes });
const docker = (...args: string[]) => run('docker', args, { timeout: 120_000 });
const chPing = async () => (await get(`${CH_DIRECT}/ping`, 1000))?.ok === true;

/** Puts the proxy and the container back to normal; safe to call any time (also before the first run). */
async function clearAll() {
  for (const t of ['w9_slow', 'w9_bw', 'w9_ackloss']) await toxi('DELETE', `/proxies/ch/toxics/${t}`);
  await toxi('POST', '/proxies/ch', { enabled: true });
  if (CH_CPUS_RESTORE) await docker('update', '--cpus', CH_CPUS_RESTORE, CH_CONTAINER);
  const running = (await docker('inspect', '-f', '{{.State.Running}}', CH_CONTAINER)).stdout.trim() === 'true';
  if (!running) await docker('start', CH_CONTAINER);
  await waitFor(chPing, 180_000, 'ClickHouse answers /ping');
}

async function applyFault(fault: string, r: Record<string, unknown>) {
  switch (fault) {
    case 'none':
      return;
    case 'slow':
      return addToxic('w9_slow', 'latency', 'downstream', { latency: SLOW_MS, jitter: 0 });
    case 'bw':
      return addToxic('w9_bw', 'bandwidth', 'upstream', { rate: BW_KBPS });
    case 'cut':
      return toxi('POST', '/proxies/ch', { enabled: false });
    case 'ackloss':
      return addToxic('w9_ackloss', 'timeout', 'downstream', { timeout: 0 });
    case 'cpu':
      await docker('update', '--cpus', CPU_LIMIT, CH_CONTAINER);
      return;
    case 'kill': {
      await addToxic('w9_bw', 'bandwidth', 'upstream', { rate: BW_KBPS });
      await sleep(KILL_LEAD_S * 1000);
      r.kill_epoch = Math.floor(Date.now() / 1000);
      await docker('kill', '-s', 'KILL', CH_CONTAINER);
      return;
    }
    default:
      throw new Error(`unknown fault "${fault}"`);
  }
}

async function endFault(fault: string, r: Record<string, unknown>) {
  if (fault === 'kill') {
    await toxi('DELETE', '/proxies/ch/toxics/w9_bw');
    const t = Date.now();
    await docker('start', CH_CONTAINER);
    await waitFor(chPing, 180_000, 'ClickHouse back after docker start');
    r.ch_restart_s = (Date.now() - t) / 1000;
    return;
  }
  await clearAll();
}

// ---- producer and sampler -------------------------------------------------------------------------------------

type Msg = { key: string; value: Buffer | string; headers: Record<string, string> };
interface Send {
  t_s: number;
  ms: number;
}

/** Paced producer, acks=all: the ingest side. Records how long each send took (the ingest latency). */
async function produce(p: Pipeline, t0: number, sends: Send[], state: { sent: number }) {
  const rand = mulberry32(SEED * 1000 + Math.floor(t0 % 1000));
  const producer = createKafka({ ...loadKafkaClientConfig(env, 'w9-producer'), logLevel: 'error' }).producer({ kafkaJS: { acks: -1, idempotent: true }, 'linger.ms': 5 } as any);
  await producer.connect();
  let done = 0;
  let carry = 0;
  try {
    while (done < DURATION_S) {
      const now = Math.min(DURATION_S, (Date.now() - t0) / 1000);
      if (now > done) {
        carry += RATE * (now - done);
        const n = Math.floor(carry);
        carry -= n;
        const msgs: Msg[] = [];
        for (let i = 0; i < n; i++) {
          const at = Date.parse(FROM) + Math.floor((done + ((now - done) * i) / Math.max(1, n)) * 1000);
          const enc = encodeEvent({
            tenantId: p.tenant,
            event: { event_id: seededUuid(rand), type: `t_${Math.floor(rand() * TYPES)}`, occurred_at: new Date(at).toISOString(), schema_version: 1, payload: { value: Math.floor(rand() * 40) / 4 } },
            receivedAt: new Date(at + 200),
            requestId: 'w9',
            keyMode: 'event',
          });
          msgs.push({ key: enc.key, value: enc.value, headers: enc.headers });
        }
        if (msgs.length > 0) {
          const s = Date.now();
          await producer.send({ topic: p.topics.src, messages: msgs as any });
          sends.push({ t_s: (s - t0) / 1000, ms: Date.now() - s });
          state.sent += msgs.length;
        }
        done = now;
      }
      await sleep(100);
    }
  } finally {
    await producer.disconnect();
  }
}

const SAMPLE_COLS = [
  'run', 'fault', 't_s', 'sent', 'send_max_ms', 'lag', 'buffered', 'paused', 'sink_ch_up', 'rows_inserted', 'retries', 'failed_batches',
  'token_hits', 'ready', 'ch_ping', 'proc_events', 'proc_lag',
];
type Sample = Record<string, number | string | null>;

function sampler(p: Pipeline, c: Cell, t0: number, sends: Send[], state: { sent: number }, out: Sample[]) {
  let stop = false;
  let last = 0;
  const loop = (async () => {
    while (!stop) {
      const tick = Date.now();
      const [sm, rz, pm, ping] = await Promise.all([
        get(`http://localhost:${SINK_PORT}/metrics`).then((r) => r?.text() ?? null),
        get(`http://localhost:${SINK_PORT}/readyz`),
        get(`http://localhost:${p.proc.port}/metrics`).then((r) => r?.text() ?? null),
        chPing(),
      ]);
      const t_s = Math.round((tick - t0) / 100) / 10;
      const recent = sends.filter((s) => s.t_s > last && s.t_s <= t_s);
      last = t_s;
      const raw = { role: 'raw' };
      const s: Sample = {
        run: c.run,
        fault: c.fault,
        t_s,
        sent: state.sent,
        send_max_ms: recent.length ? Math.max(...recent.map((x) => x.ms)) : null,
        lag: sm ? mv(sm, 'ep_ch_sink_consumer_lag', raw) : null,
        buffered: sm ? mv(sm, 'ep_ch_sink_buffered_rows', raw) : null,
        paused: sm ? mv(sm, 'ep_ch_sink_paused_partitions', raw) : null,
        sink_ch_up: sm ? mv(sm, 'ep_ch_sink_clickhouse_up') : null,
        rows_inserted: sm ? mv(sm, 'ep_ch_sink_rows_inserted_total', raw) : null,
        retries: sm ? mv(sm, 'ep_ch_sink_retries_total', raw) : null,
        failed_batches: sm ? mv(sm, 'ep_ch_sink_batches_total', { role: 'raw', outcome: 'failed' }) : null,
        token_hits: sm ? mv(sm, 'ep_ch_sink_dedup_token_hits_total', raw) : null,
        ready: rz ? (rz.ok ? 1 : 0) : null,
        ch_ping: ping ? 1 : 0,
        proc_events: pm ? mv(pm, 'ep_processor_events_total') : null,
        proc_lag: pm ? mv(pm, 'ep_processor_consumer_lag') : null,
      };
      out.push(s);
      appendFileSync(join(OUT, 'samples.tsv'), `${SAMPLE_COLS.map((k) => (s[k] == null ? '' : String(s[k]))).join('\t')}\n`);
      await sleep(Math.max(0, 1000 - (Date.now() - tick)));
    }
  })();
  return async () => {
    stop = true;
    await loop;
  };
}

// ---- summary helpers ------------------------------------------------------------------------------------------

const n = (s: Sample, k: string) => (typeof s[k] === 'number' ? (s[k] as number) : null);
const inPhase = (xs: Sample[], from: number, to: number) => xs.filter((s) => (s.t_s as number) >= from && (s.t_s as number) < to);
/** Increase of a counter per second between the first and last sample of a phase. */
function rate(xs: Sample[], k: string): number | null {
  const ys = xs.filter((s) => n(s, k) !== null);
  if (ys.length < 2) return null;
  const a = ys[0];
  const b = ys[ys.length - 1];
  const dt = (b.t_s as number) - (a.t_s as number);
  return dt > 0 ? ((n(b, k) as number) - (n(a, k) as number)) / dt : null;
}
function maxRate(xs: Sample[], k: string): number | null {
  let best: number | null = null;
  for (let i = 1; i < xs.length; i++) {
    const a = n(xs[i - 1], k);
    const b = n(xs[i], k);
    const dt = (xs[i].t_s as number) - (xs[i - 1].t_s as number);
    if (a !== null && b !== null && dt > 0) best = Math.max(best ?? 0, (b - a) / dt);
  }
  return best;
}
const quantile = (xs: number[], q: number) => {
  if (!xs.length) return null;
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.min(s.length - 1, Math.floor(q * s.length))];
};
const maxOf = (xs: Sample[], k: string) => Math.max(0, ...xs.map((s) => n(s, k) ?? 0));

const RUNS_COLS = ['run', 'rep', 'fault', 'start_epoch', 'stream_epoch', 'fault_epoch', 'fault_end_epoch', 'stream_end_epoch', 'end_epoch', 'status'];
const SUMMARY_COLS = [
  'run', 'rep', 'fault', 'status', 'sent',
  'produce_rate_warm', 'produce_rate_fault', 'produce_rate_post', 'send_p99_ms_warm', 'send_p99_ms_fault', 'send_max_ms_fault',
  'proc_rate_warm', 'proc_rate_fault', 'max_proc_lag',
  'sink_rate_warm', 'sink_rate_fault', 'baseline_lag', 'max_lag', 'lag_fault_end', 'first_insert_s', 'drain_s', 'peak_drain_rows_s',
  'sink_drain_after_stream_s', 'not_ready_s', 'ch_down_s', 'ch_restart_s', 'retries', 'failed_batches', 'token_hits',
  'raw_rows', 'raw_final', 'distinct_offsets', 'missing_offsets', 'dup_rows', 'dup_runs', 'max_dup_run',
  ...WINDOWS.flatMap((w) => [`ref_${short(w)}`, `a_minus_ref_${short(w)}`, `b_minus_ref_${short(w)}`]),
];
function short(w: string) {
  return w === '5m_s1m' ? '5m' : w;
}
const fmt = (v: unknown) => (v === undefined || v === null ? '' : typeof v === 'number' ? (Number.isInteger(v) ? String(v) : v.toFixed(3)) : String(v));
const row = (cols: string[], o: Record<string, unknown>) => `${cols.map((c) => fmt(o[c])).join('\t')}\n`;

const cells = plan();

beforeAll(async () => {
  if (!OUT) throw new Error('W9_OUT is not set (run loadtests/k6/stage-4/W9/run.sh)');
  mkdirSync(OUT, { recursive: true });
  if (!existsSync(join(OUT, 'runs.tsv'))) writeFileSync(join(OUT, 'runs.tsv'), `${RUNS_COLS.join('\t')}\n`);
  if (!existsSync(join(OUT, 'summary.tsv'))) writeFileSync(join(OUT, 'summary.tsv'), `${SUMMARY_COLS.join('\t')}\n`);
  if (!existsSync(join(OUT, 'samples.tsv'))) writeFileSync(join(OUT, 'samples.tsv'), `${SAMPLE_COLS.join('\t')}\n`);
  writeFileSync(join(OUT, 'plan.tsv'), `run\trep\tfault\n${cells.map((c) => `${c.run}\t${c.rep}\t${c.fault}`).join('\n')}\n`);
  await clearAll();
});

afterAll(async () => {
  await clearAll();
});

describe('W9 ClickHouse slow or down', () => {
  it.each(cells.map((c) => [`#${c.run} rep ${c.rep} fault ${c.fault}`, c] as const))('%s', async (_name, c) => {
    const r: Record<string, unknown> = { run: c.run, rep: c.rep, fault: c.fault };
    const epochs: Record<string, number> = { start_epoch: Math.floor(Date.now() / 1000) };
    const samples: Sample[] = [];
    const sends: Send[] = [];
    const state = { sent: 0 };
    let p: Pipeline | undefined;
    let faultOn = false;
    try {
      p = await pipeline({
        tag: 'w9',
        partitions: PARTITIONS,
        processorEnv: { LAG_POLL_MS: '1000', CHECKPOINT_INTERVAL_MS: '5000', METRICS_PORT },
        sinkEnv: {
          CLICKHOUSE_URL: CH_VIA_PROXY,
          CH_FLUSH_INTERVAL_MS: '1000', // the production default (the suite uses 300 ms)
          METRICS_PORT: SINK_PORT,
        },
      });
      const t0 = Date.now();
      epochs.stream_epoch = Math.floor(t0 / 1000);
      const stopSampling = sampler(p, c, t0, sends, state, samples);
      const producing = produce(p, t0, sends, state);
      await sleep(Math.max(0, WARM_S * 1000 - (Date.now() - t0)));
      epochs.fault_epoch = Math.floor(Date.now() / 1000);
      faultOn = true;
      await applyFault(c.fault, r);
      await sleep(Math.max(0, FAULT_END * 1000 - (Date.now() - t0)));
      epochs.fault_end_epoch = Math.floor(Date.now() / 1000);
      const tFaultEnd = (Date.now() - t0) / 1000;
      await endFault(c.fault, r);
      faultOn = false;
      await producing;
      const tStreamEnd = Date.now();
      epochs.stream_end_epoch = Math.floor(tStreamEnd / 1000);
      const sent = state.sent;
      r.sent = sent;

      // the raw role drains what is left; the samples keep running until then
      await waitFor(() => fullyCommitted(p!.groups.raw, p!.topics.src), DRAIN_TIMEOUT_S * 1000, 'raw sink drained');
      r.sink_drain_after_stream_s = (Date.now() - tStreamEnd) / 1000;
      await sleep(2000);
      await stopSampling();

      // phases: warm skips its first 5 s (start-up); fault; post = after the fault until the stream ended
      const warm = inPhase(samples, 5, WARM_S);
      const during = inPhase(samples, WARM_S, tFaultEnd);
      const post = inPhase(samples, tFaultEnd, (tStreamEnd - t0) / 1000 + 1);
      const after = samples.filter((s) => (s.t_s as number) >= tFaultEnd);
      r.produce_rate_warm = rate(warm, 'sent');
      r.produce_rate_fault = rate(during, 'sent');
      r.produce_rate_post = rate(post, 'sent');
      const sendsIn = (a: number, b: number) => sends.filter((s) => s.t_s >= a && s.t_s < b).map((s) => s.ms);
      r.send_p99_ms_warm = quantile(sendsIn(5, WARM_S), 0.99);
      r.send_p99_ms_fault = quantile(sendsIn(WARM_S, tFaultEnd), 0.99);
      r.send_max_ms_fault = Math.max(0, ...sendsIn(WARM_S, tFaultEnd));
      r.proc_rate_warm = rate(warm, 'proc_events');
      r.proc_rate_fault = rate(during, 'proc_events');
      r.max_proc_lag = maxOf(samples, 'proc_lag');
      r.sink_rate_warm = rate(warm, 'rows_inserted');
      r.sink_rate_fault = rate(during, 'rows_inserted');
      const baseline = quantile(warm.map((s) => n(s, 'lag') ?? 0), 0.5) ?? 0;
      r.baseline_lag = baseline;
      r.max_lag = maxOf(samples, 'lag');
      r.lag_fault_end = after.length ? n(after[0], 'lag') : null;
      const ins0 = after.length ? n(after[0], 'rows_inserted') : null;
      const firstIns = after.find((s) => ins0 !== null && (n(s, 'rows_inserted') ?? 0) > ins0);
      r.first_insert_s = firstIns ? (firstIns.t_s as number) - tFaultEnd : null;
      // drained = the lag back to normal: at most twice the warm-up median, and at least one second of events
      const lagOk = Math.max(2 * baseline, RATE);
      const back = after.find((s) => n(s, 'lag') !== null && (n(s, 'lag') as number) <= lagOk);
      r.drain_s = back ? (back.t_s as number) - tFaultEnd : null;
      r.peak_drain_rows_s = maxRate(after, 'rows_inserted');
      r.not_ready_s = samples.filter((s) => s.ready === 0).length;
      r.ch_down_s = samples.filter((s) => s.ch_ping === 0).length;
      const last = samples[samples.length - 1] ?? {};
      r.retries = n(last as Sample, 'retries');
      r.failed_batches = n(last as Sample, 'failed_batches');
      r.token_hits = n(last as Sample, 'token_hits');

      // the stored data, right after the drain (before any merge had much time): read directly, not via the proxy
      const t = { t: p.tenant };
      const q1 = await p.ch.query<{ raw: string; fin: string; offs: string }>(
        'SELECT (SELECT count() FROM events_raw WHERE tenant_id = {t:String}) AS raw, (SELECT count() FROM events_raw FINAL WHERE tenant_id = {t:String}) AS fin, (SELECT uniqExact(kafka_partition, kafka_offset) FROM events_raw WHERE tenant_id = {t:String}) AS offs',
        t,
      );
      r.raw_rows = Number(q1[0]?.raw ?? 0);
      r.raw_final = Number(q1[0]?.fin ?? 0);
      r.distinct_offsets = Number(q1[0]?.offs ?? 0);
      r.missing_offsets = sent - (r.distinct_offsets as number);
      r.dup_rows = (r.raw_rows as number) - (r.distinct_offsets as number);
      // duplicated offsets grouped into contiguous runs: a re-inserted batch shows as one run of its size
      const q2 = await p.ch.query<{ runs: string; mx: string }>(
        `SELECT count() AS runs, max(len) AS mx FROM (
           SELECT kafka_partition, g, count() AS len FROM (
             SELECT kafka_partition, toInt64(kafka_offset) - toInt64(row_number() OVER (PARTITION BY kafka_partition ORDER BY kafka_offset)) AS g
             FROM (SELECT kafka_partition, kafka_offset FROM events_raw WHERE tenant_id = {t:String} GROUP BY kafka_partition, kafka_offset HAVING count() > 1)
           ) GROUP BY kafka_partition, g)`,
        t,
      );
      r.dup_runs = Number(q2[0]?.runs ?? 0);
      r.max_dup_run = Number(q2[0]?.mx ?? 0);

      // Path B: merged everything, flush every window, the agg role drains
      await waitFor(async () => (await processedEvents(p!.proc)) >= sent, DRAIN_TIMEOUT_S * 1000, `processor merged ${sent}`);
      const fl = await fetch(`http://localhost:${p.proc.port}/debug/flush?watermark=inf`, { method: 'POST' });
      if (fl.status !== 200) throw new Error(`flush: ${fl.status}`);
      await waitFor(() => fullyCommitted(p!.groups.agg, p!.topics.agg), DRAIN_TIMEOUT_S * 1000, 'agg sink drained');
      for (const w of WINDOWS) {
        const ref = await p.totals('reference', w, RANGE);
        r[`ref_${short(w)}`] = ref;
        r[`a_minus_ref_${short(w)}`] = (await p.totals('path-a', w, RANGE)) - ref;
        r[`b_minus_ref_${short(w)}`] = (await p.totals('path-b', w, RANGE)) - ref;
      }
      r.status = (r.missing_offsets as number) === 0 ? 'OK' : 'MISSING';
    } catch (e) {
      r.status = 'ERROR';
      r.error = (e as Error).message.slice(0, 2000);
      r.log = p?.sink.log.join('').slice(-4000);
    } finally {
      if (faultOn || c.fault !== 'none') await clearAll().catch((e) => console.log(`[w9] clearAll: ${(e as Error).message}`));
      await p?.close().catch(() => undefined);
    }
    epochs.end_epoch = Math.floor(Date.now() / 1000);
    appendFileSync(join(OUT, 'runs.tsv'), row(RUNS_COLS, { ...r, ...epochs }));
    appendFileSync(join(OUT, 'summary.tsv'), row(SUMMARY_COLS, r));
    appendFileSync(join(OUT, 'runs.jsonl'), `${JSON.stringify({ ...r, ...epochs })}\n`);
    console.log(`[w9] #${c.run} ${c.fault}: ${r.status} max_lag=${fmt(r.max_lag)} first_insert=${fmt(r.first_insert_s)}s drain=${fmt(r.drain_s)}s retries=${fmt(r.retries)} hits=${fmt(r.token_hits)} missing=${fmt(r.missing_offsets)} dup=${fmt(r.dup_rows)}/${fmt(r.dup_runs)} produce=${fmt(r.produce_rate_fault)}/s proc=${fmt(r.proc_rate_fault)}/s`);
    await sleep(num('GAP_S', 5) * 1000);
  });
});
