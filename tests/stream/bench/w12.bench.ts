// W12 "Backfill and reprocessing": the measurement harness. Started by loadtests/k6/stage-4/W12/run.sh through
// vitest.config.w12.ts (vitest only because it resolves the suite's helpers; nothing here is a pass/fail test).
//
// Every repeat builds the Stage 4 pipeline on throw-away topics (tests/stream/src/pipeline.ts, 3 partitions; processor
// on METRICS_PORT, sink on SINK_METRICS_PORT, so Prometheus scrapes both) and:
//   0. additive  creates an "additive" design next to Path B: a materialized view on agg_1m that ADDS the cnt of every
//                row the agg sink writes for the day tenant into a SummingMergeTree (what a consumer that increments a
//                counter per emitted record would do)
//   1. day       DAY_EVENTS events over one day of event time (2026-11-28) for the day tenant; settle; Path B, Path A,
//                the additive table and the reference (events_raw FINAL) for the day; a snapshot of Path B's rows
//   2. live      a paced producer starts LIVE_RATE events/s for a second tenant (event time from 2026-11-29 02:00, so
//                beyond every backfill horizon) and runs until step 5; BASE_S seconds of baseline
//   3. backfill  tools/processor-reset backfill --from 2026-11-28 --to 2026-11-29: a temporary processor in its own
//                group (port BACKFILL_PORT, also scraped) reads the day again and re-publishes its windows with the same
//                keys and versions. Path B again, its snapshot compared row by row, the additive table again
//   4. raw       a raw replay: a second raw-role sink in its own group reads the topic from the beginning with
//                another batch size (so other dedup tokens), as an offset reset of the raw sink would. Path A, Path B,
//                events_raw with and without FINAL again
//   5. end       live stops, everything settles, reference vs Path B / Path A per window for the day
// Every second the bench samples the live processor's lag and CPU, the backfill processor's lag, the sinks' lags
// and the live tenant's Path B freshness (event-time head minus the end of its newest stored final 1m window) into
// samples.tsv. Per repeat one row in summary.tsv, its phases in runs.tsv.
import { execFile } from 'node:child_process';
import { resolve, join } from 'node:path';
import { promisify } from 'node:util';
import { appendFileSync, existsSync, mkdirSync, writeFileSync } from 'node:fs';
import { pipeline, streamEvents } from '../src/pipeline.js';
import type { Pipeline } from '../src/pipeline.js';
import { AggProbe, fullyCommitted, processedEvents, produceGolden, sleep, spawnChSink, waitChSinkReady, waitFor } from '../src/processes.js';
import type { ChSinkProcess } from '../src/processes.js';

const env = process.env;
const num = (k: string, d: number) => (env[k] === undefined || env[k] === '' ? d : Number(env[k]));
const run = promisify(execFile);
const REPO = resolve(import.meta.dirname, '../../..');

const OUT = env.W12_OUT ?? '';
const REPS = num('REPS', 3);
const DAY_EVENTS = num('DAY_EVENTS', 86_400);
const LIVE_RATE = num('LIVE_RATE', 200);
const BASE_S = num('BASE_S', 30);
const TAIL_S = num('TAIL_S', 15);
const REPLAY_BATCH = num('REPLAY_BATCH', 7000);
const METRICS_PORT = env.METRICS_PORT || '8042';
const BACKFILL_PORT = env.BACKFILL_PORT || '8041';
const SINK_PORT = env.SINK_METRICS_PORT || '8032';
const REPLAY_SINK_PORT = env.REPLAY_SINK_PORT || '8031';
const TIMEOUT_S = num('PHASE_TIMEOUT_S', 900);

const DAY = { from: '2026-11-28T00:00:00Z', to: '2026-11-29T00:00:00Z' };
const LIVE_FROM = Date.parse('2026-11-29T02:00:00Z');
const TABLES = ['agg_1m', 'agg_1h', 'agg_5m_s1m'];
const WINS = ['1m', '1h', '5m_s1m'] as const;

/** Sum of a metric's samples whose labels match (names with digits too). */
function mv(text: string | null, name: string, labels: Record<string, string> = {}): number | null {
  if (text === null) return null;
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
async function metrics(port: string): Promise<string | null> {
  try {
    const r = await fetch(`http://localhost:${port}/metrics`, { signal: AbortSignal.timeout(2000) });
    return r.ok ? await r.text() : null;
  } catch {
    return null;
  }
}

// ---- live traffic and sampling ---------------------------------------------------------------------------------

/** LIVE_RATE events/s for the live tenant, event time = LIVE_FROM + wall time since the start. */
function liveProducer(p: Pipeline, tenant: string, t0: number) {
  let stop = false;
  let sent = 0;
  const loop = (async () => {
    for (let i = 0; !stop; i++) {
      const tick = Date.now();
      const evs = streamEvents(tenant, Math.max(1, Math.round(LIVE_RATE / 5)), new Date(LIVE_FROM + (tick - t0)).toISOString(), 0.2, 5000 + i);
      await produceGolden(p.topics.src, evs);
      sent += evs.length;
      await sleep(Math.max(0, 200 - (Date.now() - tick)));
    }
  })();
  return {
    sent: () => sent,
    stop: async () => {
      stop = true;
      await loop;
      return sent;
    },
  };
}

const SAMPLE_COLS = ['run', 't_s', 'phase', 'live_sent', 'live_proc_lag', 'live_proc_cpu_s', 'backfill_proc_lag', 'raw_lag', 'agg_lag', 'replay_raw_lag', 'live_fresh_s'];
type Sample = Record<string, number | string | null>;

function sampler(p: Pipeline, liveTenant: string, run: number, t0: number, phase: () => string, live: () => number, out: Sample[]) {
  let stop = false;
  const loop = (async () => {
    while (!stop) {
      const tick = Date.now();
      const [pm, bm, sm, rm] = await Promise.all([metrics(METRICS_PORT), metrics(BACKFILL_PORT), metrics(SINK_PORT), metrics(REPLAY_SINK_PORT)]);
      let fresh: number | null = null;
      try {
        const r = await p.ch.query<{ w: string; n: string }>('SELECT toUnixTimestamp(max(window_start)) AS w, count() AS n FROM agg_1m FINAL WHERE tenant_id = {t:String} AND is_final = 1', { t: liveTenant });
        const head = LIVE_FROM + (tick - t0);
        if (Number(r[0]?.n ?? 0) > 0) fresh = (head - (Number(r[0].w) * 1000 + 60_000)) / 1000;
      } catch {
        fresh = null;
      }
      const s: Sample = {
        run,
        t_s: Math.round((tick - t0) / 100) / 10,
        phase: phase(),
        live_sent: live(),
        live_proc_lag: mv(pm, 'ep_processor_consumer_lag'),
        live_proc_cpu_s: mv(pm, 'process_cpu_seconds_total'),
        backfill_proc_lag: mv(bm, 'ep_processor_consumer_lag'),
        raw_lag: mv(sm, 'ep_ch_sink_consumer_lag', { role: 'raw' }),
        agg_lag: mv(sm, 'ep_ch_sink_consumer_lag', { role: 'agg' }),
        replay_raw_lag: mv(rm, 'ep_ch_sink_consumer_lag', { role: 'raw' }),
        live_fresh_s: fresh,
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

const nums = (xs: Sample[], k: string) => xs.map((s) => s[k]).filter((v): v is number => typeof v === 'number');
const median = (xs: number[]) => (xs.length ? [...xs].sort((a, b) => a - b)[Math.floor(xs.length / 2)] : null);
const max = (xs: number[]) => (xs.length ? Math.max(...xs) : null);
/** CPU cores used by the live processor during a phase. */
function cores(xs: Sample[]): number | null {
  const ys = xs.filter((s) => typeof s.live_proc_cpu_s === 'number');
  if (ys.length < 2) return null;
  const a = ys[0];
  const b = ys[ys.length - 1];
  const dt = (b.t_s as number) - (a.t_s as number);
  return dt > 0 ? ((b.live_proc_cpu_s as number) - (a.live_proc_cpu_s as number)) / dt : null;
}

// ---- output ------------------------------------------------------------------------------------------------------

const RUNS_COLS = ['run', 'rep', 'start_epoch', 'day_done_epoch', 'backfill_epoch', 'backfill_end_epoch', 'replay_epoch', 'replay_end_epoch', 'end_epoch', 'status'];
const SUMMARY_COLS = [
  'run', 'rep', 'status', 'day_events', 'live_sent', 'ref_day',
  'b_day_initial', 'a_day_initial', 'add_day_initial',
  'backfill_s', 'backfill_rows_written', 'b_day_after_backfill', 'add_day_after_backfill', 'b_identical_after_backfill', 'diffs_ref_b_after_backfill',
  'raw_replay_s', 'raw_rows_day', 'raw_final_day', 'a_day_after_replay', 'b_day_after_replay', 'ref_day_after_replay',
  'diffs_ref_b_end', 'diffs_ref_a_end',
  'live_proc_lag_max_base', 'live_proc_lag_max_backfill', 'live_proc_lag_max_replay',
  'live_fresh_s_base', 'live_fresh_s_backfill', 'live_fresh_s_replay', 'live_fresh_s_max_backfill',
  'live_cores_base', 'live_cores_backfill', 'agg_lag_max_backfill', 'raw_lag_max_replay',
];
const fmt = (v: unknown) => (v === undefined || v === null ? '' : typeof v === 'number' ? (Number.isInteger(v) ? String(v) : v.toFixed(3)) : String(v));
const row = (cols: string[], o: Record<string, unknown>) => `${cols.map((c) => fmt(o[c])).join('\t')}\n`;

const probe = new AggProbe();

beforeAll(() => {
  if (!OUT) throw new Error('W12_OUT is not set (run loadtests/k6/stage-4/W12/run.sh)');
  mkdirSync(OUT, { recursive: true });
  if (!existsSync(join(OUT, 'runs.tsv'))) writeFileSync(join(OUT, 'runs.tsv'), `${RUNS_COLS.join('\t')}\n`);
  if (!existsSync(join(OUT, 'summary.tsv'))) writeFileSync(join(OUT, 'summary.tsv'), `${SUMMARY_COLS.join('\t')}\n`);
  if (!existsSync(join(OUT, 'samples.tsv'))) writeFileSync(join(OUT, 'samples.tsv'), `${SAMPLE_COLS.join('\t')}\n`);
});
afterAll(() => probe.close());

describe('W12 backfill and reprocessing', () => {
  it.each(Array.from({ length: REPS }, (_, i) => [`#${i + 1} rep ${i + 1}`, i + 1] as const))('%s', async (_name, rep) => {
    const r: Record<string, unknown> = { run: rep, rep };
    const epochs: Record<string, number> = { start_epoch: Math.floor(Date.now() / 1000) };
    const samples: Sample[] = [];
    let p: Pipeline | undefined;
    let replaySink: ChSinkProcess | undefined;
    let addTable = '';
    let stopSampling: (() => Promise<void>) | undefined;
    let live: ReturnType<typeof liveProducer> | undefined;
    try {
      p = await pipeline({
        tag: 'w12',
        processorEnv: { METRICS_PORT, LAG_POLL_MS: '1000' },
        sinkEnv: { METRICS_PORT: SINK_PORT, LAG_POLL_MS: '1000' },
      });
      const liveTenant = `${p.tenant}_live`;
      const sum = (d: Record<string, unknown[]>) => Object.values(d).reduce((s, x) => s + x.length, 0);

      // 0. the additive design: every agg_1m row the sink writes for the day tenant is ADDED
      addTable = `w12_add_${p.id}`;
      await p.ch.command(`CREATE TABLE ${addTable} (tenant_id LowCardinality(String), type LowCardinality(String), window_start DateTime('UTC'), cnt UInt64)
        ENGINE = SummingMergeTree ORDER BY (tenant_id, type, window_start)`);
      await p.ch.command(`CREATE MATERIALIZED VIEW ${addTable}_mv TO ${addTable} AS SELECT tenant_id, type, window_start, cnt FROM agg_1m WHERE tenant_id = '${p.tenant}'`);
      const additive = async () => Number((await p!.ch.query<{ n: string }>(`SELECT sum(cnt) AS n FROM ${addTable} WHERE tenant_id = {t:String}`, { t: p!.tenant }))[0]?.n ?? 0);
      const rawDay = async () => {
        const q = await p!.ch.query<{ raw: string; fin: string }>(
          'SELECT (SELECT count() FROM events_raw WHERE tenant_id = {t:String}) AS raw, (SELECT count() FROM events_raw FINAL WHERE tenant_id = {t:String}) AS fin',
          { t: p!.tenant },
        );
        return { raw: Number(q[0]?.raw ?? 0), fin: Number(q[0]?.fin ?? 0) };
      };
      const snapshot = async () => JSON.stringify(await Promise.all(TABLES.map((t) => probe.rows(p!.tenant, t))));

      // 1. one day of events, settled
      const day = streamEvents(p.tenant, DAY_EVENTS, DAY.from, 86_400, 1200 + rep);
      await produceGolden(p.topics.src, day);
      await settleAll(p, DAY_EVENTS);
      epochs.day_done_epoch = Math.floor(Date.now() / 1000);
      r.day_events = DAY_EVENTS;
      r.ref_day = await p.totals('reference', '1m', DAY);
      r.b_day_initial = await p.totals('path-b', '1m', DAY);
      r.a_day_initial = await p.totals('path-a', '1m', DAY);
      r.add_day_initial = await additive();
      const before = await snapshot();
      const rowsBefore = await probe.count(p.tenant, 'agg_1m');

      // 2. live traffic, baseline
      const t0 = Date.now();
      let phase = 'base';
      live = liveProducer(p, liveTenant, t0);
      stopSampling = sampler(p, liveTenant, rep, t0, () => phase, () => live!.sent(), samples);
      await sleep(BASE_S * 1000);

      // 3. backfill of the day (Path B), live traffic continuing
      phase = 'backfill';
      epochs.backfill_epoch = Math.floor(Date.now() / 1000);
      const tb = Date.now();
      const bfEnv = { ...process.env, CONSUMER_TOPIC: p.topics.src, LATE_TOPIC: p.topics.late, AGG_TOPIC: p.topics.agg, DLQ_TOPIC: p.topics.dlq, LOG_ENABLED: 'true', KAFKA_LOG_LEVEL: 'error', TIMER_TICK_MS: '200', LAG_POLL_MS: '1000' };
      const out = await run(process.execPath, ['tools/processor-reset/src/cli.ts', 'backfill', '--from', DAY.from, '--to', DAY.to, '--processor-env', 'none', '--port', BACKFILL_PORT, '--quiet-ms', '5000', '--timeout-ms', String(TIMEOUT_S * 1000)], { cwd: REPO, env: bfEnv, timeout: (TIMEOUT_S + 60) * 1000, maxBuffer: 64 * 1024 * 1024 });
      if (!/BACKFILL done/.test(out.stdout)) throw new Error(`backfill did not finish: ${out.stdout.slice(-1500)}`);
      writeFileSync(join(OUT, `backfill-${rep}.log`), out.stdout + out.stderr);
      // its rows reach ClickHouse through the agg role
      await waitFor(() => fullyCommitted(p!.groups.agg, p!.topics.agg), TIMEOUT_S * 1000, 'agg sink drained after the backfill');
      r.backfill_s = (Date.now() - tb) / 1000;
      epochs.backfill_end_epoch = Math.floor(Date.now() / 1000);
      r.backfill_rows_written = (await probe.count(p.tenant, 'agg_1m')) - rowsBefore;
      r.b_day_after_backfill = await p.totals('path-b', '1m', DAY);
      r.add_day_after_backfill = await additive();
      r.b_identical_after_backfill = (await snapshot()) === before ? 1 : 0;
      r.diffs_ref_b_after_backfill = sum(await p.diffs('path-b', DAY));
      phase = 'gap';
      await sleep(TAIL_S * 1000);

      // 4. raw replay: a second raw sink, own group, from the beginning, another batch size
      phase = 'replay';
      epochs.replay_epoch = Math.floor(Date.now() / 1000);
      const tr = Date.now();
      const replayGroup = `w12-replay-${p.id}`;
      replaySink = spawnChSink({ SINK_ROLES: 'raw', CONSUMER_TOPIC: p.topics.src, CONSUMER_GROUP_ID: replayGroup, DLQ_TOPIC: p.topics.dlq, CH_BATCH_MAX_ROWS: String(REPLAY_BATCH), METRICS_PORT: REPLAY_SINK_PORT, DEDUP_POLL_MS: '0' });
      await waitChSinkReady(replaySink);
      await waitFor(() => fullyCommitted(replayGroup, p!.topics.src), TIMEOUT_S * 1000, 'replay sink caught up');
      r.raw_replay_s = (Date.now() - tr) / 1000;
      epochs.replay_end_epoch = Math.floor(Date.now() / 1000);
      await replaySink.stop();
      replaySink = undefined;
      const rd = await rawDay();
      r.raw_rows_day = rd.raw;
      r.raw_final_day = rd.fin;
      r.a_day_after_replay = await p.totals('path-a', '1m', DAY);
      r.b_day_after_replay = await p.totals('path-b', '1m', DAY);
      r.ref_day_after_replay = await p.totals('reference', '1m', DAY);
      phase = 'tail';
      await sleep(TAIL_S * 1000);

      // 5. end: live stops, everything settles
      const liveSent = await live.stop();
      live = undefined;
      r.live_sent = liveSent;
      await settleAll(p, DAY_EVENTS + liveSent);
      await stopSampling();
      stopSampling = undefined;
      r.diffs_ref_b_end = sum(await p.diffs('path-b', DAY));
      r.diffs_ref_a_end = sum(await p.diffs('path-a', DAY));

      const ph = (name: string) => samples.filter((s) => s.phase === name);
      r.live_proc_lag_max_base = max(nums(ph('base'), 'live_proc_lag'));
      r.live_proc_lag_max_backfill = max(nums(ph('backfill'), 'live_proc_lag'));
      r.live_proc_lag_max_replay = max(nums(ph('replay'), 'live_proc_lag'));
      r.live_fresh_s_base = median(nums(ph('base'), 'live_fresh_s'));
      r.live_fresh_s_backfill = median(nums(ph('backfill'), 'live_fresh_s'));
      r.live_fresh_s_replay = median(nums(ph('replay'), 'live_fresh_s'));
      r.live_fresh_s_max_backfill = max(nums(ph('backfill'), 'live_fresh_s'));
      r.live_cores_base = cores(ph('base'));
      r.live_cores_backfill = cores(ph('backfill'));
      r.agg_lag_max_backfill = max(nums(ph('backfill'), 'agg_lag'));
      r.raw_lag_max_replay = max(nums(ph('replay'), 'raw_lag'));
      r.status = 'OK';
    } catch (e) {
      r.status = 'ERROR';
      r.error = (e as Error).message.slice(0, 2000);
      r.log = p?.proc.log.join('').slice(-4000);
    } finally {
      await live?.stop().catch(() => undefined);
      await stopSampling?.().catch(() => undefined);
      await replaySink?.stop().catch(() => undefined);
      if (p && addTable) {
        await p.ch.command(`DROP TABLE IF EXISTS ${addTable}_mv`).catch(() => undefined);
        await p.ch.command(`DROP TABLE IF EXISTS ${addTable}`).catch(() => undefined);
      }
      await p?.close().catch(() => undefined);
    }
    epochs.end_epoch = Math.floor(Date.now() / 1000);
    appendFileSync(join(OUT, 'runs.tsv'), row(RUNS_COLS, { ...r, ...epochs }));
    appendFileSync(join(OUT, 'summary.tsv'), row(SUMMARY_COLS, r));
    appendFileSync(join(OUT, 'runs.jsonl'), `${JSON.stringify({ ...r, ...epochs })}\n`);
    console.log(`[w12] #${rep}: ${r.status} ref=${fmt(r.ref_day)} B ${fmt(r.b_day_initial)}->${fmt(r.b_day_after_backfill)} (identical ${fmt(r.b_identical_after_backfill)}) additive ${fmt(r.add_day_initial)}->${fmt(r.add_day_after_backfill)} A ${fmt(r.a_day_initial)}->${fmt(r.a_day_after_replay)} backfill ${fmt(r.backfill_s)}s replay ${fmt(r.raw_replay_s)}s`);
    await sleep(3000);
  });
});

/** p.settle(), with PHASE_TIMEOUT_S instead of its fixed 60 s (a day of events, plus the live tenant). */
async function settleAll(p: Pipeline, merged: number) {
  await waitFor(async () => (await processedEvents(p.proc)) >= merged, TIMEOUT_S * 1000, `processor merged ${merged}`);
  const fl = await fetch(`http://localhost:${p.proc.port}/debug/flush?watermark=inf`, { method: 'POST' });
  if (fl.status !== 200) throw new Error(`flush: ${fl.status}`);
  await waitFor(async () => (await fullyCommitted(p.groups.raw, p.topics.src)) && (await fullyCommitted(p.groups.agg, p.topics.agg)), TIMEOUT_S * 1000, 'sink roles drained');
}
