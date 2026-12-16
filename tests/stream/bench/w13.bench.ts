// W13 "Custom vs Kafka Streams": the measurement harness. Started by loadtests/k6/stage-4/W13/run.sh through
// vitest.config.w13.ts (vitest only because it resolves the suite's helpers; nothing here is a pass/fail test).
//
// Engines (ENGINES, alternated within each repeat):
//   custom    the Stage 4 processor (services/processor) + the agg sink into Path B, via tests/stream/src/pipeline.ts
//   ks-alos   loadtests/k6/stage-4/W13/kstreams (Kafka Streams), processing.guarantee=at_least_once
//   ks-eos    the same, exactly_once_v2
// Both kinds read the same kind of topic (3 partitions, the API's JSON envelope) with the same events (same seeds), and
// both run the 1-minute tumbling count/sum with lateness 10 s + 120 s and finals only. Every run:
//   A. clean drain   BACKLOG events of 2026-11-28 00:00-03:00 (LATE_FRAC of them shifted back by 10-600 s: late) and a
//                    closing event per partition and type at 04:00 are produced while the engine is stopped; the engine
//                    starts and reads them. drain_s = start -> every source partition read to its end; e2e_s = start ->
//                    every (type, minute) of the range final in the output (Path B rows / the output topic)
//   B. crash         the same for 05:00-08:00 (closer 09:00), started from A's state; SIGKILL when half the backlog is
//                    read, restart at once. restart_ready_s = restart -> ready (custom /readyz, Kafka Streams RUNNING);
//                    crash_drain_s = start -> read to the end, crash included
//   C. restore       graceful stop and restart; Kafka Streams with its state directory deleted first (a new machine:
//                    restore from the changelog topics). restore_ready_s = start -> ready
// Output per (type, minute) is compared with the counts of ALL produced events (late ones too) and with the custom run
// of the same repeat. One row per run in summary.tsv, the windows in windows.tsv, a 1 s timeline in samples.tsv.
import { spawn } from 'node:child_process';
import type { ChildProcess } from 'node:child_process';
import { appendFileSync, existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { randomUUID } from 'node:crypto';
import { createKafka, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import { fetchAggregates } from '@eventpulse/agg-queries';
import { mulberry32 } from '../src/fixtures.js';
import { pipeline, streamEvents } from '../src/pipeline.js';
import type { Pipeline } from '../src/pipeline.js';
import type { GoldenEvent } from '../src/golden.js';
import { createTopic, deleteTopic, produceGolden, produceToPartition, sleep, waitFor, withAdmin } from '../src/processes.js';

const env = process.env;
const num = (k: string, d: number) => (env[k] === undefined || env[k] === '' ? d : Number(env[k]));

const OUT = env.W13_OUT ?? '';
const REPS = num('REPS', 3);
const ENGINES = (env.ENGINES || 'custom,ks-alos,ks-eos').split(',').map((s) => s.trim()).filter(Boolean);
const BACKLOG = num('BACKLOG', 300_000);
const LATE_FRAC = num('LATE_FRAC', 0.02);
const PARTITIONS = 3;
const SESSION_TIMEOUT_MS = num('SESSION_TIMEOUT_MS', 10_000);
const GRACE_MS = num('GRACE_MS', 130_000);
const CUSTOM_PORT = env.METRICS_PORT || '8042';
const KS_PORT = env.KS_METRICS_PORT || '8040';
const SINK_PORT = env.SINK_METRICS_PORT || '8032';
const KS_JAR = env.KS_JAR || resolve(import.meta.dirname, '../../../loadtests/k6/stage-4/W13/kstreams/target/w13-kstreams.jar');
const KS_HEAP = env.KS_HEAP || '512m';
const KS_COMMIT_INTERVAL_MS = env.KS_COMMIT_INTERVAL_MS || '';
const TIMEOUT_S = num('PHASE_TIMEOUT_S', 600);
const TYPES = ['click', 'view', 'buy', 'scroll'];
const MIN = 60_000;

const BACKLOGS = {
  A: { from: '2026-11-28T00:00:00Z', to: '2026-11-28T03:00:00Z', closer: '2026-11-28T04:00:00Z', seed: 1301 },
  B: { from: '2026-11-28T05:00:00Z', to: '2026-11-28T08:00:00Z', closer: '2026-11-28T09:00:00Z', seed: 1302 },
} as const;
type BacklogId = keyof typeof BACKLOGS;
const WINDOWS_PER_BACKLOG = (b: BacklogId) => TYPES.length * ((Date.parse(BACKLOGS[b].to) - Date.parse(BACKLOGS[b].from)) / MIN);

/** ClickHouse DateTime strings come without a zone: they are UTC. */
const ms = (s: string | number) => (typeof s === 'number' ? s : Date.parse(/[zZ]|[+-]\d\d:\d\d$/.test(s) ? s.replace(' ', 'T') : `${s.replace(' ', 'T')}Z`));

// ---- input ---------------------------------------------------------------------------------------------------------

/** streamEvents over the range, then LATE_FRAC of the events moved back by 10-600 s at the same stream position. */
function backlog(tenant: string, b: BacklogId): { events: GoldenEvent[]; late: number } {
  const def = BACKLOGS[b];
  const span = (Date.parse(def.to) - Date.parse(def.from)) / 1000;
  const events = streamEvents(tenant, BACKLOG, def.from, span, def.seed);
  const rand = mulberry32(def.seed + 7);
  let late = 0;
  for (const e of events) {
    if (rand() >= LATE_FRAC) continue;
    const back = 10_000 + Math.floor(rand() * 590_000);
    const t = Math.max(Date.parse(def.from), Date.parse(e.occurred_at) - back);
    e.occurred_at = new Date(t).toISOString();
    e.received_at = new Date(t + 300).toISOString();
    late++;
  }
  return { events, late };
}

/** One event per source partition and type at the closer time: moves every watermark / stream time past the range. */
async function produceCloser(topic: string, tenant: string, b: BacklogId) {
  const t = BACKLOGS[b].closer;
  for (let p = 0; p < PARTITIONS; p++) {
    await produceToPartition(topic, p, TYPES.map((type) => ({
      event_id: randomUUID(), tenant_id: tenant, type, occurred_at: t, received_at: t, payload: { value: 0 },
    })));
  }
}

/** Counts of ALL events per type|window_start_ms (no event dropped). */
function expected(events: GoldenEvent[]): Map<string, number> {
  const m = new Map<string, number>();
  for (const e of events) {
    const w = Math.floor(Date.parse(e.occurred_at) / MIN) * MIN;
    const k = `${e.type}|${w}`;
    m.set(k, (m.get(k) ?? 0) + 1);
  }
  return m;
}

// ---- process helpers -----------------------------------------------------------------------------------------------

/** utime + stime in seconds, and VmRSS in bytes, of a live pid (null once it exited). */
function procStat(pid: number | undefined): { cpu: number; rss: number } | null {
  if (!pid) return null;
  try {
    const stat = readFileSync(`/proc/${pid}/stat`, 'utf8');
    const f = stat.slice(stat.lastIndexOf(')') + 2).split(' ');
    const cpu = (Number(f[11]) + Number(f[12])) / 100;
    const rssKb = Number(/VmRSS:\s+(\d+)/.exec(readFileSync(`/proc/${pid}/status`, 'utf8'))?.[1] ?? 0);
    return { cpu, rss: rssKb * 1024 };
  } catch {
    return null;
  }
}

async function topicEnds(topic: string): Promise<number[]> {
  return withAdmin(async (a) => (await a.fetchTopicOffsets(topic)).sort((x: any, y: any) => x.partition - y.partition).map((e: any) => Number(e.high)));
}

/** A running engine, whichever kind. */
interface Engine {
  pid(): number | undefined;
  /** Next offset per source partition this process has read up to. */
  positions(): Promise<number[]>;
  ready(): Promise<boolean>;
  kill(): Promise<void>;
  stop(): Promise<void>;
  /** Final (type|window_start_ms -> cnt) of a range, and how many output records carried them. */
  windows(b: BacklogId): Promise<{ win: Map<string, number>; records: number }>;
  /** How many (type, minute) windows of the range are final in the output. */
  finals(b: BacklogId): Promise<number>;
}

// -- custom
function customEngine(p: Pipeline, tenant: string): Engine {
  return {
    pid: () => p.proc.proc.pid,
    async positions() {
      try {
        const st = await p.proc.stats();
        return Array.from({ length: PARTITIONS }, (_, i) => Number((st.partitions as any)[i]?.position ?? 0));
      } catch {
        return [];
      }
    },
    async ready() {
      try {
        return (await fetch(`http://localhost:${p.proc.port}/readyz`, { signal: AbortSignal.timeout(1000) })).ok;
      } catch {
        return false;
      }
    },
    async kill() {
      p.proc.proc.kill('SIGKILL');
      await p.proc.exited;
    },
    async stop() {
      await p.proc.stop();
    },
    async windows(b) {
      const rows = await fetchAggregates(p.ch, 'path-b', { tenant, window: '1m', from: BACKLOGS[b].from, to: BACKLOGS[b].to });
      const win = new Map<string, number>();
      for (const r of rows) {
        const k = `${r.type}|${ms(r.windowStart)}`;
        win.set(k, (win.get(k) ?? 0) + r.cnt);
      }
      return { win, records: rows.length };
    },
    async finals(b) {
      // A (type, minute) is final once every source partition's row of it is final (one row per source partition).
      const fin = await p.ch.query<{ n: string }>(
        `SELECT count() AS n FROM (SELECT type, window_start, min(is_final) AS f FROM agg_1m FINAL
           WHERE tenant_id = {t:String} AND window_start >= {f:DateTime('UTC')} AND window_start < {to:DateTime('UTC')} GROUP BY type, window_start) WHERE f = 1`,
        { t: tenant, f: BACKLOGS[b].from.replace('T', ' ').replace('Z', ''), to: BACKLOGS[b].to.replace('T', ' ').replace('Z', '') },
      );
      return Number(fin[0]?.n ?? 0);
    },
  };
}

// -- Kafka Streams
interface KsOutput { win: Map<string, number>; records: Map<string, number>; stop(): Promise<void> }

/** Reads the Kafka Streams output topic (read_committed) for the whole run. */
async function outputReader(topic: string): Promise<KsOutput> {
  const consumer = createKafka({ ...loadKafkaClientConfig(env, 'w13-output'), logLevel: 'error' } as any).consumer({ kafkaJS: { groupId: `w13-read-${randomUUID()}`, fromBeginning: true, autoCommit: false } } as any);
  const win = new Map<string, number>();
  const records = new Map<string, number>();
  await consumer.connect();
  await consumer.subscribe({ topics: [topic] });
  await consumer.run({
    eachMessage: async ({ message }: any) => {
      const o = JSON.parse(message.value.toString());
      const k = `${o.type}|${Number(o.window_start)}`;
      win.set(k, Number(o.cnt));
      records.set(k, (records.get(k) ?? 0) + 1);
    },
  });
  return { win, records, stop: () => consumer.disconnect() };
}

function ksEngine(o: { appId: string; input: string; output: string; guarantee: string; stateDir: string; log: string; reader: KsOutput }): Engine & { start(): void } {
  let proc: ChildProcess | undefined;
  let exited: Promise<void> = Promise.resolve();
  const metrics = async () => {
    try {
      const r = await fetch(`http://localhost:${KS_PORT}/metrics`, { signal: AbortSignal.timeout(1000) });
      return r.ok ? await r.text() : '';
    } catch {
      return '';
    }
  };
  return {
    start() {
      proc = spawn('java', [`-Xmx${KS_HEAP}`, '-jar', KS_JAR], {
        env: {
          ...env, APP_ID: o.appId, INPUT_TOPIC: o.input, OUTPUT_TOPIC: o.output, GUARANTEE: o.guarantee, STATE_DIR: o.stateDir,
          METRICS_PORT: KS_PORT, SESSION_TIMEOUT_MS: String(SESSION_TIMEOUT_MS), GRACE_MS: String(GRACE_MS), COMMIT_INTERVAL_MS: KS_COMMIT_INTERVAL_MS,
          KAFKA_BROKERS: env.KAFKA_BROKERS || 'localhost:9092,localhost:9094,localhost:9096',
        },
        stdio: ['ignore', 'pipe', 'pipe'],
      });
      proc.stdout?.on('data', (d) => appendFileSync(o.log, d));
      proc.stderr?.on('data', (d) => appendFileSync(o.log, d));
      const p = proc;
      exited = new Promise((r) => p.once('exit', () => r()));
    },
    pid: () => proc?.pid,
    async positions() {
      const t = await metrics();
      const out = Array.from({ length: PARTITIONS }, () => 0);
      for (const m of t.matchAll(/^w13_ks_input_position\{partition="(\d+)"\} (\d+)/gm)) out[Number(m[1])] = Number(m[2]);
      return t ? out : [];
    },
    async ready() {
      try {
        return (await fetch(`http://localhost:${KS_PORT}/health`, { signal: AbortSignal.timeout(1000) })).ok;
      } catch {
        return false;
      }
    },
    async kill() {
      proc?.kill('SIGKILL');
      await exited;
    },
    async stop() {
      proc?.kill('SIGTERM');
      await Promise.race([exited, sleep(30_000)]);
      if (proc && proc.exitCode === null && proc.signalCode === null) proc.kill('SIGKILL');
      await exited;
    },
    async windows(b) {
      const from = Date.parse(BACKLOGS[b].from);
      const to = Date.parse(BACKLOGS[b].to);
      const win = new Map<string, number>();
      let records = 0;
      for (const [k, v] of o.reader.win) {
        const w = Number(k.split('|')[1]);
        if (w >= from && w < to) {
          win.set(k, v);
          records += o.reader.records.get(k) ?? 0;
        }
      }
      return { win, records };
    },
    async finals(b) {
      return (await this.windows(b)).win.size;
    },
  };
}

// ---- measurement ---------------------------------------------------------------------------------------------------

const SAMPLE_COLS = ['run', 'engine', 'phase', 't_s', 'read', 'end', 'cpu_s', 'rss_mb', 'windows_out'];

/** Waits for a condition, sampling progress every 250 ms (a line per second to samples.tsv). */
async function track(e: Engine, ctx: { run: number; engine: string; phase: string; t0: number; ends: number[]; b: BacklogId }, until: (s: { read: number; end: number; windows: number }) => boolean, also?: (s: { read: number }) => Promise<void> | void) {
  const total = ctx.ends.reduce((a, x) => a + x, 0);
  const deadline = Date.now() + TIMEOUT_S * 1000;
  let lastLine = 0;
  for (;;) {
    const pos = await e.positions();
    const read = pos.reduce((a, x, i) => a + Math.min(x, ctx.ends[i] ?? 0), 0);
    const windows = await e.finals(ctx.b).catch(() => 0);
    if (Date.now() - lastLine >= 1000) {
      lastLine = Date.now();
      const st = procStat(e.pid());
      appendFileSync(join(OUT, 'samples.tsv'), `${[ctx.run, ctx.engine, ctx.phase, ((Date.now() - ctx.t0) / 1000).toFixed(1), read, total, st?.cpu ?? '', st ? (st.rss / 2 ** 20).toFixed(1) : '', windows].join('\t')}\n`);
    }
    if (also) await also({ read });
    if (until({ read, end: total, windows })) return (Date.now() - ctx.t0) / 1000;
    if (Date.now() > deadline) throw new Error(`${ctx.engine} ${ctx.phase}: timed out (read ${read}/${total}, windows ${windows})`);
    await sleep(250);
  }
}

function compare(got: Map<string, number>, want: Map<string, number>) {
  let equal = 0;
  let short = 0;
  let over = 0;
  let missing = 0;
  let counted = 0;
  for (const [k, w] of want) {
    const g = got.get(k);
    if (g === undefined) missing++;
    else if (g === w) equal++;
    else if (g < w) short++;
    else over++;
    counted += g ?? 0;
  }
  return { equal, short, over, missing, counted };
}

function diffWindows(a: Map<string, number>, b: Map<string, number>) {
  let n = 0;
  let events = 0;
  for (const k of new Set([...a.keys(), ...b.keys()])) {
    const d = Math.abs((a.get(k) ?? 0) - (b.get(k) ?? 0));
    if (d) {
      n++;
      events += d;
    }
  }
  return { n, events };
}

// ---- output --------------------------------------------------------------------------------------------------------

const RUNS_COLS = ['run', 'rep', 'engine', 'start_epoch', 'a_epoch', 'b_epoch', 'kill_epoch', 'c_epoch', 'end_epoch', 'status'];
const SUMMARY_COLS = [
  'run', 'rep', 'engine', 'status', 'backlog', 'late_a',
  'drain_s', 'eps', 'e2e_s', 'cpu_s_drain', 'cpu_ms_per_1k', 'rss_mb_peak',
  'win_expected', 'win_equal', 'win_short', 'win_over', 'win_missing', 'counted_a', 'dropped_a', 'diff_vs_custom_windows', 'diff_vs_custom_events',
  'killed_at_read', 'restart_ready_s', 'crash_drain_s', 'crash_e2e_s', 'dup_records_b', 'counted_b', 'dropped_b', 'diff_vs_custom_windows_b',
  'restore_ready_s', 'restored_records', 'changelog_records', 'internal_topics', 'state_dir_mb',
];
const fmt = (v: unknown) => (v === undefined || v === null ? '' : typeof v === 'number' ? (Number.isInteger(v) ? String(v) : v.toFixed(3)) : String(v));
const row = (cols: string[], o: Record<string, unknown>) => `${cols.map((c) => fmt(o[c])).join('\t')}\n`;

/** The windows of the latest custom run (every run has the same events: same seeds), for the cross-engine comparison. */
const customWindows = new Map<string, Map<string, number>>();

beforeAll(() => {
  if (!OUT) throw new Error('W13_OUT is not set (run loadtests/k6/stage-4/W13/run.sh)');
  mkdirSync(OUT, { recursive: true });
  for (const [f, cols] of [['runs.tsv', RUNS_COLS], ['summary.tsv', SUMMARY_COLS], ['samples.tsv', SAMPLE_COLS], ['windows.tsv', ['run', 'engine', 'backlog', 'type', 'window_start', 'cnt', 'expected_all']]] as const) {
    if (!existsSync(join(OUT, f))) writeFileSync(join(OUT, f), `${cols.join('\t')}\n`);
  }
  if (ENGINES.some((e) => e.startsWith('ks')) && !existsSync(KS_JAR)) throw new Error(`${KS_JAR} is missing (run.sh builds it with mvn)`);
});

const MATRIX = Array.from({ length: REPS }, (_, r) => {
  const order = ENGINES.map((_, i) => ENGINES[(i + r) % ENGINES.length]);
  return order.map((engine) => ({ rep: r + 1, engine }));
}).flat().map((x, i) => [`#${i + 1} rep ${x.rep} ${x.engine}`, i + 1, x.rep, x.engine] as const);

describe('W13 custom vs Kafka Streams', () => {
  it.each(MATRIX)('%s', async (_name, run, rep, engine) => {
    const r: Record<string, unknown> = { run, rep, engine, backlog: BACKLOG };
    const epochs: Record<string, number> = { start_epoch: Math.floor(Date.now() / 1000) };
    const now = () => Math.floor(Date.now() / 1000);
    let p: Pipeline | undefined;
    let ks: ReturnType<typeof ksEngine> | undefined;
    let reader: KsOutput | undefined;
    const ksTopics: string[] = [];
    let appId = '';
    try {
      // -- set up (engine stopped), tenant and topics
      let e: Engine;
      let src: string;
      let tenant: string;
      let restartEngine: () => Promise<void>;
      const custom = engine === 'custom';
      if (custom) {
        p = await pipeline({
          tag: 'w13',
          partitions: PARTITIONS,
          processorEnv: { METRICS_PORT: CUSTOM_PORT, CONSUMER_SESSION_TIMEOUT_MS: String(SESSION_TIMEOUT_MS), CONSUMER_HEARTBEAT_INTERVAL_MS: String(Math.max(500, SESSION_TIMEOUT_MS / 3)), IDLE_TIMEOUT_MS: '86400000', LAG_POLL_MS: '1000' },
          sinkEnv: { METRICS_PORT: SINK_PORT },
        });
        await p.proc.stop();
        src = p.topics.src;
        tenant = p.tenant;
        e = customEngine(p, tenant);
        const pp = p;
        restartEngine = async () => {
          await pp.startProcessor();
        };
      } else {
        const id = randomUUID().slice(0, 8);
        tenant = `w13_${id}`;
        src = await createTopic(PARTITIONS);
        const out = await createTopic(PARTITIONS);
        ksTopics.push(src, out);
        appId = `w13-${engine}-${id}`;
        reader = await outputReader(out);
        const stateDir = join(OUT, `state-${run}`);
        ks = ksEngine({ appId, input: src, output: out, guarantee: engine === 'ks-eos' ? 'exactly_once_v2' : 'at_least_once', stateDir, log: join(OUT, `ks-${run}.log`), reader });
        e = ks;
        const kk = ks;
        restartEngine = async () => {
          kk.start();
          await waitFor(() => kk.ready(), TIMEOUT_S * 1000, 'Kafka Streams RUNNING');
        };
      }
      const startNoWait = async () => {
        if (custom) await p!.startProcessor();
        else ks!.start();
      };

      // -- A. clean drain
      const A = backlog(tenant, 'A');
      r.late_a = A.late;
      await produceGolden(src, A.events);
      await produceCloser(src, tenant, 'A');
      let ends = await topicEnds(src);
      epochs.a_epoch = now();
      let t0 = Date.now();
      const cpu0 = { v: 0 };
      await startNoWait();
      cpu0.v = procStat(e.pid())?.cpu ?? 0;
      let rssPeak = 0;
      const wantA = expected(A.events);
      const total = ends.reduce((a, x) => a + x, 0);
      r.drain_s = await track(e, { run, engine, phase: 'A', t0, ends, b: 'A' }, (s) => s.read >= s.end, () => {
        rssPeak = Math.max(rssPeak, procStat(e.pid())?.rss ?? 0);
      });
      const cpuDrain = (procStat(e.pid())?.cpu ?? 0) - cpu0.v;
      r.eps = total / (r.drain_s as number);
      r.cpu_s_drain = cpuDrain;
      r.cpu_ms_per_1k = (cpuDrain * 1000) / (total / 1000);
      r.e2e_s = await track(e, { run, engine, phase: 'A-e2e', t0, ends, b: 'A' }, (s) => s.windows >= WINDOWS_PER_BACKLOG('A'), () => {
        rssPeak = Math.max(rssPeak, procStat(e.pid())?.rss ?? 0);
      });
      await sleep(2000); // late updates of the last windows (custom), stragglers
      const gotA = await e.windows('A');
      const cA = compare(gotA.win, wantA);
      r.win_expected = wantA.size;
      r.win_equal = cA.equal;
      r.win_short = cA.short;
      r.win_over = cA.over;
      r.win_missing = cA.missing;
      r.counted_a = cA.counted;
      r.dropped_a = BACKLOG - cA.counted;
      if (custom) customWindows.set('A', gotA.win);
      else if (customWindows.has('A')) {
        const d = diffWindows(gotA.win, customWindows.get('A')!);
        r.diff_vs_custom_windows = d.n;
        r.diff_vs_custom_events = d.events;
      }
      for (const [k, want] of wantA) {
        const [type, w] = k.split('|');
        appendFileSync(join(OUT, 'windows.tsv'), `${[run, engine, 'A', type, new Date(Number(w)).toISOString(), gotA.win.get(k) ?? '', want].join('\t')}\n`);
      }

      // -- B. crash at half the backlog, restart at once
      await e.stop();
      const B = backlog(tenant, 'B');
      const endsBefore = await topicEnds(src);
      await produceGolden(src, B.events);
      await produceCloser(src, tenant, 'B');
      ends = await topicEnds(src);
      const half = endsBefore.reduce((a, x) => a + x, 0) + Math.floor(B.events.length / 2);
      epochs.b_epoch = now();
      t0 = Date.now();
      await startNoWait();
      let killed = false;
      await track(e, { run, engine, phase: 'B', t0, ends, b: 'B' }, () => killed, async (s) => {
        if (!killed && s.read >= half) {
          r.killed_at_read = s.read;
          epochs.kill_epoch = now();
          await e.kill();
          killed = true;
        }
      });
      const tr = Date.now();
      await restartEngine();
      r.restart_ready_s = (Date.now() - tr) / 1000;
      r.crash_drain_s = await track(e, { run, engine, phase: 'B-restart', t0, ends, b: 'B' }, (s) => s.read >= s.end);
      r.crash_e2e_s = await track(e, { run, engine, phase: 'B-e2e', t0, ends, b: 'B' }, (s) => s.windows >= WINDOWS_PER_BACKLOG('B'));
      await sleep(2000);
      const gotB = await e.windows('B');
      const cB = compare(gotB.win, expected(B.events));
      r.counted_b = cB.counted;
      r.dropped_b = BACKLOG - cB.counted;
      r.dup_records_b = custom ? '' : gotB.records - gotB.win.size;
      if (custom) customWindows.set('B', gotB.win);
      else if (customWindows.has('B')) r.diff_vs_custom_windows_b = diffWindows(gotB.win, customWindows.get('B')!).n;

      // -- C. graceful stop, restart (Kafka Streams: from the changelog, state directory deleted)
      await e.stop();
      if (!custom) {
        r.state_dir_mb = Number((await dirMb(join(OUT, `state-${run}`))).toFixed(2));
        rmSync(join(OUT, `state-${run}`), { recursive: true, force: true });
        const topics: string[] = await withAdmin((a) => a.listTopics());
        const internal = topics.filter((t) => t.startsWith(`${appId}-`));
        r.internal_topics = internal.length;
        let cl = 0;
        for (const t of internal.filter((t) => t.endsWith('-changelog'))) cl += (await topicEnds(t)).reduce((a, x) => a + x, 0);
        r.changelog_records = cl;
      }
      epochs.c_epoch = now();
      const tc = Date.now();
      await restartEngine();
      r.restore_ready_s = (Date.now() - tc) / 1000;
      if (!custom) {
        await sleep(2000);
        const m = await fetch(`http://localhost:${KS_PORT}/metrics`).then((x) => x.text()).catch(() => '');
        r.restored_records = Number(/^w13_ks_restored_records_total (\S+)/m.exec(m)?.[1] ?? NaN);
      }
      r.rss_mb_peak = rssPeak / 2 ** 20;
      await e.stop();
      r.status = 'OK';
    } catch (err) {
      r.status = 'ERROR';
      r.error = (err as Error).message.slice(0, 2000);
      r.log = p?.proc.log.join('').slice(-3000);
    } finally {
      await ks?.stop().catch(() => undefined);
      await reader?.stop().catch(() => undefined);
      await p?.close().catch(() => undefined);
      if (appId) {
        const topics: string[] = await withAdmin((a) => a.listTopics()).catch(() => []);
        for (const t of [...ksTopics, ...topics.filter((t) => t.startsWith(`${appId}-`))]) await deleteTopic(t);
        rmSync(join(OUT, `state-${run}`), { recursive: true, force: true });
      }
    }
    epochs.end_epoch = Math.floor(Date.now() / 1000);
    appendFileSync(join(OUT, 'runs.tsv'), row(RUNS_COLS, { ...r, ...epochs }));
    appendFileSync(join(OUT, 'summary.tsv'), row(SUMMARY_COLS, r));
    appendFileSync(join(OUT, 'runs.jsonl'), `${JSON.stringify({ ...r, ...epochs })}\n`);
    console.log(`[w13] #${run} ${engine}: ${r.status} drain ${fmt(r.drain_s)}s (${fmt(r.eps)}/s) e2e ${fmt(r.e2e_s)}s dropped ${fmt(r.dropped_a)} vs-custom ${fmt(r.diff_vs_custom_windows)} restart ${fmt(r.restart_ready_s)}s dup ${fmt(r.dup_records_b)} restore ${fmt(r.restore_ready_s)}s ${r.error ?? ''}`);
    await sleep(3000);
  });
});

async function dirMb(dir: string): Promise<number> {
  const { readdirSync, statSync } = await import('node:fs');
  let bytes = 0;
  const walk = (d: string) => {
    for (const f of readdirSync(d, { withFileTypes: true })) {
      const pth = join(d, f.name);
      if (f.isDirectory()) walk(pth);
      else if (f.isFile()) bytes += statSync(pth).size;
    }
  };
  if (existsSync(dir)) walk(dir);
  return bytes / 2 ** 20;
}
