// W6 "Tiny inserts and too many parts": the measurement harness. Started by loadtests/k6/stage-4/W6/run.sh through
// vitest.config.w6.ts (vitest only because it resolves the suite's helpers; nothing here is a pass/fail test).
//
// Every run writes into its OWN table in the test database, w6_<run>_<id> (CREATE TABLE ... AS events_raw: the same
// columns, engine, partition and sort key, but no materialized views hang off it), so its parts, merges and query
// latency belong to that run alone. The table is dropped at the end; system.part_log keeps its history.
//
//   sink   the real sink-clickhouse (role raw) reads a throw-away 3-partition topic that a paced producer fills with
//          RATE events/s for STREAM_S s, and writes into the run's table (CH_TABLE). A cell is "<rows>@<ms>[a]":
//          CH_BATCH_MAX_ROWS=<rows>, CH_FLUSH_INTERVAL_MS=<ms>, a = CH_ASYNC_INSERT=true. After the stream the sink
//          gets TAIL_S more seconds, then it is stopped: a sink that cannot keep up shows as rows not stored.
//   burst  no sink: CONC concurrent clients insert ONE row per INSERT as fast as they can for BURST_S s, straight into
//          the run's table. "<conc>" or "<conc>a" (async_insert=1, wait_for_async_insert=1). This is the probe that
//          pushes ClickHouse towards parts_to_delay_insert / parts_to_throw_insert.
//
// Every second the bench samples the table's active parts (total and the largest partition), running merges and,
// for sink runs, the sink's /metrics; every PROBE_S s it times a dashboard-like query on the table. Per run it writes
// one row to summary.tsv, the run's time window to runs.tsv and everything to runs.jsonl.
import { appendFileSync, existsSync, mkdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { Ch, loadChConfig } from '@eventpulse/clickhouse';
import { createKafka, encodeEvent, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import { mulberry32, seededUuid } from '../src/fixtures.js';
import { createTopic, deleteTopic, sleep, spawnChSink, waitChSinkReady } from '../src/processes.js';
import type { ChSinkProcess } from '../src/processes.js';

const env = process.env;
const num = (k: string, d: number) => (env[k] === undefined || env[k] === '' ? d : Number(env[k]));
const list = (k: string, d: string) => (env[k] || d).split(/[\s,]+/).filter(Boolean);
const count = (s: string) => {
  const m = /^(\d+(?:\.\d+)?)([kKmM]?)$/.exec(s);
  if (!m) throw new Error(`bad number "${s}" (e.g. 1, 100, 10k)`);
  return Math.round(Number(m[1]) * (m[2] === '' ? 1 : /k/i.test(m[2]) ? 1e3 : 1e6));
};

const OUT = env.W6_OUT ?? '';
const REPS = num('REPS', 3);
const PHASES = list('PHASES', 'sink burst');
const SINK_CELLS = list('SINK_CELLS', '1@30000 100@30000 1k@30000 10k@30000 100k@30000 100k@100 10k@1000 100k@5000 1@1000a');
const BURST_CELLS = list('BURST_CELLS', '1 8 32 32a');
const RATE = num('RATE', 2000);
const STREAM_S = num('STREAM_S', 120);
const TAIL_S = num('TAIL_S', 30);
const BURST_S = num('BURST_S', 60);
const PROBE_S = num('PROBE_S', 5);
const PARTITIONS = 3;
const SINK_PORT = env.SINK_METRICS_PORT || '8032';
const SEED = num('SEED', 6);
const TYPES_N = 20;

interface Cell {
  run: number;
  rep: number;
  phase: 'sink' | 'burst';
  cell: string;
  rows?: number;
  interval_ms?: number;
  conc?: number;
  async: boolean;
}

function parse(phase: 'sink' | 'burst', cell: string): Omit<Cell, 'run' | 'rep'> {
  const async = cell.endsWith('a');
  const body = async ? cell.slice(0, -1) : cell;
  if (phase === 'burst') return { phase, cell, conc: count(body), async };
  const [r, ms] = body.split('@');
  if (!ms) throw new Error(`sink cell "${cell}" must be <rows>@<ms>[a]`);
  return { phase, cell, rows: count(r), interval_ms: count(ms), async };
}

/** Per repeat: every cell, in an order rotated by one per repeat. */
function plan(): Cell[] {
  const all: Omit<Cell, 'run' | 'rep'>[] = [];
  if (PHASES.includes('sink')) for (const c of SINK_CELLS) all.push(parse('sink', c));
  if (PHASES.includes('burst')) for (const c of BURST_CELLS) all.push(parse('burst', c));
  const cells: Cell[] = [];
  for (let rep = 1; rep <= REPS; rep++) {
    const k = all.length ? (rep - 1) % all.length : 0;
    for (const c of [...all.slice(k), ...all.slice(0, k)]) cells.push({ run: 0, rep, ...c });
  }
  return cells.map((c, i) => ({ ...c, run: i + 1 }));
}

/** Sum of a metric's samples whose labels match. */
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

/** A quantile from a Prometheus histogram's cumulative buckets (upper bound of the bucket it falls in). */
function histQuantile(text: string, name: string, q: number, labels: Record<string, string> = {}): number | null {
  const b: [number, number][] = [];
  for (const line of text.split('\n')) {
    const m = new RegExp(`^${name}_bucket\\{([^}]*)\\} (\\S+)$`).exec(line);
    if (!m) continue;
    const ls = Object.fromEntries(m[1].split(',').map((kv) => kv.split('=').map((x) => x.replace(/"/g, '')) as [string, string]));
    if (!Object.entries(labels).every(([k, v]) => ls[k] === v)) continue;
    b.push([ls.le === '+Inf' ? Infinity : Number(ls.le), Number(m[2])]);
  }
  b.sort((x, y) => x[0] - y[0]);
  const total = b.length ? b[b.length - 1][1] : 0;
  if (total === 0) return null;
  const hit = b.find(([, c]) => c >= q * total);
  return hit ? hit[0] : null;
}

const pct = (xs: number[], q: number) => {
  if (xs.length === 0) return null;
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.min(s.length - 1, Math.floor(q * s.length))];
};

function chClient(name: string, conns = 10) {
  return new Ch(loadChConfig({ ...env, CLICKHOUSE_MAX_CONNECTIONS: String(conns) }, name));
}

const SAMPLE_COLS = ['run', 't_s', 'active_parts', 'max_parts_partition', 'merges_running', 'table_rows', 'sink_rows', 'sink_batches', 'sink_lag', 'query_ms'];
type Sample = Record<string, number | null>;

async function tableState(ch: Ch, db: string, table: string) {
  const p = await ch.query<{ parts: string; maxp: string; rows: string }>(
    `SELECT count() AS parts, max(c) AS maxp, sum(r) AS rows FROM (SELECT partition_id, count() AS c, sum(rows) AS r FROM system.parts WHERE active AND database = {db:String} AND table = {t:String} GROUP BY partition_id)`,
    { db, t: table },
  );
  const m = await ch.query<{ n: string }>('SELECT count() AS n FROM system.merges WHERE database = {db:String} AND table = {t:String}', { db, t: table });
  return { active_parts: Number(p[0]?.parts ?? 0), max_parts_partition: Number(p[0]?.maxp ?? 0), table_rows: Number(p[0]?.rows ?? 0), merges_running: Number(m[0]?.n ?? 0) };
}

/** The dashboard's main query shape (count per minute of one tenant), timed from the client. */
async function probe(ch: Ch, table: string, tenant: string): Promise<number | null> {
  const t0 = performance.now();
  try {
    await ch.query(`SELECT toStartOfMinute(occurred_at) AS m, count() AS n FROM ${table} WHERE tenant_id = {t:String} GROUP BY m ORDER BY m SETTINGS use_query_cache = 0`, { t: tenant });
    return performance.now() - t0;
  } catch {
    return null;
  }
}

function sampler(ch: Ch, db: string, table: string, tenant: string, run: number, t0: number, sink: ChSinkProcess | undefined, out: Sample[], probes: number[]) {
  let stop = false;
  let lastProbe = 0;
  const loop = (async () => {
    while (!stop) {
      const s: Sample = { run, t_s: Math.round((Date.now() - t0) / 100) / 10 };
      try {
        Object.assign(s, await tableState(ch, db, table));
      } catch {
        /* skip */
      }
      if (sink) {
        try {
          const m = await sink.metrics();
          s.sink_rows = mv(m, 'ep_ch_sink_rows_inserted_total');
          s.sink_batches = mv(m, 'ep_ch_sink_batches_total');
          s.sink_lag = mv(m, 'ep_ch_sink_consumer_lag');
        } catch {
          /* skip */
        }
      }
      if (Date.now() - lastProbe >= PROBE_S * 1000) {
        lastProbe = Date.now();
        s.query_ms = await probe(ch, table, tenant);
        if (s.query_ms != null) probes.push(s.query_ms);
      }
      out.push(s);
      appendFileSync(join(OUT, 'samples.tsv'), `${SAMPLE_COLS.map((c) => (s[c] == null ? '' : String(s[c]))).join('\t')}\n`);
      await sleep(1000);
    }
  })();
  return async () => {
    stop = true;
    await loop;
  };
}

const maxOf = (xs: Sample[], k: string) => Math.max(0, ...xs.map((s) => s[k] ?? 0));

/** Paced producer into a 3-partition topic (events keyed per event, so they spread over the partitions). */
async function produce(topic: string, tenant: string, rand: () => number) {
  const producer = createKafka({ ...loadKafkaClientConfig(env, 'w6-producer'), logLevel: 'error' }).producer({ kafkaJS: { acks: -1, idempotent: true }, 'linger.ms': 5 } as any);
  await producer.connect();
  const t0 = Date.now();
  let done = 0;
  let sent = 0;
  let carry = 0;
  try {
    while (done < STREAM_S) {
      const now = Math.min(STREAM_S, (Date.now() - t0) / 1000);
      if (now > done) {
        carry += RATE * (now - done);
        const n = Math.floor(carry);
        carry -= n;
        const msgs = Array.from({ length: n }, () => {
          const at = new Date();
          const enc = encodeEvent({
            tenantId: tenant,
            event: { event_id: seededUuid(rand), type: `type_${Math.floor(rand() * TYPES_N)}`, occurred_at: at.toISOString(), schema_version: 1, payload: { value: Math.floor(rand() * 40) / 4 } },
            receivedAt: at,
            requestId: 'w6',
            keyMode: 'event',
          });
          return { key: enc.key, value: enc.value, headers: enc.headers };
        });
        if (msgs.length) await producer.send({ topic, messages: msgs as any });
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

/** One row of events_raw for the burst phase. */
function rawRow(tenant: string, i: number, rand: () => number) {
  const at = new Date().toISOString().replace('T', ' ').replace('Z', '');
  const value = Math.floor(rand() * 40) / 4;
  return { tenant_id: tenant, event_id: seededUuid(rand), type: `type_${i % TYPES_N}`, occurred_at: at, received_at: at, schema_version: 1, value, has_value: 1, source: null, payload: `{"value":${value}}`, kafka_partition: 0, kafka_offset: i };
}

const RUNS_COLS = ['run', 'rep', 'phase', 'cell', 'start_epoch', 'stream_epoch', 'stream_end_epoch', 'end_epoch', 'status'];
const SUMMARY_COLS = [
  'run', 'rep', 'phase', 'cell', 'rows', 'interval_ms', 'conc', 'async', 'status',
  // both
  'offered', 'stored_rows', 'stored_pct', 'inserts', 'inserts_per_s', 'rows_per_insert', 'insert_p50_ms', 'insert_p99_ms', 'errors', 'too_many_parts',
  'max_active_parts', 'max_parts_partition', 'end_active_parts', 'parts_created', 'merges', 'merge_s', 'max_merges_running', 'delayed_inserts', 'delayed_ms',
  'query_p50_ms', 'query_max_ms',
  // sink
  'sink_rows', 'max_lag', 'end_lag', 'fresh_p50_s', 'fresh_p99_s', 'flush_rows', 'flush_time', 'retries',
];
const fmt = (v: unknown) => (v === undefined || v === null ? '' : typeof v === 'number' ? (Number.isInteger(v) ? String(v) : v.toFixed(3)) : String(v));
const row = (cols: string[], o: Record<string, unknown>) => `${cols.map((c) => fmt(o[c])).join('\t')}\n`;

const cells = plan();
let DB = '';

beforeAll(async () => {
  if (!OUT) throw new Error('W6_OUT is not set (run loadtests/k6/stage-4/W6/run.sh)');
  mkdirSync(OUT, { recursive: true });
  if (!existsSync(join(OUT, 'runs.tsv'))) writeFileSync(join(OUT, 'runs.tsv'), `${RUNS_COLS.join('\t')}\n`);
  if (!existsSync(join(OUT, 'summary.tsv'))) writeFileSync(join(OUT, 'summary.tsv'), `${SUMMARY_COLS.join('\t')}\n`);
  if (!existsSync(join(OUT, 'samples.tsv'))) writeFileSync(join(OUT, 'samples.tsv'), `${SAMPLE_COLS.join('\t')}\n`);
  writeFileSync(join(OUT, 'plan.tsv'), `run\trep\tphase\tcell\n${cells.map((c) => `${c.run}\t${c.rep}\t${c.phase}\t${c.cell}`).join('\n')}\n`);
  // the thresholds this ClickHouse applies (they changed between versions), for the write-up
  const ch = chClient('w6-setup');
  DB = (await ch.query<{ db: string }>('SELECT currentDatabase() AS db'))[0].db;
  const s = await ch.query<{ name: string; value: string }>(
    "SELECT name, value FROM system.merge_tree_settings WHERE name IN ('parts_to_delay_insert', 'parts_to_throw_insert', 'max_delay_to_insert', 'max_parts_in_total', 'old_parts_lifetime') ORDER BY name",
  );
  const a = await ch.query<{ name: string; value: string }>(
    "SELECT name, value FROM system.settings WHERE name IN ('async_insert_busy_timeout_ms', 'async_insert_busy_timeout_max_ms', 'async_insert_max_data_size', 'async_insert_use_adaptive_busy_timeout', 'background_pool_size') ORDER BY name",
  );
  writeFileSync(join(OUT, 'ch_settings.tsv'), `name\tvalue\n${[...s, ...a].map((r) => `${r.name}\t${r.value}`).join('\n')}\n`);
  await ch.close();
});

describe('W6 tiny inserts and too many parts', () => {
  it.each(cells.map((c) => [`#${c.run} rep ${c.rep} ${c.phase} ${c.cell}`, c] as const))('%s', async (_name, c) => {
    const r: Record<string, unknown> = { run: c.run, rep: c.rep, phase: c.phase, cell: c.cell, rows: c.rows, interval_ms: c.interval_ms, conc: c.conc, async: c.async ? 1 : 0 };
    const epochs: Record<string, number> = { start_epoch: Math.floor(Date.now() / 1000) };
    const id = randomUUID().slice(0, 8);
    const table = `w6_${c.run}_${id}`;
    const tenant = `w6_${id}`;
    const rand = mulberry32(SEED * 1000 + c.run);
    const ch = chClient(`w6-${c.run}`, (c.conc ?? 1) + 4);
    const samples: Sample[] = [];
    const probes: number[] = [];
    const topics: string[] = [];
    let sink: ChSinkProcess | undefined;
    try {
      await ch.command(`CREATE TABLE ${table} AS events_raw`);
      const startTs = (await ch.query<{ ts: string }>('SELECT toString(now64(3)) AS ts'))[0].ts;

      if (c.phase === 'sink') {
        const src = await createTopic(PARTITIONS);
        const dlq = await createTopic(1);
        topics.push(src, dlq);
        sink = spawnChSink({
          SINK_ROLES: 'raw',
          CONSUMER_TOPIC: src,
          CONSUMER_GROUP_ID: `w6-raw-${id}`,
          DLQ_TOPIC: dlq,
          CH_TABLE: table,
          CH_BATCH_MAX_ROWS: String(c.rows),
          CH_FLUSH_INTERVAL_MS: String(c.interval_ms),
          CH_ASYNC_INSERT: c.async ? 'true' : 'false',
          METRICS_PORT: SINK_PORT,
        });
        await waitChSinkReady(sink);
        const tStream = Date.now();
        epochs.stream_epoch = Math.floor(tStream / 1000);
        const stopSampling = sampler(ch, DB, table, tenant, c.run, tStream, sink, samples, probes);
        const sent = await produce(src, tenant, rand);
        epochs.stream_end_epoch = Math.floor(Date.now() / 1000);
        await sleep(TAIL_S * 1000);
        await stopSampling();
        const m = await sink.metrics();
        r.offered = sent;
        r.inserts = mv(m, 'ep_ch_sink_batches_total');
        r.inserts_per_s = (r.inserts as number) / ((Date.now() - tStream) / 1000);
        r.rows_per_insert = mv(m, 'ep_ch_sink_batch_rows_sum') / Math.max(1, mv(m, 'ep_ch_sink_batch_rows_count'));
        const q50 = histQuantile(m, 'ep_ch_sink_insert_duration_seconds', 0.5, { role: 'raw' });
        const q99 = histQuantile(m, 'ep_ch_sink_insert_duration_seconds', 0.99, { role: 'raw' });
        r.insert_p50_ms = q50 == null ? null : q50 * 1000;
        r.insert_p99_ms = q99 == null ? null : q99 * 1000;
        r.fresh_p50_s = histQuantile(m, 'ep_ch_sink_ingest_to_stored_seconds', 0.5);
        r.fresh_p99_s = histQuantile(m, 'ep_ch_sink_ingest_to_stored_seconds', 0.99);
        r.flush_rows = mv(m, 'ep_ch_sink_flush_reason_total', { reason: 'rows' });
        r.flush_time = mv(m, 'ep_ch_sink_flush_reason_total', { reason: 'time' });
        r.retries = mv(m, 'ep_ch_sink_retries_total');
        r.sink_rows = mv(m, 'ep_ch_sink_rows_inserted_total');
        r.errors = r.retries;
        r.max_lag = maxOf(samples, 'sink_lag');
        r.end_lag = samples.length ? (samples[samples.length - 1].sink_lag ?? null) : null;
        await sink.stop();
      } else {
        const conc = c.conc ?? 1;
        const settings = c.async ? { async_insert: 1, wait_for_async_insert: 1 } : undefined;
        const lat: number[] = [];
        let ok = 0;
        let errors = 0;
        let tooMany = 0;
        let i = 0;
        const tStream = Date.now();
        epochs.stream_epoch = Math.floor(tStream / 1000);
        const stopSampling = sampler(ch, DB, table, tenant, c.run, tStream, undefined, samples, probes);
        const deadline = tStream + BURST_S * 1000;
        await Promise.all(
          Array.from({ length: conc }, async () => {
            while (Date.now() < deadline) {
              const t0 = performance.now();
              try {
                await ch.insertBatch(table, [rawRow(tenant, i++, rand)], { settings: settings as any });
                ok++;
                lat.push(performance.now() - t0);
              } catch (e) {
                errors++;
                if (/TOO_MANY_PARTS|252/.test(String((e as Error).message) + String((e as any).code ?? ''))) tooMany++;
                await sleep(100); // do not spin on a refusing server
              }
            }
          }),
        );
        epochs.stream_end_epoch = Math.floor(Date.now() / 1000);
        await sleep(10_000); // merges and the probe after the burst
        await stopSampling();
        r.offered = ok + errors;
        r.inserts = ok;
        r.inserts_per_s = ok / BURST_S;
        r.rows_per_insert = 1;
        r.insert_p50_ms = pct(lat, 0.5);
        r.insert_p99_ms = pct(lat, 0.99);
        r.errors = errors;
        r.too_many_parts = tooMany;
      }

      // what ClickHouse itself recorded for this table
      await ch.command('SYSTEM FLUSH LOGS');
      const st = await tableState(ch, DB, table);
      r.stored_rows = st.table_rows;
      r.stored_pct = (r.offered as number) > 0 ? (st.table_rows / (r.offered as number)) * 100 : null;
      r.end_active_parts = st.active_parts;
      r.max_active_parts = Math.max(maxOf(samples, 'active_parts'), st.active_parts);
      r.max_parts_partition = maxOf(samples, 'max_parts_partition');
      r.max_merges_running = maxOf(samples, 'merges_running');
      const pl = await ch.query<{ newp: string; merges: string; merge_ms: string }>(
        `SELECT countIf(event_type = 'NewPart') AS newp, countIf(event_type = 'MergeParts') AS merges, sumIf(duration_ms, event_type = 'MergeParts') AS merge_ms
         FROM system.part_log WHERE database = {db:String} AND table = {t:String} AND event_time_microseconds >= toDateTime64({ts:String}, 3)`,
        { db: DB, t: table, ts: startTs },
      );
      r.parts_created = Number(pl[0]?.newp ?? 0);
      r.merges = Number(pl[0]?.merges ?? 0);
      r.merge_s = Number(pl[0]?.merge_ms ?? 0) / 1000;
      const ql = await ch.query<{ d: string; ms: string }>(
        `SELECT sum(ProfileEvents['DelayedInserts']) AS d, sum(ProfileEvents['DelayedInsertsMilliseconds']) AS ms
         FROM system.query_log WHERE event_date >= yesterday() AND type = 'QueryFinish' AND query_kind = 'Insert' AND has(tables, {full:String}) AND event_time_microseconds >= toDateTime64({ts:String}, 3)`,
        { full: `${DB}.${table}`, ts: startTs },
      );
      r.delayed_inserts = Number(ql[0]?.d ?? 0);
      r.delayed_ms = Number(ql[0]?.ms ?? 0);
      if (c.phase === 'sink' && r.too_many_parts === undefined) {
        const e = await ch.query<{ n: string }>(
          `SELECT count() AS n FROM system.query_log WHERE event_date >= yesterday() AND type IN ('ExceptionBeforeStart', 'ExceptionWhileProcessing') AND exception_code = 252 AND has(tables, {full:String}) AND event_time_microseconds >= toDateTime64({ts:String}, 3)`,
          { full: `${DB}.${table}`, ts: startTs },
        );
        r.too_many_parts = Number(e[0]?.n ?? 0);
      }
      r.query_p50_ms = pct(probes, 0.5);
      r.query_max_ms = probes.length ? Math.max(...probes) : null;
      r.status = 'OK';
    } catch (e) {
      r.status = 'ERROR';
      r.error = (e as Error).message.slice(0, 2000);
      r.log = sink?.log.join('').slice(-4000);
    } finally {
      if (sink && sink.proc.exitCode === null && sink.proc.signalCode === null) {
        sink.proc.kill('SIGKILL');
        await sink.exited;
      }
      for (const t of topics) await deleteTopic(t).catch(() => undefined);
      await ch.command(`DROP TABLE IF EXISTS ${table}`).catch(() => undefined);
      await ch.close().catch(() => undefined);
    }
    epochs.end_epoch = Math.floor(Date.now() / 1000);
    appendFileSync(join(OUT, 'runs.tsv'), row(RUNS_COLS, { ...r, ...epochs }));
    appendFileSync(join(OUT, 'summary.tsv'), row(SUMMARY_COLS, r));
    appendFileSync(join(OUT, 'runs.jsonl'), `${JSON.stringify({ ...r, ...epochs })}\n`);
    console.log(`[w6] #${c.run} ${c.phase} ${c.cell}: ${r.status} stored=${fmt(r.stored_pct)}% inserts/s=${fmt(r.inserts_per_s)} parts max=${fmt(r.max_active_parts)} created=${fmt(r.parts_created)} delayed=${fmt(r.delayed_inserts)} 252=${fmt(r.too_many_parts)} q50=${fmt(r.query_p50_ms)}ms`);
    await sleep(num('GAP_S', 5) * 1000);
  });
});
