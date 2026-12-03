// w1-bench: the measuring half of experiment W1 (Postgres vs ClickHouse at scale). Loading the rows is done by
// loadtests/k6/stage-4/W1/run.sh (docker exec pipelines); this tool only reads.
//
//   w1-bench run   --size 10M --out DIR [--warmup 3] [--warm 20] [--cold 3] [--cold-cmd CMD] [--max-seconds 300]
//                  [--queries q1,q2,q3,q4] [--tenant bench_0]
//       For every query pair (SQL in --sql-dir, default loadtests/k6/stage-4/W1/sql):
//         1. warm-up runs (not recorded), alternating engines
//         2. --warm timed runs, alternating which engine goes first, so drift (heat, other processes) hits both
//         3. one EXPLAIN of each engine (Postgres: ANALYZE, BUFFERS; ClickHouse: indexes = 1) -> DIR/plans/
//         4. --cold timed runs per engine, each after `CMD <engine>` (run.sh's cold-cache hook: restart Postgres or
//            drop ClickHouse's caches, then drop the OS page cache), plus one cold EXPLAIN ANALYZE for Postgres
//       and checks that both engines returned the same answer (first warm run).
//       Appends one line per timed run to DIR/runs.jsonl and one row per (size, query, engine, mode) to
//       DIR/summary.tsv.
//   w1-bench sizes --size 10M --out DIR
//       Row counts and disk use of both tables (Postgres per relation; ClickHouse per table and per column)
//       -> DIR/sizes.tsv, DIR/columns.tsv.
//
// Env (infra/compose/.env, loaded by `node --env-file`): CLICKHOUSE_URL, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD (the
// writer: eventpulse_w1 has no row policy), POSTGRES_USER / POSTGRES_PASSWORD. W1_PG_URL overrides the Postgres
// connection (default: the pg-bench container, localhost:5435/w1). W1_CH_DB (default eventpulse_w1).
// Exit: 0 done, 1 failed (or the engines disagreed), 64 usage.

import { execSync } from 'node:child_process';
import { appendFileSync, existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import pg from 'pg';
import { Ch, loadChConfig } from '@eventpulse/clickhouse';

const REPO = resolve(import.meta.dirname, '../../..');
const CH_DB = process.env.W1_CH_DB ?? 'eventpulse_w1';
const PG_URL = process.env.W1_PG_URL ?? `postgres://${encodeURIComponent(process.env.POSTGRES_USER ?? '')}:${encodeURIComponent(process.env.POSTGRES_PASSWORD ?? '')}@localhost:5435/w1`;

// The generator's 30 days are [2026-10-29, 2026-11-28) UTC (clickhouse/generator/generate.sql).
const DAY0 = Date.UTC(2026, 9, 29);
const END = DAY0 + 30 * 86_400_000;
const iso = (ms: number) => new Date(ms).toISOString();
const chTs = (ms: number) => iso(ms).replace('T', ' ').replace('Z', '');

/** The time range of each query: the newest hour, the newest day, all 30 days. */
const RANGES: Record<string, { from: number; to: number } | null> = {
  q1: { from: END - 3_600_000, to: END },
  q2: { from: END - 86_400_000, to: END },
  q3: { from: DAY0, to: END },
  q4: null,
};
/** Columns compared between the engines (same aliases in both SQL files). */
const COMPARE: Record<string, string[]> = {
  q1: ['minute', 'n'],
  q2: ['type', 'n'],
  q3: ['day', 'n', 'avg_value'],
  q4: ['event_id', 'type', 'occurred_at'],
};

type Engine = 'pg' | 'ch';
interface Timed {
  ms: number;
  rows: Record<string, unknown>[];
  queryId?: string;
}

function arg(name: string, def?: string): string | undefined {
  const i = process.argv.indexOf(`--${name}`);
  return i > 0 ? process.argv[i + 1] : def;
}
const num = (name: string, def: number) => {
  const v = Number(arg(name, String(def)));
  if (!Number.isFinite(v) || v < 0) throw new Usage(`--${name} must be a number >= 0`);
  return v;
};
class Usage extends Error {}

/** SQL file without its comment lines (the comments explain the query; they are not sent). */
function sql(dir: string, engine: Engine, q: string) {
  return readFileSync(resolve(dir, engine, `${q}.sql`), 'utf8').replace(/^\s*--.*$/gm, '').trim();
}

// 60 s: ClickHouse's slowest W1 query is far below it (a larger value only makes the client warn about proxies)
const chClient = () => new Ch({ ...loadChConfig(process.env, 'w1-bench'), database: CH_DB, requestTimeoutMs: 60_000 });
async function pgClient() {
  // timezone UTC: date_trunc('day', timestamptz) cuts days in the session time zone; ClickHouse's columns are UTC.
  // jit off would change the plans: left at the server default (on), like a fresh install.
  const c = new pg.Client({ connectionString: PG_URL, options: '-c timezone=UTC -c statement_timeout=900000' });
  await c.connect();
  return c;
}

// ---- normalising answers so the two engines can be compared ---------------------------------------------------

const CH_TIME = /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d+)?$/;
function norm(v: unknown): string {
  if (v === null || v === undefined) return 'null';
  if (v instanceof Date) return v.toISOString();
  if (typeof v === 'string' && CH_TIME.test(v)) return new Date(`${v.replace(' ', 'T')}Z`).toISOString();
  const n = typeof v === 'number' ? v : typeof v === 'string' && v.trim() !== '' && !Number.isNaN(Number(v)) ? Number(v) : null;
  // averages are summed in a different order by each engine: compare to 6 significant digits
  if (n !== null) return Number.isInteger(n) ? String(n) : n.toPrecision(6);
  return String(v).toLowerCase();
}
function answer(q: string, rows: Record<string, unknown>[]) {
  return rows.map((r) => COMPARE[q].map((k) => norm(r[k])).join('|')).join('\n');
}

// ---- one timed execution per engine ----------------------------------------------------------------------------

async function runPg(c: pg.Client, text: string, params: unknown[]): Promise<Timed> {
  const t0 = performance.now();
  const r = await c.query(text, params);
  return { ms: performance.now() - t0, rows: r.rows };
}
async function runCh(ch: Ch, text: string, params: Record<string, unknown>, tag: string): Promise<Timed> {
  const queryId = `w1-${tag}-${crypto.randomUUID()}`;
  const t0 = performance.now();
  const r = await ch.queryWithStats<Record<string, unknown>>(text, params, { max_execution_time: 55 } as never, queryId);
  return { ms: performance.now() - t0, rows: r.rows, queryId };
}

/** What ClickHouse's query_log says each query cost (after SYSTEM FLUSH LOGS). */
interface ChCost {
  server_ms: number;
  read_rows: number;
  read_bytes: number;
  memory_bytes: number;
  os_read_bytes: number;
}
async function chCosts(ch: Ch, ids: string[]): Promise<Map<string, ChCost>> {
  const out = new Map<string, ChCost>();
  if (!ids.length) return out;
  await ch.command('SYSTEM FLUSH LOGS');
  const rows = await ch.query<Record<string, string>>(
    `SELECT query_id, query_duration_ms AS server_ms, read_rows, read_bytes, memory_usage AS memory_bytes,
            ProfileEvents['OSReadBytes'] AS os_read_bytes
     FROM system.query_log
     WHERE type = 'QueryFinish' AND event_date >= yesterday() AND has({ids:Array(String)}, query_id)`,
    { ids },
  );
  for (const r of rows) out.set(r.query_id, { server_ms: +r.server_ms, read_rows: +r.read_rows, read_bytes: +r.read_bytes, memory_bytes: +r.memory_bytes, os_read_bytes: +r.os_read_bytes });
  return out;
}

/** The numbers EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) gives: rows the scans looked at, blocks, memory. */
interface PgCost {
  server_ms: number;
  read_rows: number;
  read_bytes: number;
  memory_bytes: number;
  os_read_bytes: number;
  plan_nodes: string;
}
const SCANS = /Scan$/;
function pgCost(explain: unknown): PgCost {
  const top = (explain as { Plan: unknown; 'Execution Time': number }[])[0];
  let rowsSeen = 0;
  let memKb = 0;
  const nodes: string[] = [];
  // walk every plan node (and the per-worker entries): scans tell how many rows were looked at (kept + removed by
  // a filter or a recheck); hash / sort / aggregate nodes tell how much memory they used (kB)
  const walk = (n: Record<string, unknown>) => {
    const type = String(n['Node Type'] ?? '');
    if (type) nodes.push(type);
    if (SCANS.test(type) && !type.startsWith('Bitmap Index')) {
      const loops = Number(n['Actual Loops'] ?? 1);
      rowsSeen += (Number(n['Actual Rows'] ?? 0) + Number(n['Rows Removed by Filter'] ?? 0) + Number(n['Rows Removed by Index Recheck'] ?? 0)) * loops;
    }
    for (const [k, v] of Object.entries(n)) {
      if ((k === 'Peak Memory Usage' || k === 'Sort Space Used') && typeof v === 'number') memKb = Math.max(memKb, v);
      if (k === 'Plans' && Array.isArray(v)) v.forEach((c) => walk(c as Record<string, unknown>));
    }
  };
  const plan = top.Plan as Record<string, unknown>;
  walk(plan);
  // the top node's buffers include its children: blocks of 8 kB found in shared_buffers (hit) or asked from the OS
  // (read: the OS page cache, or the disk when the cache is cold)
  const hit = Number(plan['Shared Hit Blocks'] ?? 0);
  const read = Number(plan['Shared Read Blocks'] ?? 0);
  return {
    server_ms: top['Execution Time'],
    read_rows: Math.round(rowsSeen),
    read_bytes: (hit + read) * 8192,
    memory_bytes: memKb * 1024,
    os_read_bytes: read * 8192,
    plan_nodes: [...new Set(nodes)].join(','),
  };
}

// ---- statistics -----------------------------------------------------------------------------------------------

const pct = (sorted: number[], p: number) => (sorted.length ? sorted[Math.min(sorted.length - 1, Math.max(0, Math.ceil(p * sorted.length) - 1))] : NaN);
const med = (xs: number[]) => pct([...xs].sort((a, b) => a - b), 0.5);
const r1 = (x: number) => (Number.isFinite(x) ? Math.round(x * 100) / 100 : '');

const SUMMARY_HEAD = ['size', 'query', 'engine', 'mode', 'n', 'p50_ms', 'p95_ms', 'min_ms', 'max_ms', 'server_ms', 'read_rows', 'read_bytes', 'os_read_bytes', 'memory_bytes', 'result_rows', 'same_answer', 'plan'];

async function run() {
  const size = arg('size');
  const outArg = arg('out');
  if (!size || !outArg) throw new Usage('--size and --out are required');
  const out = resolve(outArg);
  const sqlDir = resolve(arg('sql-dir', resolve(REPO, 'loadtests/k6/stage-4/W1/sql'))!);
  const tenant = arg('tenant', 'bench_0')!;
  const warmup = num('warmup', 3);
  const warm = num('warm', 20);
  const cold = num('cold', 3);
  const coldCmd = arg('cold-cmd');
  const maxSeconds = num('max-seconds', 300);
  const queries = (arg('queries', 'q1,q2,q3,q4') ?? '').split(',').filter(Boolean);
  for (const q of queries) if (!(q in RANGES)) throw new Usage(`unknown query ${q}`);
  if (cold > 0 && !coldCmd) throw new Usage('--cold needs --cold-cmd (or pass --cold 0)');
  mkdirSync(resolve(out, 'plans'), { recursive: true });
  const summary = resolve(out, 'summary.tsv');
  if (!existsSync(summary)) writeFileSync(summary, `${SUMMARY_HEAD.join('\t')}\n`);
  const runsFile = resolve(out, 'runs.jsonl');

  let ch = chClient();
  let pgc = await pgClient();
  let failed = false;
  try {
    // Q4 needs real ids of the tenant: a fixed, spread-out sample (ordered by a hash, not by time), one id per run so
    // a warm run never just repeats the previous lookup's exact page
    const need = warmup * 2 + warm * 2 + cold * 2 + 4;
    const ids = (await ch.query<{ id: string }>(`SELECT toString(event_id) AS id FROM events_raw WHERE tenant_id = {t:String} ORDER BY cityHash64(event_id) LIMIT {n:UInt32}`, { t: tenant, n: need })).map((r) => r.id);
    if (ids.length < need) throw new Error(`only ${ids.length} events of ${tenant} in ${CH_DB}.events_raw: load data first`);
    let idx = 0;
    const params = (q: string) => {
      const r = RANGES[q];
      if (r) return { pg: [tenant, iso(r.from), iso(r.to)], ch: { tenant, from: chTs(r.from), to: chTs(r.to) } };
      const id = ids[idx++ % ids.length];
      return { pg: [tenant, id], ch: { tenant, event_id: id } };
    };

    for (const q of queries) {
      const text = { pg: sql(sqlDir, 'pg', q), ch: sql(sqlDir, 'ch', q) };
      // The EXPLAIN forms of the same statements, built here from the query files (repo SQL, not values: the values
      // stay query parameters). Kept out of the .query() call so packages/clickhouse's no-sql-interpolation guard,
      // which looks for interpolated values, has nothing to flag.
      const explain = { pg: 'EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' + text.pg, ch: 'EXPLAIN indexes = 1 ' + text.ch };
      console.log(`[w1] ${size} ${q}: ${warmup} warm-up, ${warm} warm, ${cold} cold per engine`);
      const exec = async (e: Engine, p: ReturnType<typeof params>, tag: string) => (e === 'pg' ? runPg(pgc, text.pg, p.pg) : runCh(ch, text.ch, p.ch, tag));

      // 1. warm-up: fills shared_buffers / the mark cache / the OS page cache with what this query touches
      for (let i = 0; i < warmup; i++) for (const e of ['pg', 'ch'] as Engine[]) await exec(e, params(q), `${size}-${q}-warmup`);

      // 2. warm timed runs, alternating the order; an engine stops early once it used --max-seconds (min 5 runs)
      const timed: Record<Engine, Timed[]> = { pg: [], ch: [] };
      const spent: Record<Engine, number> = { pg: 0, ch: 0 };
      let first: Record<Engine, Timed | undefined> = { pg: undefined, ch: undefined };
      for (let i = 0; i < warm; i++) {
        const p = params(q); // the same parameters for both engines in this run (the same id for Q4)
        for (const e of (i % 2 ? ['ch', 'pg'] : ['pg', 'ch']) as Engine[]) {
          if (timed[e].length >= 5 && spent[e] > maxSeconds * 1000) continue;
          const t = await exec(e, p, `${size}-${q}-warm`);
          timed[e].push(t);
          spent[e] += t.ms;
          first[e] ??= t;
        }
      }
      // same answer? For Q4 the first warm run of both engines used the same id.
      const same = answer(q, first.pg!.rows) === answer(q, first.ch!.rows);
      if (!same) {
        failed = true;
        writeFileSync(resolve(out, `answer-mismatch-${size}-${q}.txt`), `pg:\n${answer(q, first.pg!.rows)}\n\nch:\n${answer(q, first.ch!.rows)}\n`);
        console.error(`[w1] ${size} ${q}: the engines DISAGREE (answer-mismatch-${size}-${q}.txt)`);
      }

      // 3. plans (warm)
      const pw = params(q);
      const explainPg = async () => (await pgc.query(explain.pg, pw.pg)).rows[0]['QUERY PLAN'];
      const pgWarmPlan = await explainPg();
      const chPlan = (await ch.query<{ explain: string }>(explain.ch, pw.ch)).map((r) => r.explain).join('\n');
      writeFileSync(resolve(out, 'plans', `${size}-${q}-pg-warm.json`), JSON.stringify(pgWarmPlan, null, 2));
      writeFileSync(resolve(out, 'plans', `${size}-${q}-ch.txt`), `${chPlan}\n`);
      const pgWarm = pgCost(pgWarmPlan);

      // 4. cold runs: the hook empties every cache that could hold this table (see run.sh cold_hook)
      const coldRuns: Record<Engine, Timed[]> = { pg: [], ch: [] };
      const coldChCosts = new Map<string, ChCost>();
      let pgColdCost: PgCost | undefined;
      for (const e of ['pg', 'ch'] as Engine[]) {
        // --cold 0: no cold runs at all (and no cold plan either)
        for (let i = 0; i < (cold > 0 ? cold + (e === 'pg' ? 1 : 0) : 0); i++) {
          // the hook restarts the engine: both clients are reopened afterwards (an HTTP keep-alive socket to a
          // restarted ClickHouse would fail once), and connected before the clock starts
          await pgc.end().catch(() => {});
          await ch.close().catch(() => {});
          execSync(`${coldCmd} ${e}`, { stdio: 'inherit' });
          pgc = await pgClient();
          ch = chClient();
          if (e === 'ch') {
            const t = await exec(e, params(q), `${size}-${q}-cold`);
            coldRuns.ch.push(t);
            // read its cost now: the next cold run restarts ClickHouse again
            for (const [k, v] of await chCosts(ch, [t.queryId!])) coldChCosts.set(k, v);
            continue;
          }
          if (i === cold) {
            // the extra cold run is an EXPLAIN ANALYZE: how many blocks came from disk (not timed, plan only)
            const plan = (await pgc.query(explain.pg, params(q).pg)).rows[0]['QUERY PLAN'];
            writeFileSync(resolve(out, 'plans', `${size}-${q}-pg-cold.json`), JSON.stringify(plan, null, 2));
            pgColdCost = pgCost(plan);
          } else {
            coldRuns[e].push(await exec(e, params(q), `${size}-${q}-cold`));
          }
        }
      }

      // 5. record
      const costs = await chCosts(ch, timed.ch.map((t) => t.queryId!));
      for (const [k, v] of coldChCosts) costs.set(k, v);
      for (const [mode, set] of [['warm', timed], ['cold', coldRuns]] as const) {
        for (const e of ['pg', 'ch'] as Engine[]) {
          const list = set[e];
          if (!list.length) continue;
          for (const [i, t] of list.entries()) appendFileSync(runsFile, `${JSON.stringify({ size, query: q, engine: e, mode, run: i, client_ms: t.ms, result_rows: t.rows.length, ...(e === 'ch' ? costs.get(t.queryId!) : {}), at: new Date().toISOString() })}\n`);
          const ms = list.map((t) => t.ms).sort((a, b) => a - b);
          let c: Omit<PgCost, 'plan_nodes'> & { plan_nodes?: string };
          if (e === 'ch') {
            const cs = list.map((t) => costs.get(t.queryId!)).filter((x): x is ChCost => !!x);
            c = { server_ms: med(cs.map((x) => x.server_ms)), read_rows: med(cs.map((x) => x.read_rows)), read_bytes: med(cs.map((x) => x.read_bytes)), memory_bytes: med(cs.map((x) => x.memory_bytes)), os_read_bytes: med(cs.map((x) => x.os_read_bytes)) };
          } else {
            c = mode === 'warm' ? pgWarm : (pgColdCost ?? pgWarm);
          }
          const row = [size, q, e, mode, list.length, r1(pct(ms, 0.5)), r1(pct(ms, 0.95)), r1(ms[0]), r1(ms[ms.length - 1]), r1(c.server_ms), c.read_rows, c.read_bytes, c.os_read_bytes, c.memory_bytes, list[0].rows.length, same ? 'yes' : 'NO', e === 'pg' ? (c.plan_nodes ?? '') : ''];
          appendFileSync(summary, `${row.join('\t')}\n`);
          console.log(`[w1]   ${size} ${q} ${e} ${mode.padEnd(4)} n=${String(list.length).padStart(2)} p50 ${String(r1(pct(ms, 0.5))).padStart(9)} ms  p95 ${String(r1(pct(ms, 0.95))).padStart(9)} ms  read ${c.read_rows} rows`);
        }
      }
      first = { pg: undefined, ch: undefined };
    }
  } finally {
    await pgc.end().catch(() => {});
    await ch.close();
  }
  return failed ? 1 : 0;
}

async function sizes() {
  const size = arg('size');
  const outArg = arg('out');
  if (!size || !outArg) throw new Usage('--size and --out are required');
  const out = resolve(outArg);
  mkdirSync(out, { recursive: true });
  const sizesFile = resolve(out, 'sizes.tsv');
  const colsFile = resolve(out, 'columns.tsv');
  if (!existsSync(sizesFile)) writeFileSync(sizesFile, 'size\tengine\tobject\trows\tbytes_on_disk\tuncompressed_bytes\tparts\n');
  if (!existsSync(colsFile)) writeFileSync(colsFile, 'size\tcolumn\ttype\tcompressed_bytes\tuncompressed_bytes\n');
  const ch = chClient();
  const pgc = await pgClient();
  try {
    const pgRows = Number((await pgc.query('SELECT count(*) AS n FROM events')).rows[0].n);
    // main = the heap (row data); toast = values too big for a row, stored apart; then every index
    const rels = (
      await pgc.query(`SELECT 'heap' AS object, pg_relation_size('events') AS bytes
         UNION ALL SELECT 'toast', coalesce(pg_total_relation_size(reltoastrelid), 0) FROM pg_class WHERE oid = 'events'::regclass
         UNION ALL SELECT 'index ' || indexrelid::regclass::text, pg_relation_size(indexrelid) FROM pg_index WHERE indrelid = 'events'::regclass
         UNION ALL SELECT 'total', pg_total_relation_size('events')`)
    ).rows;
    for (const r of rels) appendFileSync(sizesFile, `${size}\tpg\t${r.object}\t${pgRows}\t${r.bytes}\t\t\n`);
    const t = (await ch.query<Record<string, string>>(`SELECT sum(rows) AS rows, sum(bytes_on_disk) AS disk, sum(data_uncompressed_bytes) AS raw, sum(data_compressed_bytes) AS comp, sum(primary_key_bytes_in_memory) AS pk, count() AS parts FROM system.parts WHERE active AND database = {db:String} AND table = 'events_raw'`, { db: CH_DB }))[0];
    appendFileSync(sizesFile, `${size}\tch\ttotal\t${t.rows}\t${t.disk}\t${t.raw}\t${t.parts}\n${size}\tch\tcolumns (compressed)\t${t.rows}\t${t.comp}\t${t.raw}\t${t.parts}\n${size}\tch\tprimary index (memory)\t${t.rows}\t${t.pk}\t\t\n`);
    const cols = await ch.query<Record<string, string>>(`SELECT name, type, data_compressed_bytes AS c, data_uncompressed_bytes AS u FROM system.columns WHERE database = {db:String} AND table = 'events_raw' ORDER BY data_compressed_bytes DESC`, { db: CH_DB });
    // parts below ~10 MB are "compact" (all columns in one file) and have no per-column sizes: then nothing is written
    if (cols.some((c) => +c.c > 0)) for (const c of cols) appendFileSync(colsFile, `${size}\t${c.name}\t${c.type}\t${c.c}\t${c.u}\n`);
    else console.log(`[w1] ${size}: ClickHouse parts are compact, no per-column sizes`);
    const pgTotal = Number(rels.find((r) => r.object === 'total')!.bytes);
    console.log(`[w1] ${size}: pg ${pgRows} rows ${(pgTotal / 2 ** 30).toFixed(2)} GiB (${Math.round(pgTotal / Math.max(pgRows, 1))} B/row) | ch ${t.rows} rows ${(+t.disk / 2 ** 30).toFixed(2)} GiB (${Math.round(+t.disk / Math.max(+t.rows, 1))} B/row, compression ${(+t.raw / Math.max(+t.comp, 1)).toFixed(1)}x)`);
    if (pgRows !== Number(t.rows)) {
      console.error(`[w1] ${size}: row counts differ (pg ${pgRows}, ch ${t.rows})`);
      return 1;
    }
    return 0;
  } finally {
    await pgc.end();
    await ch.close();
  }
}

async function main(): Promise<number> {
  const cmd = process.argv[2];
  if (cmd === 'run') return run();
  if (cmd === 'sizes') return sizes();
  throw new Usage(`unknown command ${cmd ?? ''}`);
}

main().then(
  (c) => process.exit(c),
  (e) => {
    if (e instanceof Usage) {
      console.error(`usage: w1-bench run --size L --out DIR [--warmup 3 --warm 20 --cold 3 --cold-cmd CMD --max-seconds 300 --queries q1,q2,q3,q4 --tenant bench_0 --sql-dir DIR]\n       w1-bench sizes --size L --out DIR\n${e.message}`);
      process.exit(64);
    }
    console.error(`[w1-bench] FAILED: ${(e as Error).stack}`);
    process.exit(1);
  },
);
