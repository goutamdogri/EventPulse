// ch-bench (S4-F8, 8.3). Verifies the dashboard target (p95 < 200 ms at 100M+ rows); not the W1 experiment.
//
//   ch-bench generate --n 100000000     migrate eventpulse_bench, insert N events (Path A views fill themselves), then
//                                       load Path B day by day (clickhouse/generator/*.sql). As the WRITER.
//   ch-bench run [--iterations 50]      the query API's own SQL files (clickhouse/queries/...) with fixed parameters,
//                                       as query_api with SQL_tenant_id (the row policy applies, like in production),
//                                       for the heaviest tenant; p50 / p95 / p99 of client and server time and the rows
//                                       read -> docs/generated/query-bench.json
//   ch-bench drop                       DROP DATABASE eventpulse_bench (frees the disk)
//
// Env (infra/compose/.env): CLICKHOUSE_URL, CLICKHOUSE_USER / CLICKHOUSE_PASSWORD (writer),
// CLICKHOUSE_QUERY_API_PASSWORD (query_api). Exit: 0 done, 1 failed, 64 usage.

import { execFileSync } from 'node:child_process';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { loadSql } from '@eventpulse/agg-queries';
import { Ch, chDateTime64, loadChConfig } from '@eventpulse/clickhouse';

const REPO = resolve(import.meta.dirname, '../../..');
const DB = 'eventpulse_bench';
const DAY0 = Date.UTC(2026, 9, 29); // generator range [2026-10-29, 2026-11-28)
const DAYS = 30;
const TENANT = 'bench_0';
/** Long writes: no time limit, and progress headers so an idle-looking HTTP connection is not dropped. */
const LONG = { max_execution_time: 0, send_progress_in_http_headers: 1, http_headers_progress_interval_ms: '10000' } as any;

const writer = (database = DB) => new Ch({ ...loadChConfig(process.env, 'ch-bench'), database, requestTimeoutMs: 3_600_000 });
const reader = () => new Ch({ ...loadChConfig({ ...process.env, CLICKHOUSE_USER: 'query_api', CLICKHOUSE_PASSWORD: process.env.CLICKHOUSE_QUERY_API_PASSWORD }, 'ch-bench-reader'), database: DB });

function arg(name: string, def?: string) {
  const i = process.argv.indexOf(`--${name}`);
  return i > 0 ? process.argv[i + 1] : def;
}

async function generate(n: number) {
  const admin = writer('default');
  await admin.command(`CREATE DATABASE IF NOT EXISTS ${DB}`);
  await admin.close();
  execFileSync(process.execPath, ['tools/ch-migrate/src/cli.ts', 'up'], { cwd: REPO, env: { ...process.env, CLICKHOUSE_DB: DB }, stdio: 'inherit' });
  const ch = writer();
  try {
    const before = Number((await ch.query<{ n: string }>('SELECT count() AS n FROM events_raw'))[0].n);
    if (before > 0) console.log(`[generate] ${DB}.events_raw already has ${before} rows: adding ${n} more`);
    let t0 = Date.now();
    await ch.command(readFileSync(resolve(REPO, 'clickhouse/generator/generate.sql'), 'utf8').replace(/^--.*$/gm, ''), { n }, LONG);
    console.log(`[generate] events_raw: +${n} rows in ${Math.round((Date.now() - t0) / 1000)} s (Path A views filled on insert)`);
    const pathB = readFileSync(resolve(REPO, 'clickhouse/generator/path_b_day.sql'), 'utf8').replace(/^--.*$/gm, '');
    for (const [table, size, slide] of [['agg_1m', 60, 60], ['agg_1h', 3600, 3600], ['agg_5m_s1m', 300, 60]] as const) {
      t0 = Date.now();
      for (let d = 0; d < DAYS; d++) {
        const day = new Date(DAY0 + d * 86_400_000).toISOString().slice(0, 10);
        await ch.command(pathB, { table, size_s: size, slide_s: slide, day }, LONG);
      }
      console.log(`[generate] ${table}: loaded in ${Math.round((Date.now() - t0) / 1000)} s`);
    }
    for (const t of ['events_raw', 'agg_1m_mv_target', 'agg_1h_mv_target', 'agg_1m', 'agg_1h', 'agg_5m_s1m']) {
      const r = (await ch.query<{ rows: string; size: string }>(`SELECT sum(rows) AS rows, formatReadableSize(sum(bytes_on_disk)) AS size FROM system.parts WHERE active AND database = {db:String} AND table = {t:String}`, { db: DB, t }))[0];
      console.log(`[generate]   ${t.padEnd(18)} ${String(r.rows).padStart(12)} rows  ${r.size}`);
    }
  } finally {
    await ch.close();
  }
}

interface Scenario {
  name: string;
  file: string;
  params: Record<string, unknown>;
}

const day = (ms: number) => chDateTime64(ms);
const LAST = DAY0 + (DAYS - 1) * 86_400_000; // the last generated day

async function scenarios(): Promise<Scenario[]> {
  const ch = writer();
  try {
    const id = (await ch.query<{ id: string }>("SELECT toString(event_id) AS id FROM events_raw WHERE tenant_id = {t:String} AND toDate(occurred_at) = {d:Date} LIMIT 1", { t: TENANT, d: new Date(LAST).toISOString().slice(0, 10) }))[0]?.id;
    if (!id) throw new Error(`no data for ${TENANT} in ${DB}: run make ch-generate first`);
    const d1 = { from: day(LAST), to: day(LAST + 86_400_000) };
    const d30 = { from: day(DAY0), to: day(DAY0 + DAYS * 86_400_000) };
    const all = { types: [] as string[] };
    return [
      { name: 'aggregates 1m, 24 h, processor (Path B FINAL)', file: 'path_b/windows.sql', params: { ...d1, ...all, table: 'agg_1m', final_only: false } },
      { name: 'aggregates 1m, 24 h, mv (Path A)', file: 'path_a/tumbling.sql', params: { ...d1, ...all, table: 'agg_1m_mv_target' } },
      { name: 'aggregates 1h, 30 d, processor', file: 'path_b/windows.sql', params: { ...d30, ...all, table: 'agg_1h', final_only: false } },
      { name: 'aggregates 1h, 30 d, mv', file: 'path_a/tumbling.sql', params: { ...d30, ...all, table: 'agg_1h_mv_target' } },
      { name: 'aggregates 5m sliding, 24 h, processor', file: 'path_b/windows.sql', params: { ...d1, ...all, table: 'agg_5m_s1m', final_only: false } },
      { name: 'aggregates 5m sliding, 24 h, mv (merged at query time)', file: 'path_a/sliding.sql', params: { ...d1, ...all, size_s: 300 } },
      { name: 'aggregates 1m, 24 h, one type, processor', file: 'path_b/windows.sql', params: { ...d1, types: ['type_0'], table: 'agg_1m', final_only: false } },
      { name: 'top types, 24 h, processor', file: 'path_b/top_types.sql', params: { ...d1, limit: 10 } },
      { name: 'watermark (meta of /v1/aggregates)', file: 'path_b/watermark.sql', params: { table: 'agg_1m' } },
      { name: 'raw events page, 1 h, 100 rows', file: 'raw/events_page.sql', params: { from: day(LAST + 12 * 3_600_000), to: day(LAST + 13 * 3_600_000), types: [], after_ts: day(LAST + 12 * 3_600_000), after_id: '00000000-0000-0000-0000-000000000000', limit: 101 } },
      { name: 'raw event by id', file: 'raw/event_by_id.sql', params: { event_id: id } },
    ];
  } finally {
    await ch.close();
  }
}

const q = (sorted: number[], p: number) => sorted[Math.min(sorted.length - 1, Math.max(0, Math.ceil(p * sorted.length) - 1))];
const round = (x: number) => Math.round(x * 10) / 10;

async function run(iterations: number) {
  const list = await scenarios();
  const ch = reader();
  const w = writer();
  const results = [];
  try {
    const total = Number((await w.query<{ n: string }>('SELECT count() AS n FROM events_raw'))[0].n);
    const tenantRows = Number((await w.query<{ n: string }>('SELECT count() AS n FROM events_raw WHERE tenant_id = {t:String}', { t: TENANT }))[0].n);
    for (const s of list) {
      const sql = loadSql(s.file);
      const params = { ...s.params, tenant: TENANT };
      const settings = { SQL_tenant_id: TENANT, max_execution_time: 30, use_query_cache: 0 } as any;
      for (let i = 0; i < 3; i++) await ch.queryWithStats(sql, params, settings); // warm-up (marks, caches)
      const client: number[] = [];
      const server: number[] = [];
      let readRows = 0;
      let rows = 0;
      for (let i = 0; i < iterations; i++) {
        const t0 = performance.now();
        const r = await ch.queryWithStats(sql, params, settings);
        client.push(performance.now() - t0);
        if (r.stats.elapsedMs !== null) server.push(r.stats.elapsedMs);
        readRows = r.stats.readRows;
        rows = r.rows.length;
      }
      client.sort((a, b) => a - b);
      server.sort((a, b) => a - b);
      const res = {
        scenario: s.name,
        sql: `clickhouse/queries/${s.file}`,
        iterations,
        result_rows: rows,
        read_rows: readRows,
        client_ms: { p50: round(q(client, 0.5)), p95: round(q(client, 0.95)), p99: round(q(client, 0.99)) },
        server_ms: server.length ? { p50: round(q(server, 0.5)), p95: round(q(server, 0.95)), p99: round(q(server, 0.99)) } : null,
        meets_200ms_p95: q(client, 0.95) < 200,
      };
      results.push(res);
      console.log(`[bench] ${s.name.padEnd(56)} p50 ${String(res.client_ms.p50).padStart(7)} ms  p95 ${String(res.client_ms.p95).padStart(7)} ms  p99 ${String(res.client_ms.p99).padStart(7)} ms  read ${readRows} rows${res.meets_200ms_p95 ? '' : '  (over 200 ms)'}`);
    }
    const out = {
      generatedAt: new Date().toISOString(),
      note: 'tools/ch-bench run: the query API SQL files as query_api (row policy on), sequential, after 3 warm-ups, query cache off. One machine (docker compose, CH_CPUS / CH_MEM of infra/compose/.env). Client time = HTTP round trip from Node.',
      database: DB,
      events_raw_rows: total,
      tenant: TENANT,
      tenant_rows: tenantRows,
      target: 'p95 < 200 ms',
      scenarios: results,
    };
    mkdirSync(resolve(REPO, 'docs/generated'), { recursive: true });
    writeFileSync(resolve(REPO, 'docs/generated/query-bench.json'), `${JSON.stringify(out, null, 2)}\n`);
    console.log(`[bench] ${results.filter((r) => r.meets_200ms_p95).length}/${results.length} scenarios under 200 ms p95; written to docs/generated/query-bench.json`);
  } finally {
    await ch.close();
    await w.close();
  }
}

async function main(): Promise<number> {
  const cmd = process.argv[2];
  if (cmd === 'generate') {
    const n = Number(arg('n', '100000000'));
    if (!Number.isInteger(n) || n < 1) return usage();
    await generate(n);
    return 0;
  }
  if (cmd === 'run') {
    const it = Number(arg('iterations', '50'));
    if (!Number.isInteger(it) || it < 1) return usage();
    await run(it);
    return 0;
  }
  if (cmd === 'drop') {
    const admin = writer('default');
    await admin.command(`DROP DATABASE IF EXISTS ${DB}`);
    await admin.close();
    console.log(`[bench] dropped ${DB}`);
    return 0;
  }
  return usage();
}

function usage() {
  console.error('usage: ch-bench generate --n N | run [--iterations 50] | drop');
  return 64;
}

main().then(
  (c) => process.exit(c),
  (e) => {
    console.error(`[ch-bench] FAILED: ${(e as Error).stack}`);
    process.exit(1);
  },
);
