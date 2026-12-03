// e2e helpers for query-api: run the built service as a child process, seed ClickHouse as the WRITER (raw rows; Path A
// fills itself through its views; Path B rows are written the way the agg sink writes them).
import { spawn } from 'node:child_process';
import type { ChildProcess } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { resolve } from 'node:path';
import { fetchAggregates } from '@eventpulse/agg-queries';
import { Ch, chDateTime64, loadChConfig } from '@eventpulse/clickhouse';
import { windowSpec } from '@eventpulse/windowing';

let nextPort = 19700 + Math.floor(Math.random() * 200);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export interface QueryApiProcess {
  proc: ChildProcess;
  port: number;
  log: string[];
  exited: Promise<unknown>;
  get(path: string, key?: string): Promise<{ status: number; body: any }>;
  stop(): Promise<unknown>;
}

export function spawnQueryApi(env: Record<string, string>): QueryApiProcess {
  const port = nextPort++;
  const log: string[] = [];
  const proc = spawn(process.execPath, ['dist/main.js'], {
    cwd: resolve(import.meta.dirname, '..'),
    env: { ...process.env, PORT: String(port), LOG_ENABLED: 'false', FRESHNESS_PROBE: 'false', ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  proc.stdout!.on('data', (d) => log.push(String(d)));
  proc.stderr!.on('data', (d) => log.push(String(d)));
  const exited = new Promise((r) => proc.once('exit', r));
  return {
    proc,
    port,
    log,
    exited,
    async get(path, key) {
      const r = await fetch(`http://localhost:${port}${path}`, { headers: key ? { authorization: `Bearer ${key}` } : {} });
      return { status: r.status, body: await r.json().catch(() => null) };
    },
    async stop() {
      if (proc.exitCode === null && proc.signalCode === null) proc.kill('SIGTERM');
      return exited;
    },
  };
}

export async function waitReady(p: QueryApiProcess, timeoutMs = 30_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (p.proc.exitCode !== null) throw new Error(`query-api exited\n${p.log.join('')}`);
    try {
      if ((await fetch(`http://localhost:${p.port}/readyz`)).ok) return;
    } catch {
      /* starting */
    }
    await sleep(200);
  }
  throw new Error(`query-api not ready\n${p.log.join('')}`);
}

/** The writer (seeding) and the query_api reader (row policy tests), both on the test database. */
export const writer = () => new Ch(loadChConfig({ ...process.env, CLICKHOUSE_USER: process.env.WRITER_CLICKHOUSE_USER, CLICKHOUSE_PASSWORD: process.env.WRITER_CLICKHOUSE_PASSWORD }, 'query-api-e2e'));
export const reader = () => new Ch(loadChConfig({ ...process.env, CLICKHOUSE_USER: 'query_api', CLICKHOUSE_PASSWORD: process.env.CLICKHOUSE_QUERY_PASSWORD }, 'query-api-e2e-reader'));

export interface Ev {
  tenant: string;
  id: string;
  type: string;
  at: number;
  value: number | null;
}

export async function insertRaw(ch: Ch, events: Ev[]) {
  const rows = events.map((e, i) => ({
    tenant_id: e.tenant,
    event_id: e.id,
    type: e.type,
    occurred_at: chDateTime64(e.at),
    received_at: chDateTime64(e.at + 500),
    schema_version: 1,
    value: e.value ?? 0,
    has_value: e.value === null ? 0 : 1,
    source: null,
    payload: JSON.stringify(e.value === null ? { note: 'x' } : { value: e.value }),
    kafka_partition: 0,
    kafka_offset: String(i),
  }));
  for (let i = 0; i < rows.length; i += 5000) await ch.insertBatch('events_raw', rows.slice(i, i + 5000), { dedupToken: `qapi-${randomUUID()}` });
}

/**
 * Path B rows of a tenant as the agg sink writes them (one source partition, final, version 2n+1), computed with the
 * SQL reference over what is in events_raw. notFinal: windows (type@iso) written as still open instead.
 */
export async function writePathB(ch: Ch, tenant: string, range: { from: string; to: string }, notFinal: string[] = []) {
  const tables: Record<string, string> = { '1m': 'agg_1m', '1h': 'agg_1h', '5m_s1m': 'agg_5m_s1m' };
  for (const [w, table] of Object.entries(tables)) {
    const rows = await fetchAggregates(ch, 'reference', { tenant, window: windowSpec(w), ...range });
    const out = rows.map((r) => {
      const open = notFinal.includes(`${w}|${r.type}@${r.windowStart}`);
      return {
        tenant_id: tenant, type: r.type, window_start: r.windowStart.replace('T', ' ').slice(0, 19), src_partition: 0,
        cnt: r.cnt, value_cnt: r.valueCnt, sum_value: r.sum, min_value: r.min, max_value: r.max, max_received_at: chDateTime64(r.maxReceivedAt),
        contributions: r.cnt, is_final: open ? 0 : 1, kind: open ? 'early' : 'final', version: 2 * r.cnt + (open ? 0 : 1),
        watermark_ms: Date.parse(range.to), processor_id: 'e2e', emitted_at: chDateTime64(Date.now()),
      };
    });
    if (out.length) await ch.insertBatch(table, out, { dedupToken: `qapi-b-${randomUUID()}` });
  }
}

export const uuid = () => randomUUID();
export { sleep };
