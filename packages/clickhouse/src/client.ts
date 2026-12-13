// The one ClickHouse client wrapper (S4-F1). Services, tools and tests go through this, never through
// @clickhouse/client directly, so connection settings, insert dedup and "no string-built SQL values" live in one
// place.
//
// Rules:
//   - Values reach SQL only as ClickHouse query parameters ({tenant:String}), passed in `params`. Never build a
//     value into the SQL text. (Identifiers such as a table name are checked by assertIdentifier.)
//   - insertBatch() always sends an insert_deduplication_token when one is given: a retry of the SAME batch (same
//     token) is dropped by ClickHouse instead of stored twice. On a non-replicated table that only works when the
//     table has non_replicated_deduplication_window > 0 (clickhouse/migrations/0001_events_raw.sql). It also turns
//     on deduplicate_blocks_in_dependent_materialized_views, so the table's materialized views drop the retried
//     block too (their targets need the same window: 0002_path_a.sql).

import { createClient } from '@clickhouse/client';
import type { ClickHouseClient, ClickHouseSettings } from '@clickhouse/client';
import { configError } from '@eventpulse/lifecycle';

export interface ChConfig {
  url: string;
  username: string;
  password: string;
  database: string;
  requestTimeoutMs: number;
  maxOpenConnections: number;
  /** gzip request bodies (inserts). */
  compressRequest: boolean;
  application: string;
}

export type Env = Record<string, string | undefined>;

function int(env: Env, key: string, def: number, min: number): number {
  const v = env[key];
  if (v === undefined || v === '') return def;
  const n = Number(v);
  if (!Number.isInteger(n) || n < min) configError(`${key} must be an integer >= ${min}, got "${v}"`);
  return n;
}

/**
 *   CLICKHOUSE_URL        http://localhost:8123 (the "ch" Toxiproxy proxy is http://localhost:18123)
 *   CLICKHOUSE_USER / CLICKHOUSE_PASSWORD / CLICKHOUSE_DB (default eventpulse)
 *   CLICKHOUSE_REQUEST_TIMEOUT_MS (default 30000)   CLICKHOUSE_MAX_CONNECTIONS (default 10)
 *   CLICKHOUSE_COMPRESS_REQUEST (default true)
 */
export function loadChConfig(env: Env = process.env, application = 'eventpulse'): ChConfig {
  const password = env.CLICKHOUSE_PASSWORD;
  if (password === undefined) configError('CLICKHOUSE_PASSWORD is required (see infra/compose/.env)');
  return {
    url: env.CLICKHOUSE_URL || 'http://localhost:8123',
    username: env.CLICKHOUSE_USER || 'eventpulse',
    password,
    database: env.CLICKHOUSE_DB || 'eventpulse',
    requestTimeoutMs: int(env, 'CLICKHOUSE_REQUEST_TIMEOUT_MS', 30_000, 1),
    maxOpenConnections: int(env, 'CLICKHOUSE_MAX_CONNECTIONS', 10, 1),
    compressRequest: env.CLICKHOUSE_COMPRESS_REQUEST !== 'false',
    application,
  };
}

const IDENT_RE = /^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$/;

/** Table / database names are the only things put into SQL text: they must be plain identifiers. */
export function assertIdentifier(s: string): string {
  if (!IDENT_RE.test(s)) throw new Error(`not a plain identifier: "${s}"`);
  return s;
}

export interface InsertOptions {
  /** Same batch (same source offsets) = same token: a retried insert is dropped by ClickHouse. */
  dedupToken?: string;
  /** query_id of the INSERT (find it later in system.query_log, e.g. to count dedup hits). Default: a random UUID. */
  queryId?: string;
  settings?: ClickHouseSettings;
}

export interface InsertOutcome {
  /** Rows sent. */
  rows: number;
  /**
   * written_rows from the response summary. NOT a dedup signal: ClickHouse 25.8 reports a block dropped by its
   * insert_deduplication_token as written too. Dedup hits are in system.query_log
   * (ProfileEvents['DuplicatedInsertedBlocks'] of the query_id).
   */
  writtenRows: number;
  durationMs: number;
  queryId: string;
}

export class Ch {
  readonly client: ClickHouseClient;

  constructor(readonly cfg: ChConfig) {
    this.client = createClient({
      url: cfg.url,
      username: cfg.username,
      password: cfg.password,
      database: cfg.database,
      application: cfg.application,
      request_timeout: cfg.requestTimeoutMs,
      max_open_connections: cfg.maxOpenConnections,
      compression: { request: cfg.compressRequest, response: true },
      keep_alive: { enabled: true },
      clickhouse_settings: {
        // Inserts wait until the block is written; date-times may be sent as 'YYYY-MM-DD hh:mm:ss.sss' (UTC).
        wait_end_of_query: 1,
        date_time_input_format: 'best_effort',
      },
    });
  }

  /** A JSONEachRow insert of one block. Throws on failure (classify with classifyChError). */
  async insertBatch(table: string, rows: readonly object[], opts: InsertOptions = {}): Promise<InsertOutcome> {
    const t0 = performance.now();
    if (rows.length === 0) return { rows: 0, writtenRows: 0, durationMs: 0, queryId: '' };
    const settings: ClickHouseSettings = { ...opts.settings };
    if (opts.dedupToken) {
      settings.insert_deduplicate = 1;
      settings.insert_deduplication_token = opts.dedupToken;
      // Without this, a retried block is dropped from the table but STILL aggregated by its materialized views
      // (Path A would count a retried batch twice). See clickhouse/migrations/0002_path_a.sql.
      settings.deduplicate_blocks_in_dependent_materialized_views = 1;
    }
    const r = await this.client.insert({ table: assertIdentifier(table), values: rows as object[], format: 'JSONEachRow', clickhouse_settings: settings, query_id: opts.queryId });
    return {
      rows: rows.length,
      writtenRows: r.summary ? Number(r.summary.written_rows) : rows.length,
      durationMs: performance.now() - t0,
      queryId: r.query_id,
    };
  }

  /** SELECT with ClickHouse query parameters; returns the rows (JSONEachRow). */
  async query<T = Record<string, unknown>>(sql: string, params: Record<string, unknown> = {}, settings?: ClickHouseSettings): Promise<T[]> {
    const rs = await this.client.query({ query: sql, query_params: params, format: 'JSONEachRow', clickhouse_settings: settings });
    return rs.json<T>();
  }

  /**
   * query() plus what the server says it cost (the X-ClickHouse-Summary header: rows / bytes read, server-side
   * elapsed time). S4-F8: the query API returns it in its response metadata.
   */
  async queryWithStats<T = Record<string, unknown>>(sql: string, params: Record<string, unknown> = {}, settings?: ClickHouseSettings, queryId?: string): Promise<{ rows: T[]; stats: QueryStats }> {
    const rs = await this.client.query({ query: sql, query_params: params, format: 'JSONEachRow', clickhouse_settings: settings, query_id: queryId });
    const rows = await rs.json<T>();
    return { rows, stats: parseSummary(rs.response_headers['x-clickhouse-summary']) };
  }

  /** DDL / statements without a result. */
  async command(sql: string, params: Record<string, unknown> = {}, settings?: ClickHouseSettings): Promise<void> {
    await this.client.command({ query: sql, query_params: params, clickhouse_settings: settings });
  }

  async ping(): Promise<boolean> {
    const r = await this.client.ping();
    return r.success;
  }

  close(): Promise<void> {
    return this.client.close();
  }
}

/** 'YYYY-MM-DD hh:mm:ss.sss' in UTC: what a DateTime64(3, 'UTC') column takes in JSONEachRow. */
export function chDateTime64(d: Date | number | string): string {
  const date = d instanceof Date ? d : new Date(d);
  const t = date.getTime();
  if (!Number.isFinite(t)) throw new Error(`not a date-time: ${String(d)}`);
  return date.toISOString().replace('T', ' ').replace('Z', '');
}

export interface QueryStats {
  readRows: number;
  readBytes: number;
  /** Server-side elapsed time (ms), null when the server did not report it. */
  elapsedMs: number | null;
}

/** The X-ClickHouse-Summary header (JSON with string numbers; elapsed_ns since 23.x). */
export function parseSummary(h: string | string[] | undefined): QueryStats {
  const raw = Array.isArray(h) ? h[0] : h;
  try {
    const j = raw ? JSON.parse(raw) : {};
    return { readRows: Number(j.read_rows ?? 0), readBytes: Number(j.read_bytes ?? 0), elapsedMs: j.elapsed_ns !== undefined ? Number(j.elapsed_ns) / 1e6 : null };
  } catch {
    return { readRows: 0, readBytes: 0, elapsedMs: null };
  }
}
