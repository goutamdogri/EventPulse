// The aggregate sources (S4-F7), one row shape for all of them, so two sources can be compared window by window:
//
//   reference  events_raw FINAL, computed directly (clickhouse/queries/reference/windows.sql): the oracle
//   path-a     ClickHouse materialized views (clickhouse/queries/path_a/*.sql)
//   path-b     the processor's ReplacingMergeTree(version) tables (S4-F6, clickhouse/queries/path_b/*.sql): FINAL
//              (default) or argMax per key, then summed over src_partition
//
// The SQL lives in committed files (so the query API, the compare tool and the tests run the SAME text), with
// ClickHouse query parameters only. This module picks the file and the parameters, and normalizes the rows.

import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { chDateTime64 } from '@eventpulse/clickhouse';
import type { Ch } from '@eventpulse/clickhouse';
import { isTumbling, validateSpec, windowSpec } from '@eventpulse/windowing';
import type { WindowSpec } from '@eventpulse/windowing';

export const SOURCES = ['reference', 'path-a', 'path-b'] as const;
export type AggSource = (typeof SOURCES)[number];

export class SourceNotAvailableError extends Error {
  readonly name = 'SourceNotAvailableError';
}

/** One window of one type, whatever the source. Times are ISO 8601 UTC ("...Z"). */
export interface AggRow {
  type: string;
  windowStart: string;
  cnt: number;
  valueCnt: number;
  sum: number;
  /** null when valueCnt = 0. */
  min: number | null;
  max: number | null;
  maxReceivedAt: string;
}

export interface AggQuery {
  tenant: string;
  window: string | WindowSpec;
  /** Windows whose START is in [from, to). */
  from: Date | string | number;
  to: Date | string | number;
  /** Empty or undefined = every type. */
  types?: string[];
  /** path-b only: collapse versions with FINAL (default) or argMax(col, version). Same result. */
  pathBForm?: PathBForm;
  /** path-b only: only windows every source partition has fired (is_final). */
  finalOnly?: boolean;
}

export const PATH_B_FORMS = ['final', 'argmax'] as const;
export type PathBForm = (typeof PATH_B_FORMS)[number];

/** Path B's tables (clickhouse/migrations/0004_path_b.sql), by window spec name. */
export const PATH_B_TABLES: Readonly<Record<string, string>> = { '1m': 'agg_1m', '1h': 'agg_1h', '5m_s1m': 'agg_5m_s1m' };

export interface TopType {
  type: string;
  cnt: number;
}

/** clickhouse/queries at the repo root (packages/agg-queries/dist -> ../../../clickhouse/queries), or CH_QUERIES_DIR. */
export function queriesDir(env: Record<string, string | undefined> = process.env): string {
  return env.CH_QUERIES_DIR || resolve(import.meta.dirname, '../../../clickhouse/queries');
}

const cache = new Map<string, string>();
export function loadSql(name: string, dir = queriesDir()): string {
  const p = resolve(dir, name);
  let s = cache.get(p);
  if (s === undefined) {
    s = readFileSync(p, 'utf8');
    cache.set(p, s);
  }
  return s;
}

/** Path A's stored tumbling targets, by window size. Sliding windows are merged from the 1m target. */
const PATH_A_TABLES: Readonly<Record<number, string>> = { 60_000: 'agg_1m_mv_target', 3_600_000: 'agg_1h_mv_target' };
const PATH_A_SLIDE_MS = 60_000;

interface RawAggRow {
  type: string;
  window_start: string;
  cnt: string | number;
  value_cnt: string | number;
  sum_value: number;
  min_value: number | null;
  max_value: number | null;
  max_received_at: string;
}

/** 'YYYY-MM-DD hh:mm:ss[.sss]' (UTC, as ClickHouse prints a 'UTC' column) -> ISO 8601 with Z and milliseconds. */
export function isoFromCh(s: string): string {
  const d = new Date(`${s.replace(' ', 'T')}Z`);
  if (!Number.isFinite(d.getTime())) throw new Error(`not a ClickHouse date-time: ${s}`);
  return d.toISOString();
}

export function normalize(r: RawAggRow): AggRow {
  return {
    type: r.type,
    windowStart: isoFromCh(r.window_start),
    cnt: Number(r.cnt),
    valueCnt: Number(r.value_cnt),
    sum: Number(r.sum_value),
    min: r.min_value === null ? null : Number(r.min_value),
    max: r.max_value === null ? null : Number(r.max_value),
    maxReceivedAt: isoFromCh(r.max_received_at),
  };
}

function baseParams(q: AggQuery) {
  return { tenant: q.tenant, types: q.types ?? [], from: chDateTime64(q.from), to: chDateTime64(q.to) };
}

/** The aggregates of every (type, window) of one tenant, from one source, ordered by type then window start. */
export async function fetchAggregates(ch: Ch, source: AggSource, q: AggQuery): Promise<AggRow[]> {
  const spec = validateSpec(typeof q.window === 'string' ? windowSpec(q.window) : q.window);
  const params = baseParams(q);
  let rows: RawAggRow[];
  if (source === 'reference') {
    rows = await ch.query<RawAggRow>(loadSql('reference/windows.sql'), { ...params, size_s: spec.sizeMs / 1000, slide_s: spec.slideMs / 1000 });
  } else if (source === 'path-a') {
    if (isTumbling(spec)) {
      const table = PATH_A_TABLES[spec.sizeMs];
      if (!table) throw new SourceNotAvailableError(`path-a stores only 1m and 1h tumbling windows, not ${spec.name}`);
      rows = await ch.query<RawAggRow>(loadSql('path_a/tumbling.sql'), { ...params, table });
    } else {
      if (spec.slideMs !== PATH_A_SLIDE_MS) throw new SourceNotAvailableError(`path-a sliding windows slide by 1m (the 1m table), not ${spec.slideMs} ms`);
      rows = await ch.query<RawAggRow>(loadSql('path_a/sliding.sql'), { ...params, size_s: spec.sizeMs / 1000 });
    }
  } else {
    const table = PATH_B_TABLES[spec.name];
    if (!table) throw new SourceNotAvailableError(`path-b stores the processor's window specs (${Object.keys(PATH_B_TABLES).join(', ')}), not ${spec.name}`);
    rows = await ch.query<RawAggRow>(loadSql(q.pathBForm === 'argmax' ? 'path_b/windows_argmax.sql' : 'path_b/windows.sql'), { ...params, table, final_only: q.finalOnly ?? false });
  }
  return rows.map(normalize);
}

/** Top types by event count of one tenant in [from, to). reference: events_raw FINAL; path-a: the 1m states; path-b: agg_1m FINAL. */
export async function fetchTopTypes(ch: Ch, source: AggSource, q: { tenant: string; from: AggQuery['from']; to: AggQuery['to']; limit: number }): Promise<TopType[]> {
  const file = source === 'reference' ? 'reference/top_types.sql' : source === 'path-a' ? 'path_a/top_types.sql' : 'path_b/top_types.sql';
  const rows = await ch.query<{ type: string; cnt: string | number }>(loadSql(file), { tenant: q.tenant, from: chDateTime64(q.from), to: chDateTime64(q.to), limit: q.limit });
  return rows.map((r) => ({ type: r.type, cnt: Number(r.cnt) }));
}
