// QueryRepository (S4-F8): one method per endpoint, each running a COMMITTED SQL file (clickhouse/queries/path_b,
// path_a, raw) with query parameters only. Every query:
//   - names the tenant as its FIRST predicate (tenant_id = {tenant:String}: the sorting key prunes on it), and
//   - sends SQL_tenant_id = <tenant>, which the row policy tenant_scope checks for the query_api user: a query that
//     forgot its WHERE still reads only this tenant's rows (clickhouse/migrations/0005_query_api.sql);
//   - runs with max_execution_time / max_result_rows (and the user's read-only profile).
// The tenant always comes from the caller (the API key), never from request parameters.

import { Inject, Injectable, OnModuleDestroy } from '@nestjs/common';
import { Ch } from '@eventpulse/clickhouse';
import type { QueryStats } from '@eventpulse/clickhouse';
import { PATH_B_TABLES, loadSql } from '@eventpulse/agg-queries';
import { isTumbling } from '@eventpulse/windowing';
import { CONFIG } from '../config.js';
import type { AppConfig } from '../config.js';
import type { AggregatesQuery, Source } from './range.js';
import { chTime, isoFromCh } from './range.js';

const PATH_A_TABLES: Readonly<Record<string, string>> = { '1m': 'agg_1m_mv_target', '1h': 'agg_1h_mv_target' };

export interface AggregateRow {
  type: string;
  window_start: string;
  window_end: string;
  cnt: number;
  value_cnt: number;
  sum: number;
  min: number | null;
  max: number | null;
  avg: number | null;
  /** Path B: every source partition has fired the window. Path A: null (no notion of final). */
  is_final: boolean | null;
}

export interface RawEvent {
  event_id: string;
  type: string;
  occurred_at: string;
  received_at: string;
  schema_version: number;
  value: number | null;
  source: string | null;
  payload: unknown;
}

export interface Result<T> {
  rows: T[];
  stats: QueryStats;
}

const NIL_UUID = '00000000-0000-0000-0000-000000000000';

function toEvent(r: any): RawEvent {
  let payload: unknown = r.payload;
  try {
    payload = JSON.parse(r.payload);
  } catch {
    /* kept as text */
  }
  return {
    event_id: r.event_id,
    type: r.type,
    occurred_at: isoFromCh(r.occurred_at),
    received_at: isoFromCh(r.received_at),
    schema_version: Number(r.schema_version),
    value: Number(r.has_value) === 1 ? Number(r.value) : null,
    source: r.source ?? null,
    payload,
  };
}

const sum = (a: QueryStats, b: QueryStats): QueryStats => ({ readRows: a.readRows + b.readRows, readBytes: a.readBytes + b.readBytes, elapsedMs: a.elapsedMs === null || b.elapsedMs === null ? null : a.elapsedMs + b.elapsedMs });

@Injectable()
export class QueryRepository implements OnModuleDestroy {
  readonly ch: Ch;

  constructor(@Inject(CONFIG) private readonly cfg: Pick<AppConfig, 'clickhouse' | 'query'>) {
    this.ch = new Ch(cfg.clickhouse);
  }

  async onModuleDestroy() {
    await this.ch.close();
  }

  private run<T>(tenant: string, file: string, params: Record<string, unknown>): Promise<Result<T>> {
    return this.ch.queryWithStats<T>(loadSql(file), { ...params, tenant }, { SQL_tenant_id: tenant, max_execution_time: this.cfg.query.maxExecutionS, max_result_rows: String(this.cfg.query.maxResultRows), result_overflow_mode: 'throw' } as any);
  }

  async aggregates(tenant: string, q: AggregatesQuery): Promise<Result<AggregateRow>> {
    const base = { types: q.types, from: chTime(q.from), to: chTime(q.to) };
    const spec = q.window;
    let r: Result<any>;
    if (q.source === 'processor') {
      r = await this.run(tenant, 'path_b/windows.sql', { ...base, table: PATH_B_TABLES[spec.name], final_only: q.finalOnly });
    } else if (isTumbling(spec)) {
      r = await this.run(tenant, 'path_a/tumbling.sql', { ...base, table: PATH_A_TABLES[spec.name] });
    } else {
      r = await this.run(tenant, 'path_a/sliding.sql', { ...base, size_s: spec.sizeMs / 1000 });
    }
    const rows = r.rows.map((x): AggregateRow => {
      const start = Date.parse(isoFromCh(x.window_start));
      const valueCnt = Number(x.value_cnt);
      const s = Number(x.sum_value);
      return {
        type: x.type,
        window_start: new Date(start).toISOString(),
        window_end: new Date(start + spec.sizeMs).toISOString(),
        cnt: Number(x.cnt),
        value_cnt: valueCnt,
        sum: s,
        min: x.min_value === null ? null : Number(x.min_value),
        max: x.max_value === null ? null : Number(x.max_value),
        avg: valueCnt > 0 ? s / valueCnt : null,
        is_final: q.source === 'processor' ? Number(x.is_final) === 1 : null,
      };
    });
    return { rows, stats: r.stats };
  }

  /** Path B: the minimum over source partitions of the newest watermark on this tenant's rows (null: none yet). */
  async watermark(tenant: string, windowName: string): Promise<Result<number | null>> {
    const r = await this.run<{ watermark_ms: string | number | null; partitions: string | number }>(tenant, 'path_b/watermark.sql', { table: PATH_B_TABLES[windowName] });
    const row = r.rows[0];
    const wm = row && Number(row.partitions) > 0 && row.watermark_ms !== null ? Number(row.watermark_ms) : null;
    return { rows: [wm], stats: r.stats };
  }

  async topTypes(tenant: string, source: Source, from: number, to: number, limit: number): Promise<Result<{ type: string; cnt: number }>> {
    const r = await this.run<{ type: string; cnt: string | number }>(tenant, source === 'processor' ? 'path_b/top_types.sql' : 'path_a/top_types.sql', { from: chTime(from), to: chTime(to), limit });
    return { rows: r.rows.map((x) => ({ type: x.type, cnt: Number(x.cnt) })), stats: r.stats };
  }

  /** Stage 9 (S9-F7): the tenant's types in [from, to) with counts (clickhouse/queries/path_b/types.sql). */
  async types(tenant: string, window: string, from: number, to: number, limit: number): Promise<Result<{ type: string; cnt: number; last_window_start: string }>> {
    const table = window === '1h' ? 'agg_1h' : 'agg_1m';
    const r = await this.run<{ type: string; cnt: string | number; last_window_start: string }>(tenant, 'path_b/types.sql', { table, from: chTime(from), to: chTime(to), limit });
    return { rows: r.rows.map((x) => ({ type: x.type, cnt: Number(x.cnt), last_window_start: isoFromCh(x.last_window_start) })), stats: r.stats };
  }

  async event(tenant: string, eventId: string): Promise<Result<RawEvent>> {
    const r = await this.run<any>(tenant, 'raw/event_by_id.sql', { event_id: eventId });
    return { rows: r.rows.map(toEvent), stats: r.stats };
  }

  /** One page, strictly after (afterTs, afterId); fetches limit + 1 to know whether there is more. */
  async events(tenant: string, p: { from: number; to: number; types: string[]; afterTs?: number; afterId?: string; limit: number }): Promise<Result<RawEvent> & { more: boolean }> {
    const r = await this.run<any>(tenant, 'raw/events_page.sql', {
      from: chTime(p.from),
      to: chTime(p.to),
      types: p.types,
      after_ts: chTime(p.afterTs ?? p.from),
      after_id: p.afterId ?? NIL_UUID,
      limit: p.limit + 1,
    });
    const more = r.rows.length > p.limit;
    return { rows: r.rows.slice(0, p.limit).map(toEvent), stats: r.stats, more };
  }

  static sum = sum;
}
