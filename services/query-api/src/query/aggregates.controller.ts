// GET /v1/aggregates, GET /v1/aggregates/top-types (S4-F8; docs/api-contract.md "Query API").
import { Controller, Get, Inject, Query, UseGuards } from '@nestjs/common';
import { ApiKeyGuard, TenantId } from '../common/auth.guard.js';
import { CONFIG } from '../config.js';
import type { AppConfig } from '../config.js';
import { QueryMetrics } from '../observability/metrics.js';
import { QueryRepository } from './repository.js';
import { iso, parseAggregatesQuery, parseTopTypesQuery, parseTypesQuery } from './range.js';
import type { QueryStats } from '@eventpulse/clickhouse';

export function meta(route: string, m: QueryMetrics, stats: QueryStats, t0: number, extra: Record<string, unknown> = {}) {
  m.readRows.labels(route).observe(stats.readRows);
  if (stats.elapsedMs !== null) m.chElapsed.labels(route).observe(stats.elapsedMs / 1000);
  return { ...extra, read_rows: stats.readRows, read_bytes: stats.readBytes, elapsed_ms: stats.elapsedMs === null ? null : Math.round(stats.elapsedMs * 1000) / 1000, query_ms: Math.round(performance.now() - t0) };
}

@Controller('v1/aggregates')
@UseGuards(ApiKeyGuard)
export class AggregatesController {
  constructor(
    private readonly repo: QueryRepository,
    private readonly m: QueryMetrics,
    @Inject(CONFIG) private readonly cfg: AppConfig,
  ) {}

  @Get()
  async aggregates(@TenantId() tenant: string, @Query() q: Record<string, unknown>) {
    const t0 = performance.now();
    const p = parseAggregatesQuery(q, this.cfg.limits);
    const [rows, wm] = await Promise.all([this.repo.aggregates(tenant, p), p.source === 'processor' ? this.repo.watermark(tenant, p.window.name) : Promise.resolve(null)]);
    const stats = wm ? QueryRepository.sum(rows.stats, wm.stats) : rows.stats;
    const watermark = wm?.rows[0] ?? null;
    return {
      window: p.window.name,
      source: p.source,
      from: iso(p.from),
      to: iso(p.to),
      requested: { from: iso(p.requested.from), to: iso(p.requested.to) },
      rows: rows.rows,
      meta: meta('aggregates', this.m, stats, t0, { source: p.source, watermark_ms: watermark, watermark: watermark === null ? null : iso(watermark), final_only: p.finalOnly }),
    };
  }

  @Get('top-types')
  async topTypes(@TenantId() tenant: string, @Query() q: Record<string, unknown>) {
    const t0 = performance.now();
    const p = parseTopTypesQuery(q, this.cfg.limits);
    const r = await this.repo.topTypes(tenant, p.source, p.from, p.to, p.limit);
    return { source: p.source, from: iso(p.from), to: iso(p.to), requested: { from: iso(p.requested.from), to: iso(p.requested.to) }, types: r.rows, meta: meta('top_types', this.m, r.stats, t0, { source: p.source }) };
  }
}

/** Stage 9 (S9-F7): GET /v1/types?from=&to=[&window=1m][&limit=200]: the tenant's event types in the range, for pickers. */
@Controller('v1/types')
@UseGuards(ApiKeyGuard)
export class TypesController {
  constructor(
    private readonly repo: QueryRepository,
    private readonly m: QueryMetrics,
    @Inject(CONFIG) private readonly cfg: AppConfig,
  ) {}

  @Get()
  async types(@TenantId() tenant: string, @Query() q: Record<string, unknown>) {
    const t0 = performance.now();
    const p = parseTypesQuery(q, this.cfg.limits);
    const r = await this.repo.types(tenant, p.window.name, p.from, p.to, p.limit);
    return { window: p.window.name, from: iso(p.from), to: iso(p.to), requested: { from: iso(p.requested.from), to: iso(p.requested.to) }, types: r.rows, meta: meta('types', this.m, r.stats, t0, { source: 'processor', truncated: r.rows.length === p.limit }) };
  }
}
