// Stage 6 (step 5c, S6-F5): the only cross-tenant reads of admin-api, as scatter-gather over every shard that holds
// data (packages/shard-router scatter), behind AdminKeyGuard.
//
//   GET /v1/admin/tenants[?mode=partial|all-or-error&timeout_ms=2000]           every tenant (placement, version)
//   GET /v1/admin/alerts[?state=FIRING&mode=...&timeout_ms=...]                every tenant's current alert states
//
// mode=partial (default): the rows of the shards that answered within timeout_ms; a shard that did not -> header
// X-EP-Partial: true, X-EP-Failed-Shards: s2,... and the same in the body (shards[]). mode=all-or-error: any missing
// shard -> 503 scatter_incomplete with the failed shard ids. A row is kept only on its tenant's placement shard (a
// copy left on another shard by a migration in progress is not shown twice).
import { BadRequestException, Controller, Get, Inject, Query, Res, UseGuards } from '@nestjs/common';
import type { Response } from 'express';
import type { ScatterMode, ScatterResult, TenantDb } from '@eventpulse/shard-router';
import { AdminKeyGuard } from '../common/admin-key.guard.js';
import { TENANT_DB } from '../common/reads.js';
import { DirectoryService, viaHttp } from '../directory/directory.service.js';

const ALERT_STATES = ['OK', 'PENDING', 'FIRING', 'RESOLVED'];

function scatterOpts(mode: string | undefined, timeout: string | undefined): { mode: ScatterMode; perShardTimeoutMs: number } {
  const m = mode ?? 'partial';
  if (m !== 'partial' && m !== 'all-or-error') throw new BadRequestException('mode must be partial or all-or-error');
  const t = timeout === undefined || timeout === '' ? 2_000 : Number(timeout);
  if (!Number.isInteger(t) || t < 10 || t > 30_000) throw new BadRequestException('timeout_ms must be an integer in [10, 30000]');
  return { mode: m, perShardTimeoutMs: t };
}

@Controller('v1/admin')
@UseGuards(AdminKeyGuard)
export class CrossTenantController {
  constructor(
    @Inject(TENANT_DB) private readonly db: TenantDb,
    private readonly dir: DirectoryService,
  ) {}

  /** Keep a row only on its tenant's placement shard (single database: every row). */
  private placed<R extends { tenant_id: string; shard_id: string }>(rows: R[]): R[] {
    const router = this.db.sharded ? this.dir.router : undefined;
    if (!router) return rows;
    return rows.filter((r) => {
      const p = router.placementOf(r.tenant_id);
      return p ? p.shardId === r.shard_id : true; // a tenant the cached map does not know yet: shown
    });
  }

  private headers<R>(res: Response, r: ScatterResult<R>) {
    if (!r.partial) return;
    res.setHeader('X-EP-Partial', 'true');
    res.setHeader('X-EP-Failed-Shards', r.shards.filter((s) => !s.ok).map((s) => s.id).join(','));
  }

  @Get('tenants')
  async tenants(@Query('mode') mode: string | undefined, @Query('timeout_ms') timeout: string | undefined, @Res({ passthrough: true }) res: Response) {
    const o = scatterOpts(mode, timeout);
    const r = await viaHttp(() => this.db.scatter<{ tenant_id: string; name: string; created_at: Date; config_version: string }>('SELECT tenant_id, name, created_at, config_version FROM tenants ORDER BY tenant_id', [], o));
    this.headers(res, r);
    const tenants = this.placed(r.rows)
      .map((t) => ({ tenant_id: t.tenant_id, name: t.name, shard_id: t.shard_id, config_version: Number(t.config_version), created_at: t.created_at }))
      .sort((a, b) => (a.tenant_id < b.tenant_id ? -1 : a.tenant_id > b.tenant_id ? 1 : 0));
    return { tenants, count: tenants.length, partial: r.partial, shards: r.shards };
  }

  @Get('alerts')
  async alerts(@Query('state') state: string | undefined, @Query('mode') mode: string | undefined, @Query('timeout_ms') timeout: string | undefined, @Res({ passthrough: true }) res: Response) {
    if (state !== undefined && state !== '' && !ALERT_STATES.includes(state)) throw new BadRequestException(`state must be one of ${ALERT_STATES.join(', ')}`);
    const o = scatterOpts(mode, timeout);
    const r = await viaHttp(() =>
      this.db.scatter<{ tenant_id: string; rule_id: string }>(
        `SELECT a.tenant_id, a.rule_id, a.state, a.alert_id, a.transition_seq, a.last_window_start, a.cooldown_until, a.updated_at,
                r.definition->>'name' AS name, coalesce(r.definition->>'severity', 'warning') AS severity
           FROM alerts a JOIN rules r USING (rule_id)
          WHERE a.alert_key = '' AND r.deleted_at IS NULL AND ($1::text IS NULL OR a.state = $1)
          ORDER BY a.tenant_id, a.rule_id`,
        [state || null],
        o,
      ),
    );
    this.headers(res, r);
    const alerts = this.placed(r.rows);
    return { alerts, count: alerts.length, partial: r.partial, shards: r.shards };
  }
}
