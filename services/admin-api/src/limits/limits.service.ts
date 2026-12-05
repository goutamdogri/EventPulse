// A tenant's limits (S5-F6, enforced by S5-F1 / S5-F10 / S5-F8): GET / PUT / DELETE /v1/admin/tenants/:t/limits.
//
//   PUT     the whole limits document (every field), If-Match against tenant_limits.version (0 = no row yet)
//   DELETE  back to the defaults (the row is removed); If-Match the same way
//
// Both go through TenantWriteService: one transaction with the tenant lock, the row write, and a config.changed
// (kind limits) carrying the EFFECTIVE limits, so a consumer never has to know the defaults.
import { TENANT_DB, adminRead } from '../common/reads.js';
import type { TenantDb } from '@eventpulse/shard-router';
import { Inject, Injectable, NotFoundException, PreconditionFailedException } from '@nestjs/common';
import type { Pool, PoolClient } from 'pg';
import { effectiveLimits, validateLimits } from '@eventpulse/tenant-config';
import type { EffectiveLimits } from '@eventpulse/tenant-config';
import { CONFIG } from '../config.js';
import type { AppConfig } from '../config.js';
import { invalid } from '../common/http.js';
import { TenantWriteService } from '../common/tenant-write.service.js';
import { ifMatchOk } from '../tenant-config/if-match.js';
import type { IfMatch } from '../tenant-config/if-match.js';

export interface LimitsView {
  tenant_id: string;
  limits: Omit<EffectiveLimits, 'source' | 'version'>;
  source: 'row' | 'default';
  version: number;
  updated_at: string | null;
}

export interface LimitsWriteOutcome extends LimitsView {
  event_id: string;
  outbox_id: string;
  tenant_version: number;
}

const SELECT_SQL = 'SELECT * FROM tenant_limits WHERE tenant_id = $1';
export const UPSERT_LIMITS_SQL = `
  INSERT INTO tenant_limits (tenant_id, rate_per_s, burst, max_payload_bytes, max_inflight, action_rate_per_min, action_concurrency, max_rules, version)
  VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 1)
  ON CONFLICT (tenant_id) DO UPDATE SET
    rate_per_s = EXCLUDED.rate_per_s, burst = EXCLUDED.burst, max_payload_bytes = EXCLUDED.max_payload_bytes,
    max_inflight = EXCLUDED.max_inflight, action_rate_per_min = EXCLUDED.action_rate_per_min,
    action_concurrency = EXCLUDED.action_concurrency, max_rules = EXCLUDED.max_rules,
    version = tenant_limits.version + 1, updated_at = now()
  RETURNING *`;

function view(tenantId: string, row: Record<string, unknown> | undefined): LimitsView {
  const { source, version, ...limits } = effectiveLimits(row);
  return { tenant_id: tenantId, limits, source, version, updated_at: row ? (row.updated_at as Date).toISOString() : null };
}

@Injectable()
export class LimitsService {
  constructor(
    @Inject(TENANT_DB) private readonly db: TenantDb,
    @Inject(CONFIG) private readonly cfg: AppConfig,
    private readonly writer: TenantWriteService,
  ) {}

  async get(tenantId: string): Promise<LimitsView> {
    const t = await this.db.read(tenantId, 'SELECT 1 FROM tenants WHERE tenant_id = $1', [tenantId], { route: 'limits.tenant_exists', class: adminRead(), primaryOnEmpty: true });
    if (t.rowCount === 0) throw new NotFoundException(`unknown tenant ${tenantId}`);
    const r = await this.db.read(tenantId, SELECT_SQL, [tenantId], { route: 'limits.get', class: adminRead() });
    return view(tenantId, r.rows[0]);
  }

  async put(tenantId: string, body: unknown, ifMatch: IfMatch): Promise<LimitsWriteOutcome> {
    const v = validateLimits(body, this.cfg.limitsMaxPayloadBytes);
    if (!v.ok) throw invalid(v.errors);
    const l = v.limits;
    return this.write(tenantId, ifMatch, async (tx) => {
      const r = await tx.query(UPSERT_LIMITS_SQL, [tenantId, l.rate_per_s, l.burst, l.max_payload_bytes, l.max_inflight, l.action_rate_per_min, l.action_concurrency, l.max_rules]);
      return r.rows[0];
    });
  }

  /** Back to the defaults. A tenant already on the defaults still gets a version and an event (like a no-op PUT). */
  async reset(tenantId: string, ifMatch: IfMatch): Promise<LimitsWriteOutcome> {
    return this.write(tenantId, ifMatch, async (tx) => {
      await tx.query('DELETE FROM tenant_limits WHERE tenant_id = $1', [tenantId]);
      return undefined;
    });
  }

  private async write(tenantId: string, ifMatch: IfMatch, change: (tx: PoolClient) => Promise<Record<string, unknown> | undefined>): Promise<LimitsWriteOutcome> {
    const { result, events } = await this.writer.run(tenantId, async ({ tx, emit }) => {
      const cur = await tx.query('SELECT version FROM tenant_limits WHERE tenant_id = $1', [tenantId]);
      const current = Number(cur.rows[0]?.version ?? 0);
      if (!ifMatchOk(ifMatch, current)) {
        throw new PreconditionFailedException({ message: `If-Match does not match the current version ${current}`, current_version: current });
      }
      const row = await change(tx);
      const out = view(tenantId, row);
      await emit({ kind: 'limits', entityVersion: out.version, entity: { ...out.limits, source: out.source, version: out.version } });
      return out;
    });
    const ev = events[0];
    return { ...result, event_id: ev.eventId, outbox_id: ev.outboxId, tenant_version: ev.version };
  }
}
