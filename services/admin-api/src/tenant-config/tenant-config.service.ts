// The tenant config document and its config.changed event in ONE transaction (S3-F4; since S5-F6 through the shared
// write path, common/tenant-write.service.ts):
//
//   BEGIN; lock the tenant                                                       (404 unknown tenant)
//     current tenant_config.version; If-Match check against it                   (412)
//     INSERT ... ON CONFLICT (tenant_id) DO UPDATE SET version = version + 1 ... RETURNING version, updated_at
//     emit(kind tenant_config): tenants.config_version + 1, snapshot, outbox row
//   COMMIT
//
// The response's `version` (and ETag) stays tenant_config.version: the version of THIS document, what If-Match
// compares against. The event's `version` is the tenant's snapshot version (tenants.config_version), which also
// counts limits, rules, endpoints and API keys. For a tenant that only ever changed its config the two are equal.
//
// No-op PUT (same config as stored): still a new version and a new event. Simpler than comparing documents, and
// harmless: consumers apply the same snapshot again. The version then counts accepted PUTs, not distinct configs.
import { TENANT_DB, adminRead } from '../common/reads.js';
import type { TenantDb } from '@eventpulse/shard-router';
import { Inject, Injectable, NotFoundException, PreconditionFailedException } from '@nestjs/common';
import { TenantWriteService } from '../common/tenant-write.service.js';
import { ifMatchOk } from './if-match.js';
import type { IfMatch } from './if-match.js';

export interface TenantConfigView {
  tenant_id: string;
  config: Record<string, unknown>;
  version: number;
  updated_at: string | null;
}

export interface PutOutcome extends TenantConfigView {
  event_id: string;
  outbox_id: string;
  /** tenants.config_version of the event (Stage 5). */
  tenant_version: number;
}

export const CURRENT_CONFIG_SQL = 'SELECT version FROM tenant_config WHERE tenant_id = $1';
export const UPSERT_SQL = `
  INSERT INTO tenant_config (tenant_id, config, version) VALUES ($1, $2, 1)
  ON CONFLICT (tenant_id) DO UPDATE SET config = EXCLUDED.config, version = tenant_config.version + 1, updated_at = now()
  RETURNING version, updated_at`;

@Injectable()
export class TenantConfigService {
  constructor(
    @Inject(TENANT_DB) private readonly db: TenantDb,
    private readonly writer: TenantWriteService,
  ) {}

  async get(tenantId: string): Promise<TenantConfigView> {
    const r = await this.db.read(
      tenantId,
      'SELECT t.tenant_id, c.config, c.version, c.updated_at FROM tenants t LEFT JOIN tenant_config c USING (tenant_id) WHERE t.tenant_id = $1',
      [tenantId], { route: 'tenant_config.get', class: adminRead() });
    if (r.rowCount === 0) throw new NotFoundException(`unknown tenant ${tenantId}`);
    const row = r.rows[0];
    return { tenant_id: tenantId, config: row.config ?? {}, version: Number(row.version ?? 0), updated_at: row.updated_at?.toISOString() ?? null };
  }

  async put(tenantId: string, config: Record<string, unknown>, ifMatch: IfMatch): Promise<PutOutcome> {
    const { result, events } = await this.writer.run(tenantId, async ({ tx, emit }) => {
      const cur = await tx.query(CURRENT_CONFIG_SQL, [tenantId]);
      const current = Number(cur.rows[0]?.version ?? 0);
      if (!ifMatchOk(ifMatch, current)) {
        throw new PreconditionFailedException({ message: `If-Match does not match the current version ${current}`, current_version: current });
      }
      const up = await tx.query(UPSERT_SQL, [tenantId, JSON.stringify(config)]);
      const version = Number(up.rows[0].version);
      await emit({ kind: 'tenant_config', entityVersion: version });
      return { version, updatedAt: up.rows[0].updated_at as Date };
    });
    const ev = events[0];
    return {
      tenant_id: tenantId,
      config,
      version: result.version,
      updated_at: result.updatedAt.toISOString(),
      event_id: ev.eventId,
      outbox_id: ev.outboxId,
      tenant_version: ev.version,
    };
  }
}
