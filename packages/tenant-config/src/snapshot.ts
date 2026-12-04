// A tenant's config snapshot in ONE statement (S5-F6, S5-F5): what config.changed carries and what cfg:{tenant}
// caches. admin-api reads it INSIDE the write transaction (so the event matches the commit), the ingest nodes read it
// on a cache miss (step 2b). null = unknown tenant (cached negatively).
//
//   version      tenants.config_version (bumped by every admin write, any kind)
//   config       tenant_config.config, {} if none
//   limits       the effective limits (row or defaults)
//   endpointIds  webhook endpoints not deleted, by id

import type { ReadRouter } from '@eventpulse/pg';
import { effectiveLimits } from './limits.js';
import type { EffectiveLimits } from './limits.js';

export interface Queryable {
  query(text: string, values?: unknown[]): Promise<{ rows: any[] }>;
}

export interface TenantSnapshot {
  tenantId: string;
  version: number;
  config: Record<string, unknown>;
  configVersion: number;
  limits: EffectiveLimits;
  endpointIds: string[];
}

export const SNAPSHOT_SQL = `
  SELECT t.tenant_id, t.config_version,
         c.config, c.version AS tenant_config_version,
         l.rate_per_s, l.burst, l.max_payload_bytes, l.max_inflight, l.action_rate_per_min, l.action_concurrency,
         l.max_rules, l.version,
         ARRAY(SELECT e.endpoint_id FROM webhook_endpoints e
               WHERE e.tenant_id = t.tenant_id AND e.deleted_at IS NULL ORDER BY e.endpoint_id) AS endpoint_ids
  FROM tenants t
  LEFT JOIN tenant_config c ON c.tenant_id = t.tenant_id
  LEFT JOIN tenant_limits l ON l.tenant_id = t.tenant_id
  WHERE t.tenant_id = $1`;

export function snapshotFromRow(row: Record<string, any>): TenantSnapshot {
  return {
    tenantId: row.tenant_id,
    version: Number(row.config_version),
    config: row.config ?? {},
    configVersion: Number(row.tenant_config_version ?? 0),
    limits: effectiveLimits(row),
    endpointIds: row.endpoint_ids ?? [],
  };
}

export async function loadTenantSnapshot(q: Queryable, tenantId: string): Promise<TenantSnapshot | null> {
  const r = await q.query(SNAPSHOT_SQL, [tenantId]);
  return r.rows[0] ? snapshotFromRow(r.rows[0]) : null;
}

/** Anything with packages/pg ReadRouter's read(): the cache loads through it when a replica is configured. */
export type SnapshotReads = Pick<ReadRouter, 'read'>;

/**
 * S6-F2: the snapshot as a TOLERANT read (route cfg.snapshot): the replica when fresh, and never older than
 * minVersion (the version the latest config.changed invalidation announced: the cache passes it). An unknown tenant
 * is confirmed on the primary (a tenant created a moment ago must not be cached as unknown).
 */
export async function loadTenantSnapshotRouted(reads: SnapshotReads, tenantId: string, minVersion = 0): Promise<TenantSnapshot | null> {
  const r = await reads.read(SNAPSHOT_SQL, [tenantId], {
    route: 'cfg.snapshot',
    class: 'tolerant',
    minVersion,
    versionOf: (row: Record<string, any>) => Number(row.config_version),
    primaryOnEmpty: true,
  });
  return r.rows[0] ? snapshotFromRow(r.rows[0] as Record<string, any>) : null;
}

/** The limits as published in config.changed (limits_json): the effective values plus where they came from. */
export const limitsForEvent = (l: EffectiveLimits): Record<string, unknown> => ({ ...l });
