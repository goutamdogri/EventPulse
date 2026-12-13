// S5-F9: one row of webhook_security_audit per block (admin-api at registration, the notifier at connect / redirect),
// plus a structured log line. Typed structurally so the package does not depend on pg.
import type { SsrfStage } from './lookup.js';
import { getLogger } from '@eventpulse/logger';

export interface AuditEntry {
  tenantId: string | null;
  endpointId: string | null;
  stage: SsrfStage;
  url: string;
  resolvedIps: string[];
  reason: string;
  message?: string;
}

interface Queryable {
  query(sql: string, params: unknown[]): Promise<unknown>;
}

/** URLs are logged without their query string (it may carry a receiver's token). */
export function redactUrl(raw: string): string {
  try {
    const u = new URL(raw);
    return `${u.protocol}//${u.host}${u.pathname}${u.search ? '?…' : ''}`;
  } catch {
    return raw.slice(0, 200);
  }
}

export async function writeAudit(q: Queryable, e: AuditEntry): Promise<void> {
  await q.query(
    `INSERT INTO webhook_security_audit (tenant_id, endpoint_id, stage, url, resolved_ips, reason) VALUES ($1, $2, $3, $4, $5, $6)`,
    [e.tenantId, e.endpointId, e.stage, redactUrl(e.url).slice(0, 2048), e.resolvedIps, e.reason],
  );
}

/** The structured log line of a block (the process logger: one JSON line with the service's base fields). */
export function logBlock(service: string, e: AuditEntry): void {
  getLogger().warn({ blocking_service: service, tenant_id: e.tenantId, endpoint_id: e.endpointId, stage: e.stage, url: redactUrl(e.url), resolved_ips: e.resolvedIps, reason: e.reason, detail: e.message }, 'webhook destination blocked');
}
