// S5-F8 (step 9b): the notifier's Postgres side: action_log (dedup + delivery state), actions.status, endpoints, and
// the auto-disable of a gone endpoint (one admin-style write: endpoint row + config.changed through the outbox).
import { randomUUID } from 'node:crypto';
import type pg from 'pg';
import { CONTENT_TYPE_CONFIG_AVRO, HEADER_EVENT_ID, HEADER_KIND, HEADER_VERSION, enqueue } from '@eventpulse/outbox';
import type { ConfigChangedSerde } from '@eventpulse/outbox';
import { limitsForEvent, loadTenantSnapshot } from '@eventpulse/tenant-config';
import type { ActionRecord } from './body.js';

export interface EndpointRow {
  endpoint_id: string;
  tenant_id: string;
  url: string;
  enabled: boolean;
  deleted: boolean;
  timeout_ms: number;
  max_concurrency: number;
  version: number;
}

export type LogStatus = 'delivering' | 'delivered' | 'failed' | 'dlq';

const ENDPOINT_COLS = 'endpoint_id, tenant_id, url, description, enabled, max_concurrency, timeout_ms, version, created_at, updated_at';

export class NotifierStore {
  constructor(
    readonly pool: pg.Pool,
    private readonly configTopic: string,
    private readonly configSerde: ConfigChangedSerde | null,
  ) {}

  /**
   * One delivery attempt begins: insert the log row, or bump attempts on an existing one, unless it is delivered
   * already. Returns the attempt number, or null = delivered before (a duplicate message: skip it).
   */
  async beginAttempt(a: ActionRecord): Promise<number | null> {
    const r = await this.pool.query(
      `INSERT INTO action_log (idempotency_key, action_id, endpoint_id, tenant_id, status, attempts, first_attempt_at)
       VALUES ($1, $2, $3, $4, 'delivering', 1, now())
       ON CONFLICT (idempotency_key) DO UPDATE SET attempts = action_log.attempts + 1, status = 'delivering', updated_at = now()
         WHERE action_log.status <> 'delivered'
       RETURNING attempts`,
      [a.idempotency_key, a.action_id, a.endpoint_id, a.tenant_id],
    );
    return r.rowCount === 0 ? null : Number(r.rows[0].attempts);
  }

  async markDelivered(a: ActionRecord, status: number): Promise<void> {
    const c = await this.pool.connect();
    try {
      await c.query('BEGIN');
      await c.query(`UPDATE action_log SET status = 'delivered', last_status_code = $2, last_error = NULL, delivered_at = now(), updated_at = now() WHERE idempotency_key = $1`, [a.idempotency_key, status]);
      await c.query(`UPDATE actions SET status = 'delivered', delivered_at = now() WHERE idempotency_key = $1 AND status = 'pending'`, [a.idempotency_key]);
      await c.query('COMMIT');
    } catch (e) {
      await c.query('ROLLBACK').catch(() => undefined);
      throw e;
    } finally {
      c.release();
    }
  }

  /** failed: 9b's end state for permanent errors and exhausted in-process retries (9c routes them to retry tiers / DLQ). */
  async markFailed(a: ActionRecord, status: number | null, error: string): Promise<void> {
    await this.pool.query(`UPDATE action_log SET status = 'failed', last_status_code = $2, last_error = $3, updated_at = now() WHERE idempotency_key = $1 AND status <> 'delivered'`, [a.idempotency_key, status, error.slice(0, 500)]);
  }

  /** dlq: nothing to deliver to (endpoint disabled / deleted / unknown). */
  async markDlq(a: ActionRecord, reason: string): Promise<void> {
    const c = await this.pool.connect();
    try {
      await c.query('BEGIN');
      await c.query(
        `INSERT INTO action_log (idempotency_key, action_id, endpoint_id, tenant_id, status, attempts, last_error)
         VALUES ($1, $2, $3, $4, 'dlq', 0, $5)
         ON CONFLICT (idempotency_key) DO UPDATE SET status = 'dlq', last_error = $5, updated_at = now() WHERE action_log.status <> 'delivered'`,
        [a.idempotency_key, a.action_id, a.endpoint_id, a.tenant_id, reason],
      );
      await c.query(`UPDATE actions SET status = 'dlq' WHERE idempotency_key = $1 AND status = 'pending'`, [a.idempotency_key]);
      await c.query('COMMIT');
    } catch (e) {
      await c.query('ROLLBACK').catch(() => undefined);
      throw e;
    } finally {
      c.release();
    }
  }

  async loadEndpoint(endpointId: string): Promise<EndpointRow | null> {
    const r = await this.pool.query('SELECT endpoint_id, tenant_id, url, enabled, deleted_at, timeout_ms, max_concurrency, version FROM webhook_endpoints WHERE endpoint_id = $1', [endpointId]);
    const x = r.rows[0];
    return x ? { endpoint_id: x.endpoint_id, tenant_id: x.tenant_id, url: x.url, enabled: x.enabled, deleted: x.deleted_at !== null, timeout_ms: x.timeout_ms, max_concurrency: x.max_concurrency, version: Number(x.version) } : null;
  }

  /**
   * ENDPOINT_GONE_DISABLE consecutive 410s: disable the endpoint the way admin-api would, in one transaction:
   * tenant lock, enabled = false + version + 1, tenants.config_version + 1, config.changed kind endpoint (full tenant
   * snapshot) through the outbox. Returns false if it was disabled or deleted already.
   */
  async disableEndpoint(endpointId: string): Promise<boolean> {
    if (!this.configSerde) throw new Error('disableEndpoint needs the config.changed serde');
    const c = await this.pool.connect();
    try {
      await c.query('BEGIN');
      const t = await c.query('SELECT tenant_id FROM webhook_endpoints WHERE endpoint_id = $1', [endpointId]);
      if (!t.rows[0]) {
        await c.query('ROLLBACK');
        return false;
      }
      const tenantId = t.rows[0].tenant_id as string;
      await c.query('SELECT config_version FROM tenants WHERE tenant_id = $1 FOR UPDATE', [tenantId]);
      const u = await c.query(
        `UPDATE webhook_endpoints SET enabled = false, version = version + 1, updated_at = now()
          WHERE endpoint_id = $1 AND enabled AND deleted_at IS NULL RETURNING ${ENDPOINT_COLS}`,
        [endpointId],
      );
      if (u.rowCount === 0) {
        await c.query('ROLLBACK');
        return false;
      }
      const v = u.rows[0];
      const bumped = await c.query('UPDATE tenants SET config_version = config_version + 1 WHERE tenant_id = $1 RETURNING config_version, now() AS changed_at', [tenantId]);
      const version = Number(bumped.rows[0].config_version);
      const snap = await loadTenantSnapshot(c, tenantId);
      if (!snap) throw new Error(`tenant ${tenantId} vanished`);
      const eventId = randomUUID();
      const payload = this.configSerde.encode({
        eventId,
        tenantId,
        version,
        changedAt: bumped.rows[0].changed_at,
        config: snap.config,
        kind: 'endpoint',
        entityId: endpointId,
        entityVersion: Number(v.version),
        deleted: false,
        entity: { ...v, version: Number(v.version), disabled_reason: 'gone' },
        limits: limitsForEvent(snap.limits),
        endpointIds: snap.endpointIds,
      });
      await enqueue(c, { aggregateId: tenantId, topic: this.configTopic, key: tenantId, payload, headers: { [HEADER_EVENT_ID]: eventId, [HEADER_VERSION]: String(version), [HEADER_KIND]: 'endpoint', 'content-type': CONTENT_TYPE_CONFIG_AVRO } });
      await c.query('COMMIT');
      return true;
    } catch (e) {
      await c.query('ROLLBACK').catch(() => undefined);
      throw e;
    } finally {
      c.release();
    }
  }
}
