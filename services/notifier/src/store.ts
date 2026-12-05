// S5-F8 (step 9b): the notifier's Postgres side: action_log (dedup + delivery state), actions.status, endpoints, and
// the auto-disable of a gone endpoint (one admin-style write: endpoint row + config.changed through the outbox).
import { SingleTenantDb } from '@eventpulse/shard-router';
import type { TenantDb } from '@eventpulse/shard-router';
import { randomUUID } from 'node:crypto';
import type pg from 'pg';
import { primaryOnlyRouter } from '@eventpulse/pg';
import type { ReadRouter } from '@eventpulse/pg';
import { CONTENT_TYPE_CONFIG_AVRO, HEADER_EVENT_ID, HEADER_KIND, HEADER_VERSION, enqueue } from '@eventpulse/outbox';
import type { ConfigChangedSerde } from '@eventpulse/outbox';
import { limitsForEvent, loadTenantSnapshot } from '@eventpulse/tenant-config';
import { decryptSecret } from '@eventpulse/webhook-signing';
import type { MasterKey } from '@eventpulse/webhook-signing';
import { writeAudit } from '@eventpulse/ssrf-guard';
import type { AuditEntry } from '@eventpulse/ssrf-guard';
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
  /** S5-F9: the signing secret (decrypted), or null when the master key cannot read it (DLQ secret_unreadable). */
  secret: string | null;
  /** During a rotation: the new secret, signing alongside `secret` until overlapUntilMs. */
  secretNext: string | null;
  overlapUntilMs: number | null;
}

export type LogStatus = 'delivering' | 'delivered' | 'failed' | 'dlq';

const ENDPOINT_COLS = 'endpoint_id, tenant_id, url, description, enabled, max_concurrency, timeout_ms, version, created_at, updated_at';

const ENDPOINT_ROW_SQL =
  'SELECT endpoint_id, tenant_id, url, enabled, deleted_at, timeout_ms, max_concurrency, version, secret_enc, secret_next_enc, secret_overlap_until FROM webhook_endpoints WHERE endpoint_id = $1';

/** S5-F9 + S6-F2: a row whose rotation overlap is over but not folded in yet (the replica may not have the promotion). */
const promotionDue = (x: { secret_next_enc: unknown; secret_overlap_until: Date | null } | undefined, now = Date.now()) =>
  !!x && x.secret_next_enc !== null && x.secret_overlap_until !== null && x.secret_overlap_until.getTime() <= now;

/**
 * S6-F1: action_log's partition key: the action's window start (ActionRecord.window.start, epoch ms). The same action
 * (one idempotency key) always carries the same window, so its log row is always the same row.
 */
export const windowStart = (a: Pick<ActionRecord, 'window'>): Date => new Date(a.window.start);

// S6-F5 (step 5c): every tenant table (action_log, actions, endpoint_breaker_state, webhook_endpoints, tenant_limits,
// webhook_security_audit, tenants + outbox for disableEndpoint) on the TENANT's shard through the TenantDb; dlq_meta
// stays on the core database. Endpoint-keyed calls find the shard through the tenant the action named (hint()), or,
// on a cold miss, by asking every shard (endpoint ids are global).
export class NotifierStore {
  readonly reads: ReadRouter;
  readonly db: TenantDb;
  /** endpoint id -> tenant id, learned from the actions (bounded) */
  private readonly tenantOfEndpoint = new Map<string, string>();
  constructor(
    /** the core database: dlq_meta (and every tenant table when no TenantDb is given) */
    readonly pool: pg.Pool,
    private readonly configTopic: string,
    private readonly configSerde: ConfigChangedSerde | null,
    /** S5-F9: WEBHOOK_SECRET_KEY, to decrypt the endpoints' signing secrets. */
    private readonly masterKey: MasterKey | null = null,
    /** S6-F2: read routing of the core database (packages/pg); default every read on the primary. */
    reads?: ReadRouter,
    /** S6-F5: the tenants' shards; default the core database for every tenant. */
    db?: TenantDb,
  ) {
    this.reads = reads ?? primaryOnlyRouter('notifier', pool);
    this.db = db ?? new SingleTenantDb(pool, this.reads);
  }

  /** The action's endpoint belongs to its tenant (the shard of every endpoint-keyed call). */
  hint(endpointId: string, tenantId: string): void {
    if (this.tenantOfEndpoint.size >= 100_000) this.tenantOfEndpoint.clear();
    this.tenantOfEndpoint.set(endpointId, tenantId);
  }

  /** The tenant of an endpoint: the hint, else every shard is asked (the row on its tenant's placement wins). */
  private async endpointTenant(endpointId: string): Promise<string | null> {
    const t = this.tenantOfEndpoint.get(endpointId);
    if (t) return t;
    for (const { shardId, pool } of this.db.shardPools()) {
      const r = await pool.query('SELECT tenant_id FROM webhook_endpoints WHERE endpoint_id = $1', [endpointId]);
      const tenant = r.rows[0]?.tenant_id as string | undefined;
      if (!tenant) continue;
      try {
        if ((await this.db.shardOf(tenant)) !== shardId) continue; // a copy left on another shard
      } catch {
        continue;
      }
      this.hint(endpointId, tenant);
      return tenant;
    }
    return null;
  }

  /** Step 6b: one statement on the tenant's shard, retried when the shard fences it (cutover freeze / moved). */
  private q(tenantId: string, sql: string, params: unknown[]): Promise<pg.QueryResult> {
    return this.db.retryFenced(tenantId, (pool) => pool.query(sql, params));
  }

  /** Step 6b: one transaction on the tenant's shard, retried as a whole when the shard fences it. */
  private tx<T>(tenantId: string, fn: (c: pg.PoolClient) => Promise<T>): Promise<T> {
    return this.db.retryFenced(tenantId, async (pool) => {
      const c = await pool.connect();
      try {
        await c.query('BEGIN');
        const out = await fn(c);
        await c.query('COMMIT');
        return out;
      } catch (e) {
        await c.query('ROLLBACK').catch(() => undefined);
        throw e;
      } finally {
        c.release();
      }
    });
  }

  /**
   * One delivery attempt begins: insert the log row, or bump attempts on an existing one, unless it is delivered
   * already. Returns the attempt number, or null = delivered before (a duplicate message: skip it).
   */
  async beginAttempt(a: ActionRecord): Promise<number | null> {
    // S6-F1: action_log is partitioned by window_start (the action's window: deterministic), part of the dedup key
    const r = await this.q(a.tenant_id, 
      `INSERT INTO action_log (idempotency_key, window_start, action_id, endpoint_id, tenant_id, status, attempts, first_attempt_at)
       VALUES ($1, $5, $2, $3, $4, 'delivering', 1, now())
       ON CONFLICT (idempotency_key, window_start) DO UPDATE SET attempts = action_log.attempts + 1, status = 'delivering', updated_at = now()
         WHERE action_log.status <> 'delivered'
       RETURNING attempts`,
      [a.idempotency_key, a.action_id, a.endpoint_id, a.tenant_id, windowStart(a)],
    );
    return r.rowCount === 0 ? null : Number(r.rows[0].attempts);
  }

  async markDelivered(a: ActionRecord, status: number): Promise<void> {
    await this.tx(a.tenant_id, async (c) => {
      await c.query(`UPDATE action_log SET status = 'delivered', last_status_code = $2, last_error = NULL, delivered_at = now(), updated_at = now() WHERE idempotency_key = $1 AND window_start = $3`, [a.idempotency_key, status, windowStart(a)]);
      await c.query(`UPDATE actions SET status = 'delivered', delivered_at = now() WHERE idempotency_key = $1 AND status = 'pending'`, [a.idempotency_key]);
    });
  }

  /** Is this action delivered already? (a duplicate message, or a retry copy whose key was delivered meanwhile) */
  async isDelivered(a: Pick<ActionRecord, 'idempotency_key' | 'window' | 'tenant_id'>): Promise<boolean> {
    // primary: the dedup decision must see the latest delivery (a replica behind it would re-deliver)
    // S6-F1: window_start prunes to one partition of action_log
    const r = await this.db.read(a.tenant_id, `SELECT 1 FROM action_log WHERE idempotency_key = $1 AND window_start = $2 AND status = 'delivered'`, [a.idempotency_key, windowStart(a)], { route: 'notifier.is_delivered', class: 'primary' });
    return (r.rowCount ?? 0) > 0;
  }

  /** 9c: a transient failure, the action now waits on a retry tier (attempts and the last error kept). */
  async markRetrying(a: ActionRecord, status: number | null, error: string): Promise<void> {
    await this.q(a.tenant_id, `UPDATE action_log SET status = 'retrying', last_status_code = $2, last_error = $3, updated_at = now() WHERE idempotency_key = $1 AND window_start = $4 AND status <> 'delivered'`, [a.idempotency_key, status, error.slice(0, 500), windowStart(a)]);
  }

  /**
   * dlq (both tables): a permanent error, transient retries exhausted, expired, or nothing to deliver to (endpoint
   * disabled / deleted / unknown). `status` / `error`: the last attempt's, when there was one.
   */
  async markDlq(a: ActionRecord, reason: string, status: number | null = null): Promise<void> {
    await this.tx(a.tenant_id, async (c) => {
      await c.query(
        `INSERT INTO action_log (idempotency_key, window_start, action_id, endpoint_id, tenant_id, status, attempts, last_error)
         VALUES ($1, $7, $2, $3, $4, 'dlq', 0, $5)
         ON CONFLICT (idempotency_key, window_start) DO UPDATE SET status = 'dlq', last_error = $5, last_status_code = coalesce($6, action_log.last_status_code), updated_at = now() WHERE action_log.status <> 'delivered'`,
        [a.idempotency_key, a.action_id, a.endpoint_id, a.tenant_id, reason.slice(0, 500), status, windowStart(a)],
      );
      await c.query(`UPDATE actions SET status = 'dlq' WHERE idempotency_key = $1 AND status = 'pending'`, [a.idempotency_key]);
    });
  }

  /** tenant_limits.action_concurrency (default when the tenant has no row). */
  async actionConcurrency(tenantId: string, def: number): Promise<number> {
    // tolerant: a cap that changed seconds ago may apply a moment later (it is also cached by the caller)
    const r = await this.db.read(tenantId, 'SELECT action_concurrency FROM tenant_limits WHERE tenant_id = $1', [tenantId], { route: 'notifier.action_concurrency', class: 'tolerant' });
    return r.rows[0] ? Number(r.rows[0].action_concurrency) : def;
  }

  /** Mirror one endpoint breaker of this instance (9c: shared view for the other instances and the admin API). */
  async saveBreaker(b: { endpointId: string; tenantId: string; instance: string; state: string; failures: number; cooldownMs: number; halfOpenAt: number | null }): Promise<void> {
    await this.q(b.tenantId, 
      `INSERT INTO endpoint_breaker_state (endpoint_id, instance, tenant_id, state, consecutive_failures, cooldown_ms, half_open_at, changed_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, now())
       ON CONFLICT (endpoint_id, instance) DO UPDATE SET state = EXCLUDED.state, consecutive_failures = EXCLUDED.consecutive_failures,
         cooldown_ms = EXCLUDED.cooldown_ms, half_open_at = EXCLUDED.half_open_at, changed_at = now()`,
      [b.endpointId, b.instance, b.tenantId, b.state, b.failures, Math.round(b.cooldownMs), b.halfOpenAt === null ? null : new Date(b.halfOpenAt)],
    );
  }

  /** Dead letters of the actions DLQ not replayed yet (ep_notifier_dlq_size / _oldest_age_seconds). */
  async dlqSizes(dlqTopic: string): Promise<{ size: number; oldestAgeS: number }> {
    // tolerant: a gauge
    const r = await this.reads.read(`SELECT count(*)::int AS n, coalesce(extract(epoch FROM now() - min(first_failed_at)), 0) AS age FROM dlq_meta WHERE dlq_topic = $1 AND replayed_at IS NULL`, [dlqTopic], { route: 'notifier.dlq_sizes', class: 'tolerant' });
    return { size: r.rows[0].n, oldestAgeS: Number(r.rows[0].age) };
  }

  /**
   * S6-F2: route notifier.endpoint. Tolerant (the replica when fresh), but:
   *   - never older than minVersion (the endpoint version the last config.changed announced: the cache passes it),
   *   - an unknown endpoint is confirmed on the primary (created a moment ago),
   *   - after this call folded in a rotation (promoteSecret wrote), or when the replica's row shows a rotation that is
   *     due, the primary is read: signing must never use a secret the primary has already dropped.
   */
  async loadEndpoint(endpointId: string, minVersion = 0): Promise<EndpointRow | null> {
    const tenant = await this.endpointTenant(endpointId);
    if (!tenant) return null;
    const promoted = await this.promoteSecret(endpointId); // S5-F9: a finished rotation overlap is folded in first (lazy drop of the old secret)
    const r = await this.db.read<Record<string, any>>(tenant, ENDPOINT_ROW_SQL, [endpointId], {
      route: 'notifier.endpoint',
      class: promoted ? 'primary' : 'tolerant',
      minVersion,
      versionOf: (row) => Number(row.version),
      primaryOnEmpty: true,
      accept: (rows) => !promotionDue(rows[0] as never),
    });
    const x = r.rows[0];
    if (!x) return null;
    const dec = (b: Buffer | null) => {
      if (!b || !this.masterKey) return null;
      try {
        return decryptSecret(b, this.masterKey);
      } catch {
        return null;
      }
    };
    const secret = dec(x.secret_enc);
    return {
      endpoint_id: x.endpoint_id,
      tenant_id: x.tenant_id,
      url: x.url,
      enabled: x.enabled,
      deleted: x.deleted_at !== null,
      timeout_ms: x.timeout_ms,
      max_concurrency: x.max_concurrency,
      version: Number(x.version),
      secret,
      secretNext: secret === null ? null : dec(x.secret_next_enc),
      overlapUntilMs: x.secret_overlap_until ? (x.secret_overlap_until as Date).getTime() : null,
    };
  }

  /**
   * S5-F9: the rotation overlap is over: the next secret becomes the current one, the old one is gone. Conditional, so
   * any number of readers (notifier instances, admin-api) may race to do it. Not a config change (no version bump):
   * a reader holding the row in cache computes the same thing from secret_overlap_until.
   */
  async promoteSecret(endpointId: string): Promise<boolean> {
    const tenant = await this.endpointTenant(endpointId);
    if (!tenant) return false;
    const r = await this.q(tenant, 
      `UPDATE webhook_endpoints SET secret_enc = secret_next_enc, secret_next_enc = NULL, secret_overlap_until = NULL
        WHERE endpoint_id = $1 AND secret_next_enc IS NOT NULL AND secret_overlap_until <= now()`,
      [endpointId],
    );
    return (r.rowCount ?? 0) > 0;
  }

  /** S5-F9: one webhook_security_audit row (stage connect / redirect). */
  async audit(e: AuditEntry): Promise<void> {
    if (e.tenantId) await this.db.retryFenced(e.tenantId, (pool) => writeAudit(pool, e));
    else await writeAudit(this.pool, e);
  }

  /**
   * ENDPOINT_GONE_DISABLE consecutive 410s: disable the endpoint the way admin-api would, in one transaction:
   * tenant lock, enabled = false + version + 1, tenants.config_version + 1, config.changed kind endpoint (full tenant
   * snapshot) through the outbox. Returns false if it was disabled or deleted already.
   */
  async disableEndpoint(endpointId: string): Promise<boolean> {
    const serde = this.configSerde;
    if (!serde) throw new Error('disableEndpoint needs the config.changed serde');
    const owner = await this.endpointTenant(endpointId);
    if (!owner) return false;
    return this.tx(owner, async (c) => { // the tenant's shard: its outbox carries the event
      const t = await c.query('SELECT tenant_id FROM webhook_endpoints WHERE endpoint_id = $1', [endpointId]);
      if (!t.rows[0]) {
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
        return false;
      }
      const v = u.rows[0];
      const bumped = await c.query('UPDATE tenants SET config_version = config_version + 1 WHERE tenant_id = $1 RETURNING config_version, now() AS changed_at', [tenantId]);
      const version = Number(bumped.rows[0].config_version);
      const snap = await loadTenantSnapshot(c, tenantId);
      if (!snap) throw new Error(`tenant ${tenantId} vanished`);
      const eventId = randomUUID();
      const payload = serde.encode({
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
    return true;
    });
  }
}
