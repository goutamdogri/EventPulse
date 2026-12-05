// ONE write path for everything the admin API changes about a tenant (S3-F4, extended in S5-F6):
//
//   S6-F5 (step 5c): on the tenant's SHARD (TenantDb: its placement in the directory); the outbox row goes to that
//   shard's outbox, published by the relay of that shard. A tenant without placement is a 404.
//
//   BEGIN
//     SELECT config_version FROM tenants WHERE tenant_id = $1 FOR UPDATE      404 unknown tenant; serializes every
//                                                                            write of one tenant (any kind)
//     fn(ctx): entity checks (If-Match -> 412, limits -> 409...) and the entity write
//       ctx.emit(...) for each change to announce, AFTER its write:
//         UPDATE tenants SET config_version = config_version + 1 RETURNING ...   one version per event
//         snapshot (config + effective limits + endpoint ids) read IN this transaction
//         enqueue(tx, config.changed)                                            packages/outbox
//     admin:after-update-before-commit                                           crash / error point
//   COMMIT
//
// Either the change and all its outbox rows commit, or nothing does: nothing is published for a rolled-back change,
// and a committed one is published (at least once) by services/outbox-relay. Every event carries the tenant's full
// snapshot at its version, so a consumer that applies "if version > mine" never needs an earlier event.
import { beginTx } from '@eventpulse/pg';
import { randomUUID } from 'node:crypto';
import { Inject, Injectable, NotFoundException, ServiceUnavailableException } from '@nestjs/common';
import type { PoolClient } from 'pg';
import { FaultInjector } from '@eventpulse/fault-injector';
import { CONTENT_TYPE_CONFIG_AVRO, HEADER_EVENT_ID, HEADER_KIND, HEADER_VERSION, enqueue } from '@eventpulse/outbox';
import type { ConfigKind } from '@eventpulse/outbox';
import { limitsForEvent, loadTenantSnapshot } from '@eventpulse/tenant-config';
import { CONFIG } from '../config.js';
import type { AppConfig } from '../config.js';
import { TENANT_DB } from './reads.js';
import type { TenantDb } from '@eventpulse/shard-router';
import { AdminMetrics } from '../observability/metrics.js';
import { ConfigSerdeService } from '../tenant-config/config-serde.service.js';

export const FAULT_INJECTOR = Symbol('FAULT_INJECTOR');

export const LOCK_TENANT_SQL = 'SELECT config_version FROM tenants WHERE tenant_id = $1 FOR UPDATE';
export const BUMP_VERSION_SQL = 'UPDATE tenants SET config_version = config_version + 1 WHERE tenant_id = $1 RETURNING config_version, now() AS changed_at';

export interface ChangeEvent {
  kind: ConfigKind;
  /** rule_id / endpoint_id / API key hash; null for tenant_config and limits. */
  entityId?: string | null;
  entityVersion?: number;
  deleted?: boolean;
  /** The entity as the API returns it. NEVER a secret. */
  entity?: Record<string, unknown> | null;
}

export interface EmittedEvent {
  eventId: string;
  outboxId: string;
  /** tenants.config_version of this event. */
  version: number;
  kind: ConfigKind;
}

export interface WriteCtx {
  tx: PoolClient;
  tenantId: string;
  emit(e: ChangeEvent): Promise<EmittedEvent>;
}

@Injectable()
export class TenantWriteService {
  constructor(
    @Inject(TENANT_DB) private readonly db: TenantDb,
    @Inject(CONFIG) private readonly cfg: AppConfig,
    @Inject(FAULT_INJECTOR) private readonly faults: FaultInjector,
    private readonly serde: ConfigSerdeService,
    private readonly metrics: AdminMetrics,
  ) {}

  /** Run fn in one transaction holding the tenant's lock; returns its result and the events it emitted. */
  async run<T>(tenantId: string, fn: (ctx: WriteCtx) => Promise<T>): Promise<{ result: T; events: EmittedEvent[] }> {
    if (!this.serde.serde.ready) throw new ServiceUnavailableException('config.changed schema id not known yet (schema registry unreachable at startup?)');
    // step 6b: the tenant's shard may fence the write (a cutover freezing it: EP002, waited out; moved: EP001, the
    // placement refreshed and the whole transaction run again on the new shard). NotPlacedError -> 404, directory down -> 503
    return this.db.retryFenced(tenantId, async (pool) => {
      const c = await pool.connect();
      const events: EmittedEvent[] = [];
      let broken = false;
      try {
        await beginTx(c, { statementTimeoutMs: this.cfg.pgStatementTimeoutMs || undefined }); // S6-F3: SET LOCAL, never a session SET
        const locked = await c.query(LOCK_TENANT_SQL, [tenantId]);
        if (locked.rowCount === 0) throw new NotFoundException(`unknown tenant ${tenantId}`);
        const result = await fn({ tx: c, tenantId, emit: async (e) => this.emit(c, tenantId, e, events) });
        this.faults.hit('admin:after-update-before-commit');
        this.faults.maybeFail('admin:after-update-before-commit');
        await c.query('COMMIT');
        for (const _ of events) this.metrics.enqueued.labels(this.cfg.configTopic).inc();
        return { result, events };
      } catch (e) {
        try {
          await c.query('ROLLBACK');
        } catch {
          broken = true;
        }
        throw e;
      } finally {
        c.release(broken);
      }
    });
  }

  private async emit(tx: PoolClient, tenantId: string, e: ChangeEvent, events: EmittedEvent[]): Promise<EmittedEvent> {
    const bumped = await tx.query(BUMP_VERSION_SQL, [tenantId]);
    const version = Number(bumped.rows[0].config_version);
    const snap = await loadTenantSnapshot(tx, tenantId);
    if (!snap) throw new NotFoundException(`unknown tenant ${tenantId}`); // cannot happen: the row is locked
    const eventId = randomUUID();
    const payload = this.serde.serde.encode({
      eventId,
      tenantId,
      version,
      changedAt: bumped.rows[0].changed_at,
      config: snap.config,
      kind: e.kind,
      entityId: e.entityId ?? null,
      entityVersion: e.entityVersion ?? 0,
      deleted: e.deleted ?? false,
      entity: e.entity ?? null,
      limits: limitsForEvent(snap.limits),
      endpointIds: snap.endpointIds,
    });
    const outboxId = await enqueue(
      tx,
      {
        aggregateId: tenantId,
        topic: this.cfg.configTopic,
        key: tenantId,
        payload,
        headers: { [HEADER_EVENT_ID]: eventId, [HEADER_VERSION]: String(version), [HEADER_KIND]: e.kind, 'content-type': CONTENT_TYPE_CONFIG_AVRO },
      },
      { notify: this.cfg.outboxNotify },
    );
    const out = { eventId, outboxId, version, kind: e.kind };
    events.push(out);
    return out;
  }
}
