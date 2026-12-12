// Alert rules (S5-F6; evaluated by the rule engine, S5-F7): /v1/admin/tenants/:t/rules.
//
//   POST          create (parseRule from packages/rules; 409 at max_rules; the endpoint must be the tenant's, live, enabled)
//   GET           list (?enabled=true|false), GET :id one
//   PUT :id       replace the definition (and optionally `enabled`); If-Match = rule version
//   PATCH :id     { enabled } only: switch a rule on or off without resending it
//   DELETE :id    soft delete
//
// Every write: TenantWriteService (tenant lock, the row, a config.changed with kind rule and the rule as the API
// returns it; a delete carries deleted=true and no entity). The tenant lock also makes the max_rules count exact:
// two concurrent creates of one tenant cannot both see room for one more.
import { TENANT_DB, adminRead } from '../common/reads.js';
import type { TenantDb } from '@eventpulse/shard-router';
import { ConflictException, Inject, Injectable, NotFoundException, PreconditionFailedException } from '@nestjs/common';
import type { Pool, PoolClient } from 'pg';
import { RULE_ID_RE, newRuleId, parseRule } from '@eventpulse/rules';
import type { RuleDefinition } from '@eventpulse/rules';
import { effectiveLimits } from '@eventpulse/tenant-config';
import { TOPIC_ALERTS_CHANGED } from '@eventpulse/kafka-config';
import { enqueue } from '@eventpulse/outbox';
import { invalid, isPlainObject } from '../common/http.js';
import { TenantWriteService } from '../common/tenant-write.service.js';
import { ifMatchOk } from '../tenant-config/if-match.js';
import type { IfMatch } from '../tenant-config/if-match.js';
import { meta } from '../endpoints/endpoints.service.js';
import type { WriteMeta } from '../endpoints/endpoints.service.js';
import { RULE_COLS, ruleView } from './rule-view.js';
import type { RuleView } from './rule-view.js';

/** Body -> definition + enabled. `enabled` is not part of the definition; it is stripped before parseRule. */
function parseBody(body: unknown): { def: RuleDefinition; enabled: boolean | undefined } {
  if (!isPlainObject(body)) throw invalid([{ path: '', message: 'must be a JSON object' }]);
  const { enabled, ...rest } = body;
  if (enabled !== undefined && typeof enabled !== 'boolean') throw invalid([{ path: 'enabled', message: 'must be a boolean' }]);
  const p = parseRule(rest);
  if (!p.ok) throw invalid(p.errors);
  return { def: p.rule, enabled: enabled as boolean | undefined };
}

@Injectable()
export class RulesService {
  constructor(
    @Inject(TENANT_DB) private readonly db: TenantDb,
    private readonly writer: TenantWriteService,
  ) {}

  private async tenantExists(tenantId: string) {
    const t = await this.db.read(tenantId, 'SELECT 1 FROM tenants WHERE tenant_id = $1', [tenantId], { route: 'rules.tenant_exists', class: adminRead(), primaryOnEmpty: true });
    if (t.rowCount === 0) throw new NotFoundException(`unknown tenant ${tenantId}`);
  }

  async list(tenantId: string, enabled: boolean | undefined): Promise<{ tenant_id: string; rules: RuleView[] }> {
    await this.tenantExists(tenantId);
    const r = await this.db.read(
      tenantId,
      `SELECT ${RULE_COLS} FROM rules WHERE tenant_id = $1 AND deleted_at IS NULL AND ($2::boolean IS NULL OR enabled = $2) ORDER BY rule_id`,
      [tenantId, enabled ?? null], { route: 'rules.list', class: adminRead() });
    return { tenant_id: tenantId, rules: r.rows.map(ruleView) };
  }

  async get(tenantId: string, id: string): Promise<RuleView> {
    await this.tenantExists(tenantId);
    const r = RULE_ID_RE.test(id) ? await this.db.read(tenantId, `SELECT ${RULE_COLS} FROM rules WHERE tenant_id = $1 AND rule_id = $2 AND deleted_at IS NULL`, [tenantId, id], { route: 'rules.get', class: adminRead() }) : { rows: [] };
    if (!r.rows[0]) throw new NotFoundException(`unknown rule ${id}`);
    return ruleView(r.rows[0]);
  }

  async create(tenantId: string, body: unknown): Promise<RuleView & WriteMeta> {
    const { def, enabled } = parseBody(body);
    const { result, events } = await this.writer.run(tenantId, async ({ tx, emit }) => {
      const lim = await tx.query('SELECT * FROM tenant_limits WHERE tenant_id = $1', [tenantId]);
      const max = effectiveLimits(lim.rows[0]).max_rules;
      const n = await tx.query('SELECT count(*)::int AS n FROM rules WHERE tenant_id = $1 AND deleted_at IS NULL', [tenantId]);
      if (n.rows[0].n >= max) throw new ConflictException({ message: `tenant ${tenantId} already has ${n.rows[0].n} rules (max_rules ${max})`, max_rules: max });
      await this.checkEndpoint(tx, tenantId, def.action.endpoint_id);
      const r = await tx.query(`INSERT INTO rules (rule_id, tenant_id, endpoint_id, definition, enabled) VALUES ($1, $2, $3, $4, $5) RETURNING ${RULE_COLS}`, [
        newRuleId(),
        tenantId,
        def.action.endpoint_id,
        JSON.stringify(def),
        enabled ?? true,
      ]);
      const v = ruleView(r.rows[0]);
      await emit({ kind: 'rule', entityId: v.rule_id, entityVersion: v.version, entity: { ...v } });
      return v;
    });
    return { ...result, ...meta(events[0]) };
  }

  async replace(tenantId: string, id: string, body: unknown, ifMatch: IfMatch): Promise<RuleView & WriteMeta> {
    const { def, enabled } = parseBody(body);
    const { result, events } = await this.writer.run(tenantId, async ({ tx, emit }) => {
      await this.current(tx, tenantId, id, ifMatch);
      await this.checkEndpoint(tx, tenantId, def.action.endpoint_id);
      const r = await tx.query(
        `UPDATE rules SET definition = $3, endpoint_id = $4, enabled = coalesce($5, enabled), version = version + 1, updated_at = now()
         WHERE tenant_id = $1 AND rule_id = $2 RETURNING ${RULE_COLS}`,
        [tenantId, id, JSON.stringify(def), def.action.endpoint_id, enabled ?? null],
      );
      const v = ruleView(r.rows[0]);
      await emit({ kind: 'rule', entityId: v.rule_id, entityVersion: v.version, entity: { ...v } });
      return v;
    });
    return { ...result, ...meta(events[0]) };
  }

  async patch(tenantId: string, id: string, body: unknown, ifMatch: IfMatch): Promise<RuleView & WriteMeta> {
    if (!isPlainObject(body)) throw invalid([{ path: '', message: 'must be a JSON object' }]);
    const extra = Object.keys(body).filter((k) => k !== 'enabled');
    if (extra.length) throw invalid(extra.map((k) => ({ path: k, message: 'PATCH accepts only enabled; use PUT to change the definition' })));
    if (typeof body.enabled !== 'boolean') throw invalid([{ path: 'enabled', message: 'required, a boolean' }]);
    const enabled = body.enabled;
    const { result, events } = await this.writer.run(tenantId, async ({ tx, emit }) => {
      await this.current(tx, tenantId, id, ifMatch);
      if (enabled) {
        // Re-enabling a rule whose endpoint was disabled or deleted in the meantime would make a rule that can never deliver.
        const ep = await tx.query('SELECT endpoint_id FROM rules WHERE rule_id = $1', [id]);
        await this.checkEndpoint(tx, tenantId, ep.rows[0].endpoint_id as string);
      }
      const r = await tx.query(`UPDATE rules SET enabled = $3, version = version + 1, updated_at = now() WHERE tenant_id = $1 AND rule_id = $2 RETURNING ${RULE_COLS}`, [tenantId, id, enabled]);
      const v = ruleView(r.rows[0]);
      await emit({ kind: 'rule', entityId: v.rule_id, entityVersion: v.version, entity: { ...v } });
      return v;
    });
    return { ...result, ...meta(events[0]) };
  }

  async remove(tenantId: string, id: string, ifMatch: IfMatch): Promise<{ rule_id: string; deleted: true } & WriteMeta> {
    const { events } = await this.writer.run(tenantId, async ({ tx, emit }) => {
      const cur = await this.current(tx, tenantId, id, ifMatch);
      await tx.query('UPDATE rules SET deleted_at = now(), enabled = false, version = version + 1, updated_at = now() WHERE rule_id = $1', [id]);
      await emit({ kind: 'rule', entityId: id, entityVersion: cur + 1, deleted: true });
      // Stage 9 (S9-F7): the rule leaves the compacted alerts.changed topic (the gateway's alerts channel): a tombstone
      // under its key, in this transaction. The rule engine writes one more after the rule's last transition (it
      // reacts later, to config.changed), so a rule_disabled RESOLVED never outlives the delete.
      await enqueue(tx, { aggregateId: tenantId, topic: TOPIC_ALERTS_CHANGED, key: `${tenantId}|${id}`, payload: null, headers: { kind: 'alert_tombstone', rule_id: id } });
    });
    return { rule_id: id, deleted: true, ...meta(events[0]) };
  }

  /** Lock the rule row, 404 if absent, 412 on an If-Match mismatch; returns its version. */
  private async current(tx: PoolClient, tenantId: string, id: string, ifMatch: IfMatch): Promise<number> {
    const r = RULE_ID_RE.test(id) ? await tx.query('SELECT version FROM rules WHERE tenant_id = $1 AND rule_id = $2 AND deleted_at IS NULL FOR UPDATE', [tenantId, id]) : { rows: [] };
    if (!r.rows[0]) throw new NotFoundException(`unknown rule ${id}`);
    const current = Number(r.rows[0].version);
    if (!ifMatchOk(ifMatch, current)) throw new PreconditionFailedException({ message: `If-Match does not match the current version ${current}`, current_version: current });
    return current;
  }

  /** The action's endpoint must be this tenant's, not deleted, and enabled (400 at action.endpoint_id otherwise). */
  private async checkEndpoint(tx: PoolClient, tenantId: string, endpointId: string) {
    const r = await tx.query('SELECT enabled FROM webhook_endpoints WHERE tenant_id = $1 AND endpoint_id = $2 AND deleted_at IS NULL', [tenantId, endpointId]);
    if (!r.rows[0]) throw invalid([{ path: 'action.endpoint_id', message: `no endpoint ${endpointId} for tenant ${tenantId}` }]);
    if (!r.rows[0].enabled) throw invalid([{ path: 'action.endpoint_id', message: `endpoint ${endpointId} is disabled` }]);
  }
}
