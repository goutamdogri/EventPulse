// S5-F7 (step 8b): what each of a tenant's rules is doing right now, and the alert history.
//
// Current state: the rule engine's Redis mirror alert:{tenant}:{rule_id} (fast; written by the engine after every
// commit and rebuilt when it starts), falling back to Postgres `alerts` (authoritative) per rule when the hash is
// missing or Redis is down. admin-api never writes the mirror: a copy written from a Postgres read could overwrite
// a newer state the engine has just mirrored. A rule that never left OK has neither: it is OK.
import { TENANT_DB } from '../common/reads.js';
import type { TenantDb } from '@eventpulse/shard-router';
import { BadRequestException, Inject, Injectable, NotFoundException } from '@nestjs/common';
import type { Redis } from 'ioredis';
import { USAGE_REDIS } from '../usage/usage.service.js';

export const ALERT_STATES = ['OK', 'PENDING', 'FIRING', 'RESOLVED'] as const;
export type AlertStateName = (typeof ALERT_STATES)[number];

export interface AlertView {
  rule_id: string;
  name: string;
  severity: string;
  enabled: boolean;
  state: AlertStateName;
  alert_id: string | null;
  transition_seq: number;
  breach_streak: number;
  clear_streak: number;
  last_window_start: string | null;
  cooldown_until: string | null;
  /** where the state came from: redis (the engine's mirror), postgres (fallback), none (never left OK) */
  source: 'redis' | 'postgres' | 'none';
}

const iso = (v: unknown) => (v === null || v === undefined || v === '' ? null : new Date(typeof v === 'string' && /^\d+$/.test(v) ? Number(v) : (v as string)).toISOString());

@Injectable()
export class AlertsService {
  constructor(
    @Inject(TENANT_DB) private readonly db: TenantDb,
    @Inject(USAGE_REDIS) private readonly redis: Redis,
  ) {}

  private async rules(tenantId: string) {
    const t = await this.db.read(tenantId, 'SELECT 1 FROM tenants WHERE tenant_id = $1', [tenantId], { route: 'alerts.tenant_exists', class: 'tolerant', primaryOnEmpty: true });
    if (t.rowCount === 0) throw new NotFoundException(`unknown tenant ${tenantId}`);
    const r = await this.db.read(
      tenantId,
      `SELECT rule_id, enabled, definition->>'name' AS name, coalesce(definition->>'severity', 'warning') AS severity
         FROM rules WHERE tenant_id = $1 AND deleted_at IS NULL ORDER BY rule_id`,
      [tenantId], { route: 'alerts.rules', class: 'tolerant' });
    return r.rows as { rule_id: string; enabled: boolean; name: string; severity: string }[];
  }

  /** Every (not deleted) rule of the tenant with its alert state; `state` filters. */
  async list(tenantId: string, state?: string): Promise<{ tenant: string; counts: Record<AlertStateName, number>; alerts: AlertView[] }> {
    if (state !== undefined && !(ALERT_STATES as readonly string[]).includes(state)) throw new BadRequestException(`state must be one of ${ALERT_STATES.join(', ')}`);
    const rules = await this.rules(tenantId);
    const views = new Map<string, AlertView>();
    // 1. the engine's mirror
    let mirrored: (Record<string, string> | null)[] = rules.map(() => null);
    if (rules.length > 0) {
      try {
        const p = this.redis.pipeline();
        for (const r of rules) p.hgetall(`alert:{${tenantId}}:${r.rule_id}`);
        mirrored = ((await p.exec()) ?? []).map(([err, h]) => (err || !h || Object.keys(h as object).length === 0 ? null : (h as Record<string, string>)));
      } catch {
        /* Redis down: Postgres for all */
      }
    }
    rules.forEach((r, i) => {
      const h = mirrored[i];
      if (h) views.set(r.rule_id, { rule_id: r.rule_id, name: r.name, severity: r.severity, enabled: r.enabled, state: h.state as AlertStateName, alert_id: h.alert_id || null, transition_seq: Number(h.seq ?? 0), breach_streak: Number(h.breach_streak ?? 0), clear_streak: Number(h.clear_streak ?? 0), last_window_start: iso(h.last_window_start), cooldown_until: iso(h.cooldown_until), source: 'redis' });
    });
    // 2. Postgres for the rest
    const missing = rules.filter((r) => !views.has(r.rule_id));
    if (missing.length > 0) {
      const rows = await this.db.read(tenantId, `SELECT * FROM alerts WHERE alert_key = '' AND rule_id = ANY($1)`, [missing.map((r) => r.rule_id)], { route: 'alerts.current', class: 'tolerant' });
      const byId = new Map(rows.rows.map((x) => [x.rule_id as string, x]));
      for (const r of missing) {
        const a = byId.get(r.rule_id);
        views.set(r.rule_id, a
          ? { rule_id: r.rule_id, name: r.name, severity: r.severity, enabled: r.enabled, state: a.state, alert_id: a.alert_id, transition_seq: a.transition_seq, breach_streak: a.breach_streak, clear_streak: a.clear_streak, last_window_start: iso(a.last_window_start), cooldown_until: iso(a.cooldown_until), source: 'postgres' }
          : { rule_id: r.rule_id, name: r.name, severity: r.severity, enabled: r.enabled, state: 'OK', alert_id: null, transition_seq: 0, breach_streak: 0, clear_streak: 0, last_window_start: null, cooldown_until: null, source: 'none' });
      }
    }
    const all = rules.map((r) => views.get(r.rule_id)!);
    const counts = Object.fromEntries(ALERT_STATES.map((s) => [s, all.filter((a) => a.state === s).length])) as Record<AlertStateName, number>;
    return { tenant: tenantId, counts, alerts: state ? all.filter((a) => a.state === state) : all };
  }

  /** alert_transitions of the tenant, newest first; optionally one rule. */
  async history(tenantId: string, ruleId: string | undefined, limit: number) {
    await this.rules(tenantId);
    const r = await this.db.read(
      tenantId,
      `SELECT rule_id, alert_id, seq, transition, window_start, window_end, value, threshold, reason, created_at
         FROM alert_transitions WHERE tenant_id = $1 AND ($2::text IS NULL OR rule_id = $2)
        ORDER BY window_start DESC, seq DESC LIMIT $3`,
      [tenantId, ruleId ?? null, limit], { route: 'alerts.transitions', class: 'tolerant' });
    return { tenant: tenantId, transitions: r.rows.map((x) => ({ ...x, value: x.value === null ? null : Number(x.value), threshold: x.threshold === null ? null : Number(x.threshold) })) };
  }
}
