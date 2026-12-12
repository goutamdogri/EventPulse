// @eventpulse/alert-reads (Stage 9, S9-F7): what each of a tenant's rules is doing right now, the alert history and the
// rule list. One implementation for admin-api (S5-F7, /v1/admin/tenants/:id/alerts) and query-api (/v1/alerts,
// /v1/alerts/history, /v1/rules): both answer the same question and must not drift.
//
// Current state: the rule engine's Redis mirror alert:{tenant}:{rule_id} (fast; written by the engine after every
// commit and rebuilt when it starts), falling back to Postgres `alerts` (authoritative) per rule when the hash is
// missing or Redis is down. Readers never write the mirror: a copy written from a Postgres read could overwrite a newer
// state the engine has just mirrored. A rule that never left OK has neither: it is OK.
//
// History: alert_transitions, newest first by (window_start, rule_id, alert_id, seq), its primary key, so a keyset
// cursor is exact. The table is partitioned by window_start (S6-F1): with a range, the predicate is written plainly so
// the partitions outside it are pruned.
//
// Every read goes through the caller's TenantDb (packages/shard-router: the tenant's shard) with a route name and a
// class (docs/postgres-notes.md "Every routed read"). The types here are structural so this package needs neither pg
// nor ioredis.

export const ALERT_STATES = ['OK', 'PENDING', 'FIRING', 'RESOLVED'] as const;
export type AlertStateName = (typeof ALERT_STATES)[number];

/** The subset of packages/shard-router TenantDb used here. */
export interface TenantReader {
  read(tenantId: string, sql: string, params: unknown[], opts: { route: string; class: 'primary' | 'tolerant'; primaryOnEmpty?: boolean }): Promise<{ rows: any[]; rowCount: number | null }>;
}

/** The subset of an ioredis client used here. */
export interface RedisReader {
  pipeline(): { hgetall(key: string): unknown; exec(): Promise<[Error | null, unknown][] | null> };
}

export class UnknownTenantError extends Error {
  readonly name = 'UnknownTenantError';
}
export class InvalidAlertQueryError extends Error {
  readonly name = 'InvalidAlertQueryError';
}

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

interface RuleRow {
  rule_id: string;
  enabled: boolean;
  name: string;
  severity: string;
}

async function rulesOf(db: TenantReader, tenantId: string): Promise<RuleRow[]> {
  const t = await db.read(tenantId, 'SELECT 1 FROM tenants WHERE tenant_id = $1', [tenantId], { route: 'alerts.tenant_exists', class: 'tolerant', primaryOnEmpty: true });
  if (t.rowCount === 0) throw new UnknownTenantError(`unknown tenant ${tenantId}`);
  const r = await db.read(
    tenantId,
    `SELECT rule_id, enabled, definition->>'name' AS name, coalesce(definition->>'severity', 'warning') AS severity
       FROM rules WHERE tenant_id = $1 AND deleted_at IS NULL ORDER BY rule_id`,
    [tenantId], { route: 'alerts.rules', class: 'tolerant' });
  return r.rows as RuleRow[];
}

/** Every (not deleted) rule of the tenant with its alert state; `state` filters. */
export async function listAlerts(db: TenantReader, redis: RedisReader | null, tenantId: string, state?: string): Promise<{ counts: Record<AlertStateName, number>; alerts: AlertView[] }> {
  if (state !== undefined && !(ALERT_STATES as readonly string[]).includes(state)) throw new InvalidAlertQueryError(`state must be one of ${ALERT_STATES.join(', ')}`);
  const rules = await rulesOf(db, tenantId);
  const views = new Map<string, AlertView>();
  // 1. the engine's mirror
  let mirrored: (Record<string, string> | null)[] = rules.map(() => null);
  if (rules.length > 0 && redis) {
    try {
      const p = redis.pipeline();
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
    const rows = await db.read(tenantId, `SELECT * FROM alerts WHERE alert_key = '' AND rule_id = ANY($1)`, [missing.map((r) => r.rule_id)], { route: 'alerts.current', class: 'tolerant' });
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
  return { counts, alerts: state ? all.filter((a) => a.state === state) : all };
}

/** Position after the last row of a history page (its primary key). */
export interface HistoryPosition {
  window_start: string;
  rule_id: string;
  alert_id: string;
  seq: number;
}

export interface HistoryQuery {
  ruleId?: string;
  /** [from, to) on window_start, epoch ms; both or neither. */
  from?: number;
  to?: number;
  limit: number;
  after?: HistoryPosition;
}

export interface Transition {
  rule_id: string;
  alert_id: string;
  seq: number;
  transition: string;
  window_start: string;
  window_end: string;
  value: number | null;
  threshold: number | null;
  reason: string | null;
  created_at: string;
}

/** alert_transitions of the tenant, newest first; `next` is set when there may be more. */
export async function alertHistory(db: TenantReader, tenantId: string, q: HistoryQuery): Promise<{ transitions: Transition[]; next: HistoryPosition | null }> {
  await rulesOf(db, tenantId);
  const params: unknown[] = [tenantId];
  const where = ['tenant_id = $1'];
  const p = (v: unknown) => `$${params.push(v)}`;
  if (q.ruleId) where.push(`rule_id = ${p(q.ruleId)}`);
  if (q.from !== undefined && q.to !== undefined) where.push(`window_start >= ${p(new Date(q.from))}`, `window_start < ${p(new Date(q.to))}`);
  if (q.after) where.push(`(window_start, rule_id, alert_id, seq) < (${p(q.after.window_start)}::timestamptz, ${p(q.after.rule_id)}, ${p(q.after.alert_id)}, ${p(q.after.seq)}::int)`);
  const sql = `SELECT rule_id, alert_id, seq, transition, window_start, window_end, value, threshold, reason, created_at
                 FROM alert_transitions WHERE ${where.join(' AND ')}
                ORDER BY window_start DESC, rule_id DESC, alert_id DESC, seq DESC LIMIT ${p(q.limit + 1)}`;
  const r = await db.read(tenantId, sql, params, { route: 'alerts.transitions', class: 'tolerant' });
  const rows = r.rows.slice(0, q.limit).map((x): Transition => ({
    rule_id: x.rule_id,
    alert_id: x.alert_id,
    seq: x.seq,
    transition: x.transition,
    window_start: iso(x.window_start)!,
    window_end: iso(x.window_end)!,
    value: x.value === null ? null : Number(x.value),
    threshold: x.threshold === null ? null : Number(x.threshold),
    reason: x.reason ?? null,
    created_at: iso(x.created_at)!,
  }));
  const last = rows.at(-1);
  const next = r.rows.length > q.limit && last ? { window_start: last.window_start, rule_id: last.rule_id, alert_id: last.alert_id, seq: last.seq } : null;
  return { transitions: rows, next };
}

/** A rule as the dashboard labels it (read-only). */
export interface RuleSummary {
  rule_id: string;
  name: string;
  description: string | null;
  enabled: boolean;
  severity: string;
  event_type: string;
  metric: string;
  window: string;
  op: string;
  threshold: number | null;
  clear_value: number | null;
  for_windows: number;
  clear_windows: number;
  version: number;
  updated_at: string;
}

/** Every (not deleted) rule of the tenant: id, name, enabled, what it watches and its threshold. */
export async function listRules(db: TenantReader, tenantId: string): Promise<RuleSummary[]> {
  const r = await db.read(
    tenantId,
    `SELECT rule_id, enabled, version, definition, updated_at FROM rules WHERE tenant_id = $1 AND deleted_at IS NULL ORDER BY rule_id`,
    [tenantId], { route: 'rules.summary', class: 'tolerant' });
  return r.rows.map((x) => {
    const d = x.definition ?? {};
    const c = d.condition ?? {};
    const num = (v: unknown) => (typeof v === 'number' && Number.isFinite(v) ? v : null);
    return {
      rule_id: x.rule_id,
      name: String(d.name ?? ''),
      description: typeof d.description === 'string' ? d.description : null,
      enabled: x.enabled,
      severity: typeof d.severity === 'string' ? d.severity : 'warning',
      event_type: String(d.event_type ?? ''),
      metric: String(d.metric ?? ''),
      window: String(d.window ?? ''),
      op: String(c.op ?? ''),
      threshold: num(c.value),
      clear_value: num(c.clear_value),
      for_windows: Number(d.for_windows ?? 1),
      clear_windows: Number(d.clear_windows ?? 1),
      version: Number(x.version),
      updated_at: iso(x.updated_at)!,
    };
  });
}
