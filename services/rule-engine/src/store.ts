// S5-F7 (step 8b): the rule engine's Postgres side: rules (read), alerts + alert_transitions (the authoritative state
// and history, written in one transaction per tick), rule_engine_offsets, and the leader lock.
import pg from 'pg';
import { parseRule } from '@eventpulse/rules';
import type { AlertState } from '@eventpulse/rules';
import { enqueue } from '@eventpulse/outbox';
import { stormKey } from './actions.js';
import type { ActionRecord, PlannedAction } from './actions.js';
import type { LoadedRule, StateWrite, TenantTransition } from './evaluator.js';

/** How actions leave the transaction (S5-F8): an outbox row for the actions topic, keyed by endpoint. */
export interface ActionOutbox {
  topic: string;
  encode(a: ActionRecord): Buffer;
  /** Stage 9 (S9-F7): every NEW transition as an alerts.changed outbox row (key tenant|rule_id). */
  alerts?: { topic: string; encode(a: AlertChangedRecord): Buffer };
}

/** alerts.changed-value (schemas/alerts/v1.avsc). */
export interface AlertChangedRecord {
  tenant_id: string;
  rule_id: string;
  rule_name: string;
  rule_version: number;
  alert_id: string;
  seq: number;
  transition: string;
  state: string;
  window_start: number;
  window_end: number;
  value: number | null;
  threshold: number | null;
  reason: string | null;
  severity: string;
  occurred_at: number;
}

/** The alert state a transition leaves the rule in. */
export const STATE_AFTER: Record<string, string> = { PENDING: 'PENDING', PENDING_CANCELLED: 'OK', FIRING: 'FIRING', RESOLVED: 'RESOLVED' };

export const alertKey = (tenantId: string, ruleId: string) => `${tenantId}|${ruleId}`;

export function alertChanged(t: TenantTransition, now: number): AlertChangedRecord {
  return {
    tenant_id: t.tenant_id, rule_id: t.rule_id, rule_name: t.rule_name ?? '', rule_version: t.rule_version, alert_id: t.alert_id, seq: t.seq, transition: t.transition,
    state: STATE_AFTER[t.transition] ?? t.transition, window_start: t.window_start, window_end: t.window_end, value: t.value, threshold: t.threshold,
    reason: t.changeReason ?? t.reason ?? null, severity: t.severity, occurred_at: now,
  };
}

export interface PersistResult {
  /** Transitions that were new rows (a replayed one is a no-op). */
  transitions: TenantTransition[];
  /** Action rows written in this transaction, by status; storm summaries counted apart. */
  actions: { pending: ActionRecord[]; suppressed: ActionRecord[]; storm: ActionRecord[] };
}

/** An alerts row changed under us (another writer, or our in-memory copy is stale): reload and redo. */
export class StateConflictError extends Error {
  readonly name = 'StateConflictError';
}

const ts = (ms: number | null) => (ms === null ? null : new Date(ms));
const ms = (d: Date | null) => (d === null ? null : d.getTime());

export function rowToState(r: any): AlertState {
  return {
    state: r.state,
    breachStreak: Number(r.breach_streak),
    clearStreak: Number(r.clear_streak),
    lastWindowStart: ms(r.last_window_start),
    prevValue: r.prev_value === null ? null : Number(r.prev_value),
    alertId: r.alert_id,
    seq: Number(r.transition_seq),
    cooldownUntil: ms(r.cooldown_until),
    lastFiredAt: ms(r.last_fired_at),
  };
}

export interface RuleRow {
  rule_id: string;
  tenant_id: string;
  version: number;
  enabled: boolean;
  deleted: boolean;
  /** null: the stored definition does not parse any more (logged, treated as disabled) */
  rule: LoadedRule | null;
}

function toRuleRow(r: any, onBad: (id: string, why: string) => void): RuleRow {
  const p = parseRule(r.definition);
  if (!p.ok) onBad(r.rule_id, p.errors.map((e) => `${e.path}: ${e.message}`).join('; '));
  return {
    rule_id: r.rule_id,
    tenant_id: r.tenant_id,
    version: Number(r.version),
    enabled: r.enabled,
    deleted: r.deleted_at !== null,
    rule: p.ok ? { rule_id: r.rule_id, tenant_id: r.tenant_id, version: Number(r.version), def: p.rule } : null,
  };
}

export class RuleStore {
  constructor(
    readonly pool: pg.Pool,
    readonly topic: string,
    private readonly onBadRule: (id: string, why: string) => void = () => undefined,
  ) {}

  /** Enabled, not deleted rules. `tenants` (tests): only these tenants' rules. */
  async loadRules(tenants?: string[]): Promise<RuleRow[]> {
    const r = await this.pool.query(
      `SELECT rule_id, tenant_id, definition, enabled, version, deleted_at FROM rules
        WHERE enabled AND deleted_at IS NULL AND ($1::text[] IS NULL OR tenant_id = ANY($1))`,
      [tenants && tenants.length > 0 ? tenants : null],
    );
    return r.rows.map((x) => toRuleRow(x, this.onBadRule));
  }

  async loadRule(ruleId: string): Promise<RuleRow | null> {
    const r = await this.pool.query('SELECT rule_id, tenant_id, definition, enabled, version, deleted_at FROM rules WHERE rule_id = $1', [ruleId]);
    return r.rows[0] ? toRuleRow(r.rows[0], this.onBadRule) : null;
  }

  async loadStates(ruleIds?: string[]): Promise<Map<string, AlertState>> {
    const r = await this.pool.query(`SELECT * FROM alerts WHERE alert_key = '' AND ($1::text[] IS NULL OR rule_id = ANY($1))`, [ruleIds ?? null]);
    return new Map(r.rows.map((x) => [x.rule_id as string, rowToState(x)]));
  }

  /**
   * One transaction: the transitions (a replayed one is a no-op: primary key), the state rows (each update optimistic
   * on the row as we last persisted it) and, S5-F8, the actions of the NEW transitions with their outbox rows:
   *
   *   INSERT alert_transitions ... ON CONFLICT DO NOTHING        -> only a new transition makes an action
   *   INSERT actions ... ON CONFLICT (idempotency_key) DO NOTHING -> one logical action per transition
   *   if inserted and pending: enqueue(tx, actions.pending, key = endpoint_id)
   *   Stage 9: every inserted transition -> enqueue(tx, alerts.changed, key = tenant|rule_id), in order; a deleted
   *            rule's (ruleDeleted) last one is followed by a tombstone (null payload) under the same key
   *   offsets (S6-F5 step 5c): rule_engine_offsets of this database, IN this transaction
   *   beforeCommit()                                             -> crash point rule-engine:after-tx-before-commit
   */
  async persist(transitions: TenantTransition[], writes: StateWrite[], actions: PlannedAction[] = [], out?: ActionOutbox, beforeCommit?: () => void, offsets?: Map<number, bigint>): Promise<PersistResult> {
    const result: PersistResult = { transitions: [], actions: { pending: [], suppressed: [], storm: [] } };
    if (transitions.length === 0 && writes.length === 0 && (!offsets || offsets.size === 0)) return result;
    const c = await this.pool.connect();
    try {
      await c.query('BEGIN');
      const inserted: TenantTransition[] = result.transitions;
      for (const t of transitions) {
        const r = await c.query(
          `INSERT INTO alert_transitions (rule_id, alert_id, seq, transition, tenant_id, window_start, window_end, value, threshold, reason)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) ON CONFLICT DO NOTHING`,
          [t.rule_id, t.alert_id, t.seq, t.transition, t.tenant_id, new Date(t.window_start), new Date(t.window_end), t.value, t.threshold, t.changeReason ?? t.reason ?? null],
        );
        if ((r.rowCount ?? 0) > 0) inserted.push(t);
      }
      // Stage 9 (S9-F7): only rows really inserted: a replayed transition writes nothing, so the topic has exactly one
      // record per committed transition (and none without its row: same transaction).
      const al = out?.alerts;
      if (al && inserted.length > 0) {
        const now = Date.now();
        const deleted = new Set<string>();
        for (const t of inserted) {
          const key = alertKey(t.tenant_id, t.rule_id);
          await enqueue(c, { aggregateId: t.tenant_id, topic: al.topic, key, payload: al.encode(alertChanged(t, now)), headers: { kind: 'alert_changed', transition: t.transition, rule_id: t.rule_id, alert_id: t.alert_id, seq: String(t.seq) } });
          if (t.ruleDeleted) deleted.add(key);
        }
        for (const key of deleted) {
          const [tenant, rule] = [key.slice(0, key.lastIndexOf('|')), key.slice(key.lastIndexOf('|') + 1)];
          await enqueue(c, { aggregateId: tenant, topic: al.topic, key, payload: null, headers: { kind: 'alert_tombstone', rule_id: rule } });
        }
      }
      for (const w of writes) {
        const s = w.state;
        const vals = [w.rule_id, w.tenant_id, s.state, s.alertId, s.breachStreak, s.clearStreak, s.prevValue, ts(s.lastWindowStart), ts(s.cooldownUntil), ts(s.lastFiredAt), s.seq, w.rule_version];
        if (w.expected === null) {
          const r = await c.query(
            `INSERT INTO alerts (rule_id, tenant_id, alert_key, state, alert_id, breach_streak, clear_streak, prev_value, last_window_start, cooldown_until, last_fired_at, transition_seq, rule_version)
             VALUES ($1, $2, '', $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) ON CONFLICT DO NOTHING`,
            vals,
          );
          if (r.rowCount === 0) throw new StateConflictError(`alerts row of ${w.rule_id} exists already`);
        } else {
          const r = await c.query(
            `UPDATE alerts SET tenant_id = $2, state = $3, alert_id = $4, breach_streak = $5, clear_streak = $6, prev_value = $7,
                    last_window_start = $8, cooldown_until = $9, last_fired_at = $10, transition_seq = $11, rule_version = $12, updated_at = now()
              WHERE rule_id = $1 AND alert_key = '' AND transition_seq = $13 AND last_window_start IS NOT DISTINCT FROM $14`,
            [...vals, w.expected.seq, ts(w.expected.lastWindowStart)],
          );
          if (r.rowCount === 0) throw new StateConflictError(`alerts row of ${w.rule_id} changed under us`);
        }
      }
      if (actions.length > 0) {
        if (!out) throw new Error('actions to write but no action outbox configured');
        const fresh = new Set(inserted);
        const suppressedMinutes = new Set<string>(); // storm keys with at least one newly written suppressed action
        const write = async (a: PlannedAction): Promise<boolean> => {
          const r = a.record;
          const ins = await c.query(
            `INSERT INTO actions (action_id, idempotency_key, kind, tenant_id, rule_id, alert_id, transition, endpoint_id, payload, status)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) ON CONFLICT (idempotency_key) DO NOTHING RETURNING action_id`,
            [r.action_id, r.idempotency_key, r.kind, r.tenant_id, r.rule_id, r.alert_id, r.transition, r.endpoint_id, JSON.stringify(r), a.status],
          );
          if ((ins.rowCount ?? 0) === 0) return false;
          if (a.status === 'pending') {
            await enqueue(c, { aggregateId: r.tenant_id, topic: out.topic, key: r.endpoint_id, payload: out.encode(r), headers: { kind: 'action', action_kind: r.kind, transition: r.transition, action_id: r.action_id } });
          }
          return true;
        };
        for (const a of actions) {
          if (!a.transition || !fresh.has(a.transition)) continue; // storm summaries below; replayed transitions: nothing
          if (!(await write(a))) continue;
          if (a.status === 'pending') result.actions.pending.push(a.record);
          else {
            result.actions.suppressed.push(a.record);
            suppressedMinutes.add(stormKey(a.record.tenant_id, a.record.window.end));
          }
        }
        for (const a of actions) {
          if (a.transition || !suppressedMinutes.has(a.record.idempotency_key)) continue;
          if (await write(a)) result.actions.storm.push(a.record);
        }
      }
      if (offsets && offsets.size > 0) await c.query(SAVE_OFFSETS_SQL, offsetParams(this.topic, offsets));
      if (transitions.length > 0 || writes.length > 0) beforeCommit?.();
      await c.query('COMMIT');
      return result;
    } catch (e) {
      await c.query('ROLLBACK').catch(() => undefined);
      throw e;
    } finally {
      c.release();
    }
  }

  async loadOffsets(): Promise<Map<number, string>> {
    const r = await this.pool.query('SELECT partition, next_offset FROM rule_engine_offsets WHERE topic = $1', [this.topic]);
    return new Map(r.rows.map((x) => [Number(x.partition), String(x.next_offset)]));
  }

  async saveOffsets(offsets: Map<number, bigint>): Promise<void> {
    if (offsets.size === 0) return;
    await this.pool.query(SAVE_OFFSETS_SQL, offsetParams(this.topic, offsets));
  }
}

const SAVE_OFFSETS_SQL = `INSERT INTO rule_engine_offsets (topic, partition, next_offset)
       SELECT $1, p, o FROM unnest($2::int[], $3::bigint[]) AS t(p, o)
       ON CONFLICT (topic, partition) DO UPDATE SET next_offset = EXCLUDED.next_offset, updated_at = now()`;
const offsetParams = (topic: string, offsets: Map<number, bigint>) => {
  const parts = [...offsets.keys()];
  return [topic, parts, parts.map((p) => String(offsets.get(p)))];
};

/** What the engine needs from its store: one database (RuleStore) or the shards (ShardedRuleStore). */
export interface EngineStore {
  loadRules(tenants?: string[]): Promise<RuleRow[]>;
  loadRule(ruleId: string): Promise<RuleRow | null>;
  loadStates(ruleIds?: string[]): Promise<Map<string, AlertState>>;
  persist(transitions: TenantTransition[], writes: StateWrite[], actions?: PlannedAction[], out?: ActionOutbox, beforeCommit?: () => void, offsets?: Map<number, bigint>): Promise<PersistResult>;
  /** Where to resume each partition (sharded: the minimum over the shards). */
  loadOffsets(): Promise<Map<number, string>>;
  saveOffsets(offsets: Map<number, bigint>): Promise<void>;
}

/**
 * The single active engine: a session-level advisory lock on a dedicated connection. Losing it = exit.
 * S6-F3: databaseUrl must give a SESSION (PgBouncer <db>_session, or Postgres directly): under transaction pooling the
 * lock would be taken on a shared server connection and outlive (or never belong to) this client.
 */
export class LeaderLock {
  private client: pg.Client | null = null;
  leader = false;

  constructor(
    private readonly databaseUrl: string,
    readonly lockName: string,
    private readonly onLost: (why: string) => void,
  ) {}

  /** Try once; true = we are the leader now. */
  async tryAcquire(): Promise<boolean> {
    if (this.leader) return true;
    if (!this.client) {
      const c = new pg.Client({ connectionString: this.databaseUrl, application_name: 'rule-engine-leader' });
      c.on('error', (e) => this.lost(`leader connection error: ${e.message}`));
      c.on('end', () => this.lost('leader connection closed'));
      await c.connect();
      this.client = c;
    }
    const r = await this.client.query('SELECT pg_try_advisory_lock(hashtext($1)) AS ok', [this.lockName]);
    this.leader = r.rows[0].ok === true;
    return this.leader;
  }

  private lost(why: string) {
    const was = this.leader;
    this.leader = false;
    this.client = null;
    if (was) this.onLost(why);
  }

  async release(): Promise<void> {
    const c = this.client;
    this.client = null;
    this.leader = false;
    if (!c) return;
    c.removeAllListeners('end');
    await c.query('SELECT pg_advisory_unlock_all()').catch(() => undefined);
    await c.end().catch(() => undefined);
  }
}
