// S5-F7 (step 8b): the rule engine's Postgres side: rules (read), alerts + alert_transitions (the authoritative state
// and history, written in one transaction per tick), rule_engine_offsets, and the leader lock.
import pg from 'pg';
import { parseRule } from '@eventpulse/rules';
import type { AlertState } from '@eventpulse/rules';
import type { LoadedRule, StateWrite, TenantTransition } from './evaluator.js';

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
   * One transaction: the transitions (a replayed one is a no-op: primary key) and the state rows, each update
   * optimistic on the row as we last persisted it. Returns the transitions that were new (inserted).
   */
  async persist(transitions: TenantTransition[], writes: StateWrite[]): Promise<TenantTransition[]> {
    if (transitions.length === 0 && writes.length === 0) return [];
    const c = await this.pool.connect();
    try {
      await c.query('BEGIN');
      const inserted: TenantTransition[] = [];
      for (const t of transitions) {
        const r = await c.query(
          `INSERT INTO alert_transitions (rule_id, alert_id, seq, transition, tenant_id, window_start, window_end, value, threshold, reason)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) ON CONFLICT DO NOTHING`,
          [t.rule_id, t.alert_id, t.seq, t.transition, t.tenant_id, new Date(t.window_start), new Date(t.window_end), t.value, t.threshold, t.changeReason ?? t.reason ?? null],
        );
        if ((r.rowCount ?? 0) > 0) inserted.push(t);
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
      await c.query('COMMIT');
      return inserted;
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
    const parts = [...offsets.keys()];
    await this.pool.query(
      `INSERT INTO rule_engine_offsets (topic, partition, next_offset)
       SELECT $1, p, o FROM unnest($2::int[], $3::bigint[]) AS t(p, o)
       ON CONFLICT (topic, partition) DO UPDATE SET next_offset = EXCLUDED.next_offset, updated_at = now()`,
      [this.topic, parts, parts.map((p) => String(offsets.get(p)))],
    );
  }
}

/** The single active engine: a session-level advisory lock on a dedicated connection. Losing it = exit. */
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
