// S5-F7 (step 8b): the rule engine's Postgres side: rules (read), alerts + alert_transitions (the authoritative state
// and history, written in one transaction per tick), rule_engine_offsets, and (Stage 7 step 6c) the partition claims
// that fence a zombie owner (rule_engine_owners, db/shard-migrations/0007). The global leader lock is gone.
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

/**
 * Step 6c: a partition this instance wrote for is claimed by another owner now (a rebalance moved it while this
 * process was paused or slow): the transaction was rolled back; the caller drops those partitions.
 */
export class FencedError extends Error {
  readonly name = 'FencedError';
  constructor(readonly partitions: number[]) {
    super(`fenced: partition(s) ${partitions.join(', ')} claimed by another owner`);
  }
}

/** partition -> the claim token this instance holds for it (step 6c): `<owner id>#<random>`, new on every claim. */
export type Fence = Map<number, string>;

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
    /** step 6c: idle_in_transaction_session_timeout of the write transactions (0 = off) */
    private readonly txIdleTimeoutMs = 0,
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
  async persist(transitions: TenantTransition[], writes: StateWrite[], actions: PlannedAction[] = [], out?: ActionOutbox, beforeCommit?: () => void, offsets?: Map<number, bigint>, fence?: Fence, evalWm?: number | null): Promise<PersistResult> {
    const result: PersistResult = { transitions: [], actions: { pending: [], suppressed: [], storm: [] } };
    if (transitions.length === 0 && writes.length === 0 && (!offsets || offsets.size === 0)) return result;
    const c = await this.pool.connect();
    try {
      await c.query('BEGIN');
      if (this.txIdleTimeoutMs > 0) await c.query(`SET LOCAL idle_in_transaction_session_timeout = ${Math.floor(this.txIdleTimeoutMs)}`);
      if (fence && fence.size > 0) await this.checkFence(c, fence);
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
      if (offsets && offsets.size > 0) await c.query(SAVE_OFFSETS_SQL, offsetParams(this.topic, offsets, evalWm));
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

  /**
   * Step 6c, first statement of every write transaction: the claim rows of the partitions written for, FOR SHARE (a
   * claim waits for this transaction, and this one for a claim in flight). Another token on a row -> FencedError. A
   * missing row (a shard added after the claim) is claimed with our token here.
   */
  private async checkFence(c: pg.PoolClient, fence: Fence): Promise<void> {
    const parts = [...fence.keys()];
    const read = async () => new Map((await c.query(CLAIMS_SQL, [this.topic, parts])).rows.map((r) => [Number(r.partition), String(r.claim_token)]));
    let held = await read();
    const missing = parts.filter((p) => !held.has(p));
    if (missing.length > 0) {
      await c.query(CLAIM_IF_MISSING_SQL, [this.topic, missing, missing.map((p) => fence.get(p)!)]);
      held = await read();
    }
    const fenced = parts.filter((p) => held.get(p) !== fence.get(p));
    if (fenced.length > 0) throw new FencedError(fenced);
  }

  /**
   * Step 6c: claim partitions for this owner (on assignment): a new token, generation + 1. Atomic per row; returns the
   * generation reached per partition.
   */
  async claim(partitions: number[], ownerId: string, token: string): Promise<Map<number, number>> {
    if (partitions.length === 0) return new Map();
    const r = await this.pool.query(
      `INSERT INTO rule_engine_owners (topic, partition, owner_id, claim_token, generation)
       SELECT $1, p, $3, $4, 1 FROM unnest($2::int[]) AS t(p)
       ON CONFLICT (topic, partition) DO UPDATE
         SET owner_id = EXCLUDED.owner_id, claim_token = EXCLUDED.claim_token, generation = rule_engine_owners.generation + 1, claimed_at = now()
       RETURNING partition, generation`,
      [this.topic, partitions, ownerId, token],
    );
    return new Map(r.rows.map((x) => [Number(x.partition), Number(x.generation)]));
  }

  /** The claims of this topic (debug / tests). */
  async owners(): Promise<{ partition: number; owner_id: string; generation: number }[]> {
    const r = await this.pool.query('SELECT partition, owner_id, generation FROM rule_engine_owners WHERE topic = $1 ORDER BY partition', [this.topic]);
    return r.rows.map((x) => ({ partition: Number(x.partition), owner_id: x.owner_id, generation: Number(x.generation) }));
  }

  async loadOffsets(): Promise<Map<number, string>> {
    const r = await this.pool.query('SELECT partition, next_offset FROM rule_engine_offsets WHERE topic = $1', [this.topic]);
    return new Map(r.rows.map((x) => [Number(x.partition), String(x.next_offset)]));
  }

  async saveOffsets(offsets: Map<number, bigint>, evalWm?: number | null): Promise<void> {
    if (offsets.size === 0) return;
    await this.pool.query(SAVE_OFFSETS_SQL, offsetParams(this.topic, offsets, evalWm));
  }

  /** Step 6c: per partition, the evaluation watermark its offset was saved at (null = unknown). */
  async loadEvalWatermarks(): Promise<Map<number, number | null>> {
    const r = await this.pool.query('SELECT partition, eval_watermark_ms FROM rule_engine_offsets WHERE topic = $1', [this.topic]);
    return new Map(r.rows.map((x) => [Number(x.partition), x.eval_watermark_ms === null ? null : Number(x.eval_watermark_ms)]));
  }
}

const CLAIMS_SQL = 'SELECT partition, claim_token FROM rule_engine_owners WHERE topic = $1 AND partition = ANY($2::int[]) FOR SHARE';
const CLAIM_IF_MISSING_SQL = `INSERT INTO rule_engine_owners (topic, partition, owner_id, claim_token, generation)
       SELECT $1, p, split_part(tok, '#', 1), tok, 1 FROM unnest($2::int[], $3::text[]) AS t(p, tok)
       ON CONFLICT (topic, partition) DO NOTHING`;

const SAVE_OFFSETS_SQL = `INSERT INTO rule_engine_offsets (topic, partition, next_offset, eval_watermark_ms)
       SELECT $1, p, o, $4 FROM unnest($2::int[], $3::bigint[]) AS t(p, o)
       ON CONFLICT (topic, partition) DO UPDATE SET next_offset = EXCLUDED.next_offset, eval_watermark_ms = EXCLUDED.eval_watermark_ms, updated_at = now()`;
const offsetParams = (topic: string, offsets: Map<number, bigint>, evalWm?: number | null) => {
  const parts = [...offsets.keys()];
  return [topic, parts, parts.map((p) => String(offsets.get(p))), evalWm === undefined || evalWm === null ? null : String(Math.floor(evalWm))];
};

/** What the engine needs from its store: one database (RuleStore) or the shards (ShardedRuleStore). */
export interface EngineStore {
  loadRules(tenants?: string[]): Promise<RuleRow[]>;
  loadRule(ruleId: string): Promise<RuleRow | null>;
  loadStates(ruleIds?: string[]): Promise<Map<string, AlertState>>;
  /** `fence` (step 6c): the claims of the partitions written for, checked first in every transaction. */
  persist(transitions: TenantTransition[], writes: StateWrite[], actions?: PlannedAction[], out?: ActionOutbox, beforeCommit?: () => void, offsets?: Map<number, bigint>, fence?: Fence, evalWm?: number | null): Promise<PersistResult>;
  /** Where to resume each partition (sharded: the minimum over the shards). */
  loadOffsets(): Promise<Map<number, string>>;
  saveOffsets(offsets: Map<number, bigint>, evalWm?: number | null): Promise<void>;
  /** Step 6c: the evaluation watermark each partition's offset was saved at (sharded: the minimum; null = unknown). */
  loadEvalWatermarks(): Promise<Map<number, number | null>>;
  /** Step 6c: claim partitions on assignment (sharded: on every shard). */
  claim(partitions: number[], ownerId: string, token: string): Promise<void | Map<number, number>>;
}
