// The rule engine on the Postgres shards (Stage 6, step 5c, S6-F5).
//
// Every tick's writes are split by the tenant's shard (TenantDb: the directory placement) and written as ONE
// transaction PER SHARD, each carrying that shard's rule_engine_offsets (db/shard-migrations/0004):
//
//   shard A tx: A's transitions + states + actions (+ outbox rows) + offsets   COMMIT
//                                                         [crash: rule-engine:between-shard-commits]
//   shard B tx: B's ...                                    + offsets   COMMIT
//   (every other shard: offsets only, so each shard's offset follows the engine)
//
// Restart: resume each partition at the MINIMUM stored offset over the shards. The shard that had committed sees its
// tenants' records again, and nothing happens twice there: each rule's persisted state makes the evaluator suppress
// the windows it already evaluated (ep_rule_suppressed_total{reason=duplicate}), and a replayed transition is a no-op
// (primary key). No duplicate and no missing transition on either shard.
//
// Not done: skipping, per shard, the records below that shard's own offset (the plan's first idea). Alert states are
// written only when they change, so a rule's persisted state can be older than its shard's offset; skipping those
// records made the evaluator see their windows as empty (an absence rule fired a false PENDING: found by the
// two-shard crash test).
//
// Rows are read from every shard and kept only where the tenant is placed (a copy left behind by a migration in
// progress is not evaluated twice).
import type { AlertState } from '@eventpulse/rules';
import type { TenantDb } from '@eventpulse/shard-router';
import { NotPlacedError, fenceCode } from '@eventpulse/shard-router';
import type { PlannedAction } from './actions.js';
import type { StateWrite, TenantTransition } from './evaluator.js';
import { RuleStore } from './store.js';
import type { ActionOutbox, EngineStore, PersistResult, RuleRow } from './store.js';

export class ShardedRuleStore implements EngineStore {
  /** shard -> partition -> the offset stored there at the last load / save */
  private readonly shardOffsets = new Map<string, Map<number, bigint>>();
  private readonly stores = new Map<string, RuleStore>();

  constructor(
    private readonly db: TenantDb,
    readonly topic: string,
    private readonly onBadRule: (id: string, why: string) => void = () => undefined,
    /** crash point rule-engine:between-shard-commits (after one shard committed, before the next) */
    private readonly betweenCommits: () => void = () => undefined,
    /** step 6b: how long a group fenced by a cutover freeze is retried before the tick fails (and is retried) */
    private readonly freezeRetryMs = 5_000,
    private readonly onFenced: (shardId: string, reason: 'moved' | 'frozen') => void = () => undefined,
  ) {}

  private store(shardId: string): RuleStore {
    let s = this.stores.get(shardId);
    if (!s) this.stores.set(shardId, (s = new RuleStore(this.db.poolOf(shardId), this.topic, this.onBadRule)));
    return s;
  }

  private async shardOf(tenantId: string): Promise<string | null> {
    try {
      return await this.db.shardOf(tenantId);
    } catch (e) {
      if (e instanceof NotPlacedError) return null;
      throw e;
    }
  }

  /** Keep a row only on its tenant's shard. */
  private async onPlacement<T extends { tenant_id: string }>(shardId: string, rows: T[]): Promise<T[]> {
    const out: T[] = [];
    for (const r of rows) if ((await this.shardOf(r.tenant_id)) === shardId) out.push(r);
    return out;
  }

  async loadRules(tenants?: string[]): Promise<RuleRow[]> {
    const per = await Promise.all(this.db.shardPools().map(async ({ shardId }) => this.onPlacement(shardId, await this.store(shardId).loadRules(tenants))));
    return per.flat();
  }

  async loadRule(ruleId: string): Promise<RuleRow | null> {
    for (const { shardId } of this.db.shardPools()) {
      const r = await this.store(shardId).loadRule(ruleId);
      if (r && (await this.shardOf(r.tenant_id)) === shardId) return r;
    }
    return null;
  }

  async loadStates(ruleIds?: string[]): Promise<Map<string, AlertState>> {
    const out = new Map<string, AlertState>();
    for (const { shardId, pool } of this.db.shardPools()) {
      const r = await pool.query(`SELECT rule_id, tenant_id FROM alerts WHERE alert_key = '' AND ($1::text[] IS NULL OR rule_id = ANY($1))`, [ruleIds ?? null]);
      const mine = new Set((await this.onPlacement(shardId, r.rows as { rule_id: string; tenant_id: string }[])).map((x) => x.rule_id));
      for (const [id, st] of await this.store(shardId).loadStates(ruleIds)) if (mine.has(id)) out.set(id, st);
    }
    return out;
  }

  async persist(transitions: TenantTransition[], writes: StateWrite[], actions: PlannedAction[] = [], out?: ActionOutbox, beforeCommit?: () => void, offsets?: Map<number, bigint>): Promise<PersistResult> {
    const result: PersistResult = { transitions: [], actions: { pending: [], suppressed: [], storm: [] } };
    const by = new Map<string, { t: TenantTransition[]; w: StateWrite[]; a: PlannedAction[] }>();
    const part = async (tenantId: string) => {
      const s = await this.shardOf(tenantId);
      if (!s) throw new NotPlacedError(tenantId); // a rule of a tenant without placement: nothing can be written
      let g = by.get(s);
      if (!g) by.set(s, (g = { t: [], w: [], a: [] }));
      return g;
    };
    for (const t of transitions) (await part(t.tenant_id)).t.push(t);
    for (const w of writes) (await part(w.tenant_id)).w.push(w);
    for (const a of actions) (await part(a.record.tenant_id)).a.push(a);
    // every shard that holds data gets the offsets (those without rows: offsets only); shards with rows first, sorted
    const shards = this.db.shardPools().map((p) => p.shardId);
    for (const s of by.keys()) if (!shards.includes(s)) shards.push(s);
    const order = [...by.keys()].sort().concat(shards.filter((s) => !by.has(s)).sort());
    let committed = 0;
    // step 6b: a shard can fence a group (a tenant of it is being cut over: EP002 frozen -> wait and retry the group;
    // or was moved: EP001 -> refresh those tenants' placement and write the group again on their shards)
    const queue = order.map((s) => ({ s, g: by.get(s) ?? { t: [], w: [], a: [] } }));
    const deadline = Date.now() + this.freezeRetryMs;
    let attempt = 0;
    while (queue.length > 0) {
      const { s, g } = queue.shift()!;
      const hasOffsets = !!offsets && offsets.size > 0;
      if (g.t.length === 0 && g.w.length === 0 && !hasOffsets) continue;
      if (committed > 0 && (g.t.length > 0 || g.w.length > 0)) this.betweenCommits();
      let r: PersistResult;
      try {
        r = await this.store(s).persist(g.t, g.w, g.a, out, beforeCommit, offsets);
      } catch (e) {
        const code = fenceCode(e);
        if (code === null || Date.now() > deadline) throw e;
        this.onFenced(s, code);
        if (code === 'frozen') {
          await new Promise((res) => setTimeout(res, Math.min(50 * 2 ** attempt++, 500)));
          queue.unshift({ s, g });
          continue;
        }
        const tenants = new Set([...g.t.map((x) => x.tenant_id), ...g.w.map((x) => x.tenant_id), ...g.a.map((x) => x.record.tenant_id)]);
        for (const t of tenants) await this.db.forget(t);
        const regrouped = new Map<string, { t: TenantTransition[]; w: StateWrite[]; a: PlannedAction[] }>();
        const into = async (tenantId: string) => {
          const ns = (await this.shardOf(tenantId)) ?? s;
          let x = regrouped.get(ns);
          if (!x) regrouped.set(ns, (x = { t: [], w: [], a: [] }));
          return x;
        };
        for (const t of g.t) (await into(t.tenant_id)).t.push(t);
        for (const w of g.w) (await into(w.tenant_id)).w.push(w);
        for (const a of g.a) (await into(a.record.tenant_id)).a.push(a);
        if (!regrouped.has(s)) regrouped.set(s, { t: [], w: [], a: [] }); // s still gets its offsets
        for (const [ns, x] of regrouped) queue.unshift({ s: ns, g: x });
        continue;
      }
      committed++;
      result.transitions.push(...r.transitions);
      result.actions.pending.push(...r.actions.pending);
      result.actions.suppressed.push(...r.actions.suppressed);
      result.actions.storm.push(...r.actions.storm);
      if (hasOffsets) this.remember(s, offsets!);
    }
    return result;
  }

  private remember(shardId: string, offsets: Map<number, bigint>) {
    let m = this.shardOffsets.get(shardId);
    if (!m) this.shardOffsets.set(shardId, (m = new Map()));
    for (const [p, o] of offsets) m.set(p, o);
  }

  async loadOffsets(): Promise<Map<number, string>> {
    const min = new Map<number, bigint>();
    this.shardOffsets.clear();
    for (const { shardId } of this.db.shardPools()) {
      const m = await this.store(shardId).loadOffsets();
      const big = new Map([...m].map(([p, o]) => [p, BigInt(o)]));
      this.shardOffsets.set(shardId, big);
      for (const [p, o] of big) if (!min.has(p) || o < min.get(p)!) min.set(p, o);
    }
    return new Map([...min].map(([p, o]) => [p, String(o)]));
  }

  async saveOffsets(offsets: Map<number, bigint>): Promise<void> {
    for (const { shardId } of this.db.shardPools()) {
      await this.store(shardId).saveOffsets(offsets);
      this.remember(shardId, offsets);
    }
  }

  /** Per shard and partition, the offsets as last loaded / saved (/debug/stats). */
  offsetsByShard(): Record<string, Record<number, string>> {
    return Object.fromEntries([...this.shardOffsets].map(([s, m]) => [s, Object.fromEntries([...m].map(([p, o]) => [p, String(o)]))]));
  }
}
