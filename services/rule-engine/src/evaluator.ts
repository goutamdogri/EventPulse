// S5-F7 (step 8b): which windows each rule evaluates, and when. Pure (no I/O): main.ts persists what a tick returns
// and only then commits it here (commit()), so a failed write changes nothing in memory.
//
// Driven by the evaluation watermark, per RULE (not per arriving aggregate): a rule's cursor is its last evaluated
// window_start; on every tick it walks every window from cursor + slide up to the latest CLOSED one
// (window_end + grace <= eval watermark), using the assembled totals or the empty window when nothing arrived.
// That is what makes gaps count as windows and absence rules fire for a tenant that sent nothing at all.
//
// A rule without a cursor (new, or never left OK so it has no alerts row) starts at the earliest assembled closed
// window of its series, or at the latest closed window if nothing is assembled.
import { EMPTY_TOTALS, disable, initialState, step } from '@eventpulse/rules';
import type { AlertState, EvalRule, RuleDefinition, Suppressed, Transition } from '@eventpulse/rules';
import { WINDOW_SPECS } from '@eventpulse/windowing';
import type { WindowSpec } from '@eventpulse/windowing';
import { seriesKey } from './assembler.js';
import type { Assembler } from './assembler.js';

export interface LoadedRule {
  rule_id: string;
  tenant_id: string;
  version: number;
  def: RuleDefinition;
}

export interface TenantTransition extends Transition {
  tenant_id: string;
  /** The rule's action target and severity, and the rule version that produced the transition (9a: actions). */
  endpoint_id: string;
  severity: string;
  rule_version: number;
  /** The rule's name (Stage 9: alerts.changed carries it for the dashboard). */
  rule_name: string;
  reason?: 'rule_disabled';
  /** rule_changed: the series of a FIRING rule changed (window, metric or event type). */
  changeReason?: 'rule_changed';
  /** Stage 9: the rule was deleted; after its alerts.changed record a tombstone for the rule follows. */
  ruleDeleted?: boolean;
}

/** The alerts row a tick wants written: `expected` = the row as last persisted (null = no row yet). */
export interface StateWrite {
  rule_id: string;
  tenant_id: string;
  rule_version: number;
  state: AlertState;
  expected: AlertState | null;
}

export interface TickResult {
  transitions: TenantTransition[];
  writes: StateWrite[];
  /** windows stepped (all rules) */
  evaluated: number;
  suppressed: Record<Suppressed, number>;
  /** window_end of every window that had data, for the lag metric */
  evaluatedEnds: number[];
  /** windows skipped because a rule's cursor was more than maxGapWindows behind */
  gapSkipped: number;
  /** new in-memory states, applied by commit() */
  pending: Map<string, AlertState>;
}

interface RuleSlot {
  rule: LoadedRule;
  spec: WindowSpec;
  evalRule: EvalRule;
  series: string;
  /** in memory (cursor included) */
  state: AlertState;
  /** as last persisted; null = no alerts row */
  persisted: AlertState | null;
}

/** The rule fields every transition of it carries. */
const ruleRef = (r: LoadedRule) => ({ tenant_id: r.tenant_id, endpoint_id: r.def.action.endpoint_id, severity: r.def.severity, rule_version: r.version, rule_name: r.def.name });

const toEvalRule = (r: LoadedRule): EvalRule => ({ rule_id: r.rule_id, metric: r.def.metric, condition: r.def.condition, for_windows: r.def.for_windows, clear_windows: r.def.clear_windows, cooldown_s: r.def.cooldown_s });

/** A row is written when the rule has one, or when it leaves the "OK, never breached" state. */
const needsRow = (s: AlertState) => s.state !== 'OK' || s.breachStreak > 0 || s.alertId !== null;
const sameState = (a: AlertState, b: AlertState) => JSON.stringify(a) === JSON.stringify(b);

export class Evaluator {
  private readonly slots = new Map<string, RuleSlot>();

  constructor(
    readonly graceMs: number,
    readonly maxGapWindows = 1_440,
  ) {}

  get rulesLoaded(): number {
    return this.slots.size;
  }

  rule(ruleId: string): LoadedRule | undefined {
    return this.slots.get(ruleId)?.rule;
  }

  ruleIds(): string[] {
    return [...this.slots.keys()];
  }

  /** States as persisted at start (alerts rows). Call before / after loading rules: a row without a rule is kept aside. */
  private readonly persistedRows = new Map<string, AlertState>();
  seedPersisted(rows: Map<string, AlertState>): void {
    for (const [id, s] of rows) {
      this.persistedRows.set(id, s);
      const slot = this.slots.get(id);
      if (slot) {
        slot.state = structuredClone(s);
        slot.persisted = structuredClone(s);
      }
    }
  }

  /**
   * Add or update a rule. Returns the transitions / writes a change needs: a FIRING rule whose series changed is
   * resolved (reason rule_changed) and starts over from OK; a threshold change keeps the state.
   */
  upsert(r: LoadedRule): { transitions: TenantTransition[]; writes: StateWrite[] } {
    const spec = WINDOW_SPECS[r.def.window];
    const cur = this.slots.get(r.rule_id);
    if (!cur) {
      const persisted = this.persistedRows.get(r.rule_id) ?? null;
      this.slots.set(r.rule_id, { rule: r, spec, evalRule: toEvalRule(r), series: seriesKey(r.tenant_id, r.def.event_type, r.def.window), state: persisted ? structuredClone(persisted) : initialState(), persisted: persisted ? structuredClone(persisted) : null });
      return { transitions: [], writes: [] };
    }
    if (r.version <= cur.rule.version) return { transitions: [], writes: [] }; // version guard: older or same
    const seriesChanged = cur.rule.def.window !== r.def.window || cur.rule.def.event_type !== r.def.event_type || cur.rule.def.metric !== r.def.metric;
    const out = { transitions: [] as TenantTransition[], writes: [] as StateWrite[] };
    if (seriesChanged) {
      const d = disable(cur.state, cur.evalRule, this.lastEnd(cur));
      for (const t of d.transitions) out.transitions.push({ ...t, ...ruleRef(cur.rule), changeReason: 'rule_changed' });
      const next: AlertState = { ...d.next, lastWindowStart: null, prevValue: null, breachStreak: 0, clearStreak: 0, state: d.next.state === 'FIRING' ? 'RESOLVED' : d.next.state === 'PENDING' ? 'OK' : d.next.state };
      if (cur.persisted || needsRow(next)) out.writes.push({ rule_id: r.rule_id, tenant_id: r.tenant_id, rule_version: r.version, state: next, expected: cur.persisted });
      cur.state = next;
    } else if (cur.persisted) {
      out.writes.push({ rule_id: r.rule_id, tenant_id: r.tenant_id, rule_version: r.version, state: cur.state, expected: cur.persisted });
    }
    cur.rule = r;
    cur.spec = spec;
    cur.evalRule = toEvalRule(r);
    cur.series = seriesKey(r.tenant_id, r.def.event_type, r.def.window);
    return out;
  }

  /** Rule disabled or deleted: FIRING -> RESOLVED (rule_disabled), PENDING -> PENDING_CANCELLED; then forgotten. */
  remove(ruleId: string): { transitions: TenantTransition[]; writes: StateWrite[] } {
    const cur = this.slots.get(ruleId);
    if (!cur) return { transitions: [], writes: [] };
    this.slots.delete(ruleId);
    const d = disable(cur.state, cur.evalRule, this.lastEnd(cur));
    const transitions = d.transitions.map((t) => ({ ...t, ...ruleRef(cur.rule) }));
    const writes = cur.persisted && !sameState(d.next, cur.persisted) ? [{ rule_id: ruleId, tenant_id: cur.rule.tenant_id, rule_version: cur.rule.version, state: d.next, expected: cur.persisted }] : [];
    if (cur.persisted) this.persistedRows.set(ruleId, d.next);
    return { transitions, writes };
  }

  /** After a successful write of `writes` from upsert / remove: they are what is persisted now. */
  markPersisted(writes: StateWrite[]): void {
    for (const w of writes) {
      const slot = this.slots.get(w.rule_id);
      if (slot) slot.persisted = structuredClone(w.state);
      this.persistedRows.set(w.rule_id, structuredClone(w.state));
    }
  }

  private lastEnd(s: RuleSlot): number {
    return s.state.lastWindowStart === null ? 0 : s.state.lastWindowStart + s.spec.sizeMs;
  }

  /** The latest closed window_start of a spec at this watermark (window_end + grace <= wm), or null. */
  latestClosed(spec: WindowSpec, evalWm: number): number | null {
    const lastEnd = evalWm - this.graceMs;
    const start = Math.floor((lastEnd - spec.sizeMs) / spec.slideMs) * spec.slideMs;
    return Number.isFinite(start) ? start : null;
  }

  /**
   * Every rule walks its closed windows. Nothing changes here until commit(). `owns` (step 6c): only the rules of the
   * tenants whose aggregates.out partition this instance owns (another instance evaluates the rest; an absence rule
   * evaluated without its partition's data would fire falsely).
   */
  tick(asm: Assembler, evalWm: number, owns: (tenantId: string) => boolean = () => true, floorOf: (tenantId: string) => number | null = () => null): TickResult {
    const res: TickResult = { transitions: [], writes: [], evaluated: 0, suppressed: { duplicate: 0, cooldown: 0 }, evaluatedEnds: [], gapSkipped: 0, pending: new Map() };
    for (const [id, slot] of this.slots) {
      if (!owns(slot.rule.tenant_id)) continue;
      const last = this.latestClosed(slot.spec, evalWm);
      if (last === null) continue;
      const slide = slot.spec.slideMs;
      let next: number;
      // Windows at or before the cursor that came in again (a replay, a restart from older offsets): already
      // evaluated, never stepped again; counted as duplicates.
      if (slot.state.lastWindowStart !== null) res.suppressed.duplicate += asm.countUpTo(slot.series, slot.state.lastWindowStart);
      if (slot.state.lastWindowStart !== null) next = slot.state.lastWindowStart + slide;
      else {
        next = asm.earliest(slot.series, last) ?? last;
        // step 6c: no cursor (a rule that never left OK has no alerts row) on a partition taken over (rebalance,
        // restart): the windows closed at the saved evaluation watermark were evaluated by the previous owner and
        // their data is before the saved offset (not read again): start after them
        const floor = floorOf(slot.rule.tenant_id);
        const done = floor === null ? null : this.latestClosed(slot.spec, floor);
        if (done !== null && next <= done) next = done + slide;
      }
      if (next > last) continue;
      const behind = (last - next) / slide + 1;
      if (behind > this.maxGapWindows) {
        res.gapSkipped += behind - this.maxGapWindows;
        next = last - (this.maxGapWindows - 1) * slide;
      }
      let state = slot.state;
      for (let s = next; s <= last; s += slide) {
        const totals = asm.totals(slot.series, s);
        const r = step(state, slot.evalRule, { window_start: s, window_end: s + slot.spec.sizeMs, totals: totals ?? EMPTY_TOTALS });
        state = r.next;
        res.evaluated++;
        if (totals) res.evaluatedEnds.push(s + slot.spec.sizeMs);
        if (r.suppressed) res.suppressed[r.suppressed]++;
        for (const t of r.transitions) res.transitions.push({ ...t, ...ruleRef(slot.rule) });
      }
      res.pending.set(id, state);
      if (slot.persisted ? !sameState(state, slot.persisted) : needsRow(state)) {
        res.writes.push({ rule_id: id, tenant_id: slot.rule.tenant_id, rule_version: slot.rule.version, state, expected: slot.persisted });
      }
    }
    return res;
  }

  /** The tick was persisted: adopt its states. */
  commit(res: TickResult): void {
    for (const [id, s] of res.pending) {
      const slot = this.slots.get(id);
      if (slot) slot.state = s;
    }
    this.markPersisted(res.writes);
  }

  /**
   * A write conflicted (someone else changed the row): adopt what is in Postgres and redo the tick. `only` (step 6c):
   * just these tenants' rules (the tenants of partitions just gained); the others keep their in-memory cursors.
   */
  reset(rows: Map<string, AlertState>, only?: (tenantId: string) => boolean): void {
    if (!only) this.persistedRows.clear();
    for (const slot of this.slots.values()) {
      if (only && !only(slot.rule.tenant_id)) continue;
      slot.state = initialState();
      slot.persisted = null;
      this.persistedRows.delete(slot.rule.rule_id);
    }
    for (const [id, s] of rows) {
      const slot = this.slots.get(id);
      if (only && slot && !only(slot.rule.tenant_id)) continue;
      this.persistedRows.set(id, s);
      if (slot) {
        slot.state = structuredClone(s);
        slot.persisted = structuredClone(s);
      }
    }
  }

  /** Is a window closed for retirement: closed for every spec (the grace is the same for all). */
  closedForRetire(evalWm: number) {
    return (_series: string, _start: number, end: number) => end + this.graceMs <= evalWm;
  }

  snapshot() {
    return [...this.slots.values()].map((s) => ({ rule_id: s.rule.rule_id, tenant_id: s.rule.tenant_id, version: s.rule.version, window: s.rule.def.window, state: s.state.state, last_window_start: s.state.lastWindowStart, persisted: s.persisted !== null }));
  }
}
