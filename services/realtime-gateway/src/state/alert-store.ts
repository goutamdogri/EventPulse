// The gateway's alert state (plan step 7.2): every rule's current alert state, per tenant, from alerts.changed (the
// rule engine's committed transitions, key tenant|rule_id, compacted). Pure: no I/O; the alerts source feeds it, the
// subscription index listens.
//
// Apply rule, per rule: records come in log order (one key, one partition), but the outbox relay is at-least-once, so a
// batch can be published twice ([r1, r2, r1, r2]). A record is refused (stale) when it is not newer than what is held:
//   same alert_id (episode)   its seq must be higher
//   another alert_id          its window_start must not be older (an older episode never replaces a newer one)
// A tombstone (null value) removes the rule: it was deleted (admin-api in the delete transaction, and the rule engine
// after the rule's last transition).

import type { WireAlert } from '@eventpulse/realtime-protocol';

/** alerts.changed-value as decoded (schemas/alerts/v1.avsc). */
export interface AlertRecord {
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

/** One rule's change, for the subscription index: alert null = the rule was deleted. */
export interface AlertChange {
  tenant: string;
  ruleId: string;
  alert: WireAlert | null;
}

export type AlertApplyOutcome = 'applied' | 'stale' | 'removed' | 'absent';

export const toWireAlert = (r: AlertRecord): WireAlert => ({
  key: r.rule_id,
  rule_id: r.rule_id,
  rule_name: r.rule_name,
  alert_id: r.alert_id,
  seq: r.seq,
  transition: r.transition as WireAlert['transition'],
  state: r.state as WireAlert['state'],
  window_start: r.window_start,
  window_end: r.window_end,
  value: r.value,
  threshold: r.threshold,
  reason: r.reason,
  severity: r.severity,
  occurred_at: r.occurred_at,
});

/** Snapshot order: FIRING, PENDING, RESOLVED; newest first within a state. */
const ORDER: Record<string, number> = { FIRING: 0, PENDING: 1, RESOLVED: 2, OK: 3 };

/** Splits an alerts.changed key `tenant|rule_id` (rule ids have no "|"). */
export function parseAlertKey(key: string): { tenant: string; ruleId: string } | null {
  const i = key.lastIndexOf('|');
  if (i <= 0 || i === key.length - 1) return null;
  return { tenant: key.slice(0, i), ruleId: key.slice(i + 1) };
}

export class AlertStore {
  private readonly data = new Map<string, Map<string, WireAlert>>();
  private count = 0;
  readonly listeners: ((c: AlertChange) => void)[] = [];

  onChange(fn: (c: AlertChange) => void): void {
    this.listeners.push(fn);
  }

  /** Rules with an alert state, all tenants. */
  get size(): number {
    return this.count;
  }

  get tenantCount(): number {
    return this.data.size;
  }

  apply(r: AlertRecord): AlertApplyOutcome {
    let mine = this.data.get(r.tenant_id);
    const cur = mine?.get(r.rule_id);
    if (cur && (cur.alert_id === r.alert_id ? r.seq <= cur.seq : r.window_start < cur.window_start)) return 'stale';
    const a = toWireAlert(r);
    if (!mine) this.data.set(r.tenant_id, (mine = new Map()));
    if (!cur) this.count++;
    mine.set(r.rule_id, a);
    this.emit({ tenant: r.tenant_id, ruleId: r.rule_id, alert: a });
    return 'applied';
  }

  /** The rule was deleted. */
  remove(tenant: string, ruleId: string): AlertApplyOutcome {
    const mine = this.data.get(tenant);
    if (!mine?.delete(ruleId)) return 'absent';
    this.count--;
    if (mine.size === 0) this.data.delete(tenant);
    this.emit({ tenant, ruleId, alert: null });
    return 'removed';
  }

  get(tenant: string, ruleId: string): WireAlert | undefined {
    return this.data.get(tenant)?.get(ruleId);
  }

  /** What an `alerts` snapshot shows: PENDING and FIRING, and RESOLVED of the last `recentMs` (by occurred_at). */
  snapshot(tenant: string, now: number, recentMs: number): WireAlert[] {
    const out: WireAlert[] = [];
    for (const a of this.data.get(tenant)?.values() ?? []) {
      if (a.state === 'PENDING' || a.state === 'FIRING' || (a.state === 'RESOLVED' && a.occurred_at >= now - recentMs)) out.push(a);
    }
    return out.sort((x, y) => ORDER[x.state] - ORDER[y.state] || y.occurred_at - x.occurred_at || (x.rule_id < y.rule_id ? -1 : 1));
  }

  /** Alerts held per state (all tenants), for the gauge. */
  counts(): Record<string, number> {
    const c: Record<string, number> = { PENDING: 0, FIRING: 0, RESOLVED: 0, OK: 0 };
    for (const m of this.data.values()) for (const a of m.values()) c[a.state] = (c[a.state] ?? 0) + 1;
    return c;
  }

  private emit(c: AlertChange): void {
    for (const l of this.listeners) l(c);
  }
}
