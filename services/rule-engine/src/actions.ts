// S5-F8 (step 9a): which transitions become actions, and with what status. Pure except for the limiter decision,
// which the caller passes in.
//
//   FIRING / RESOLVED          -> an action, idempotency key rule_id:alert_id:transition (one per transition: a replay
//                                 hits the unique key and writes nothing)
//   over the tenant's action   -> status suppressed (recorded, never enqueued) and ONE storm summary per tenant per
//   rate (alert storm)            minute instead: key storm:<tenant>:<minute>, minute = the window_end's minute
//                                 (event time, so a replay names the same minute)
import { ulid } from '@eventpulse/rules';
import type { TenantTransition } from './evaluator.js';

export type ActionStatus = 'pending' | 'suppressed';

/** The actions.pending-value record (schemas/actions/v1.avsc) plus where it goes in Postgres. */
export interface ActionRecord {
  action_id: string;
  idempotency_key: string;
  kind: 'alert' | 'storm';
  tenant_id: string;
  rule_id: string;
  rule_version: number;
  alert_id: string;
  transition: 'FIRING' | 'RESOLVED' | 'STORM';
  seq: number;
  severity: string;
  endpoint_id: string;
  window: { start: number; end: number };
  value: number | null;
  threshold: number | null;
  reason: string | null;
  suppressed: number;
  created_at: number;
}

export interface PlannedAction {
  record: ActionRecord;
  status: ActionStatus;
  /** The transition it announces; null for a storm summary (written when one of its tenant's suppressed ones is). */
  transition: TenantTransition | null;
}

export const actionKey = (t: Pick<TenantTransition, 'rule_id' | 'alert_id' | 'transition'>) => `${t.rule_id}:${t.alert_id}:${t.transition}`;
export const stormKey = (tenant: string, windowEnd: number) => `storm:${tenant}:${Math.floor(windowEnd / 60_000)}`;

/**
 * `allow(tenant)`: the tenant's action rate limiter (true = within the rate). Called once per action, in order, so a
 * storm spends the burst first and suppresses the rest.
 */
export async function planActions(transitions: TenantTransition[], allow: (tenant: string) => Promise<boolean>, now = Date.now()): Promise<PlannedAction[]> {
  const out: PlannedAction[] = [];
  const storms = new Map<string, PlannedAction>();
  for (const t of transitions) {
    if (!t.action || (t.transition !== 'FIRING' && t.transition !== 'RESOLVED')) continue;
    const allowed = await allow(t.tenant_id);
    out.push({
      status: allowed ? 'pending' : 'suppressed',
      transition: t,
      record: {
        action_id: `a_${ulid(now)}`,
        idempotency_key: actionKey(t),
        kind: 'alert',
        tenant_id: t.tenant_id,
        rule_id: t.rule_id,
        rule_version: t.rule_version,
        alert_id: t.alert_id,
        transition: t.transition,
        seq: t.seq,
        severity: t.severity,
        endpoint_id: t.endpoint_id,
        window: { start: t.window_start, end: t.window_end },
        value: t.value,
        threshold: t.threshold,
        reason: t.changeReason ?? t.reason ?? null,
        suppressed: 0,
        created_at: now,
      },
    });
    if (allowed) continue;
    // one summary per tenant per (event-time) minute, whatever windows one tick covers
    const key = stormKey(t.tenant_id, t.window_end);
    const s = storms.get(key);
    if (s) {
      s.record.suppressed++;
      continue;
    }
    storms.set(key, {
      status: 'pending',
      transition: null,
      record: { action_id: `a_${ulid(now)}`, idempotency_key: key, kind: 'storm', tenant_id: t.tenant_id, rule_id: '', rule_version: 0, alert_id: key, transition: 'STORM', seq: 0, severity: 'critical', endpoint_id: t.endpoint_id, window: { start: t.window_start, end: t.window_end }, value: null, threshold: null, reason: 'action_rate', suppressed: 1, created_at: now },
    });
  }
  return [...out, ...storms.values()];
}
