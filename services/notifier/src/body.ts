// S5-F8 (step 9b): the webhook a receiver gets for one action: JSON mirroring the Avro action, plus a type.
export interface ActionRecord {
  action_id: string;
  idempotency_key: string;
  kind: string;
  tenant_id: string;
  rule_id: string;
  rule_version: number;
  alert_id: string;
  transition: string;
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

export const eventType = (a: Pick<ActionRecord, 'kind' | 'transition'>) =>
  a.kind === 'storm' ? 'alert.storm' : a.transition === 'RESOLVED' ? 'alert.resolved' : 'alert.firing';

export function webhookBody(a: ActionRecord): string {
  return JSON.stringify({
    type: eventType(a),
    action_id: a.action_id,
    idempotency_key: a.idempotency_key,
    tenant_id: a.tenant_id,
    rule_id: a.rule_id || null,
    rule_version: a.rule_version,
    alert_id: a.alert_id,
    transition: a.transition,
    seq: a.seq,
    severity: a.severity,
    window: { start: new Date(a.window.start).toISOString(), end: new Date(a.window.end).toISOString() },
    value: a.value,
    threshold: a.threshold,
    reason: a.reason,
    ...(a.kind === 'storm' ? { suppressed: a.suppressed } : {}),
    created_at: new Date(a.created_at).toISOString(),
  });
}

export function webhookHeaders(a: ActionRecord, attempt: number): Record<string, string> {
  return {
    'content-type': 'application/json',
    'user-agent': 'EventPulse-Webhooks/1',
    'idempotency-key': a.idempotency_key,
    'x-eventpulse-delivery': a.action_id,
    'x-eventpulse-attempt': String(attempt),
  };
}
