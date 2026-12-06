# Runbook: notification-delivery SLO burning (S7-F9)

Alerts: `ErrorBudgetFastBurn` / `ErrorBudgetSlowBurn` (page), `ErrorBudgetBurnTicket` (ticket) with
`slo="notification-delivery"`. SLO: 99% of actions get their first webhook attempt within 60 s of the alert transition.

## Symptoms

- Tenants receive alert webhooks late; `ep_notifier_first_attempt_delay_seconds` p99 above 60 s.
- `actions.pending` lag grows (Consumers dashboard, `$group=notifier`), or actions wait on tier 1 (deferred).

## Impact

Alerts reach tenants late: an incident on their side is noticed later. Delivery is at least once, so nothing is
dropped unless actions expire (`ACTION_MAX_AGE_MS`, then `ep_notifier_dlq_total{reason="expired"}`).

## Likely causes

1. The notifier behind: `actions.pending` lag (too few workers, slow endpoints holding them).
2. Deferrals: breakers open or endpoint / tenant caps full (`ep_notifier_deferred_total{reason}`): one bad endpoint
   should not delay others (bulkheads), so many deferrals means many bad endpoints or caps too small.
3. The rule engine or outbox-relay behind: actions are written late (check `outbox` backlog, relay leader).
4. Kafka problems on `actions.*` topics.

## Diagnosis steps

1. Lag: `scripts/lag.sh notifier` (compose) / `make k8s-status` (k8s).
2. Why deferred: `sum by (reason) (rate(ep_notifier_deferred_total[5m]))`; breaker states `ep_notifier_breaker_state`.
3. The outbox: `ep_outbox_unpublished` and `ep_outbox_oldest_unpublished_age_seconds` (backlog), `ep_outbox_relay_is_leader`, and [outbox-stuck](outbox-stuck.md).
4. Notifier logs: `kubectl --context k3d-eventpulse -n ep-app logs deploy/notifier --tail=200 | grep -E 'error|warn'`.

## Mitigation

- Lag with healthy endpoints: scale the notifier (partitions allow up to 6 replicas).
- One endpoint failing everything: its breaker should isolate it; if not, disable the endpoint via admin-api.
- Outbox stuck: [outbox-stuck](outbox-stuck.md).

## Escalation

On-call engineer; the tenant's contact if their endpoint is the cause (they are told, not paged).

## Verification

First-attempt delay p99 under 60 s; `actions.pending` lag near zero; deferrals back to normal.

## Related

[notifier](../notifier.md), [outbox-stuck](outbox-stuck.md), [dlq-triage-and-replay](dlq-triage-and-replay.md), [slo.md](../slo.md).
