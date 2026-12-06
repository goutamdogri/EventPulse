# Runbook: the alerting pipeline is down (Watchdog / deadman) (S7-F9)

`Watchdog` is always firing on purpose (deploy/observability/rules/stage-7.yml). Alertmanager sends it every minute to
the deadman checker (`tools/canary` with `MODE=deadman`, :8121 locally, the `deadman` Deployment in `ep-app`). When the
heartbeats stop for 3 minutes the deadman raises `AlertingPipelineDown` itself: an `error` log line `DEADMAN: no
Watchdog heartbeat` and a POST to its `DEADMAN_ALERT_URL` (locally webhook-sim `/alerts/deadman`; in the cloud an
external heartbeat service). It runs outside the monitoring namespace on purpose: it must not fail with what it watches.

## Symptoms

- The deadman's alarm (webhook-sim: `curl localhost:8090/_received?path=/alerts/deadman`; its log line).
- `ep_deadman_alarm == 1`, `ep_deadman_last_heartbeat_age_seconds` above 180.

## Impact

No alert reaches anyone: every page (SLO burn, data-plane loss, lost events) is silent while this lasts.

## Likely causes

1. Alertmanager down or crash-looping (config error after a change).
2. Prometheus down, out of memory, or not evaluating rules (a rule file failing to load stops its group).
3. The route to the deadman broken (config change), or the network between Alertmanager and the deadman (NetworkPolicy).
4. The deadman itself restarted and has not heard a heartbeat since (it alarms on silence from its own start too).

## Diagnosis steps

1. Alertmanager: compose `docker ps --filter name=ep-alertmanager`, `curl -s localhost:9093/-/healthy`; k8s
   `kubectl --context k3d-eventpulse -n ep-observability get pods -l app.kubernetes.io/name=alertmanager`.
2. Prometheus: `curl -s localhost:9090/-/ready` (k3d :19090); `ALERTS{alertname="Watchdog"}` should be 1;
   `prometheus_rule_evaluation_failures_total`.
3. The route: `scripts/alertmanager-test.sh` (Watchdog -> deadman).
4. The deadman: `curl -s localhost:8121/debug/stats` (last heartbeat, alarmed); its log.

## Mitigation

Restart what is down; roll back the last Alertmanager or rule change; until alerting is back, watch the SLO dashboard
by hand and tell the team that paging is down.

## Escalation

The on-call engineer, at once: a silent pager is worse than a noisy one.

## Verification

The deadman logs `Watchdog heartbeats are back` and POSTs a `resolved`; `ep_deadman_alarm == 0`.

## Related

[slo.md](../slo.md) (known blind spots), [alerts.md](../alerts.md).
