# Runbook: ingest-availability SLO burning (S7-F9)

Alerts: `ErrorBudgetFastBurn` / `ErrorBudgetSlowBurn` (page) and `ErrorBudgetBurnTicket` (ticket) with
`slo="ingest-availability"`. SLO: 99.9% of valid `POST /v1/events` answered 202 over 30 days ([slo.md](../slo.md)).

## Symptoms

- Clients get 5xx (mostly 503 with `Retry-After`, sometimes 500) from `POST /v1/events`.
- SLO dashboard (`/d/ep-s7-slo`): the ingest-availability error ratio above the threshold line; Service RED dashboard
  (`$service=ingest-api`): the 5xx share of `/v1/events`.

## Impact

Producers must retry; events are delayed, and a client that gives up loses them (EventPulse never acknowledged them,
so this is not an `AcknowledgedEventLost`). Fast burn: 2% of the monthly budget per hour.

## Likely causes

1. Kafka unavailable or below `min.insync.replicas` (503 `kafka_unavailable`): usually also `KafkaBrokersDown`, which
   inhibits this page.
2. The ingest queue full (503 `overloaded`): producer slower than the request rate (Kafka slow, too few replicas).
3. Redis "ep-main" unreachable with `IDEM_FAILURE_POLICY=closed` or `LIMITER_FAILURE_POLICY=closed` (503
   `idempotency_unavailable` / `limiter_unavailable`).
4. Schema Registry unreachable (503 `schema_unavailable`) after a restart.
5. A bad deploy: 500s from a code path (deploy annotation on the dashboards).
6. Pods shutting down without draining (503 during a rollout: check the preStop / grace settings, ADR 0030).

## Diagnosis steps

1. Which status and reason: `sum by (code) (rate(http_server_requests_total{service="ingest-api",route="/v1/events"}[5m]))`
   and the 503 reasons `sum by (reason) (rate(ep_http_503_total[5m]))` (Prometheus; compose :9090, k3d :19090).
2. ingest-api logs, errors only:
   - compose: `grep '"level":"error"' .run/ingest-api.log | tail`
   - k8s: `kubectl --context k3d-eventpulse -n ep-app logs deploy/ingest-api --tail=200 | grep '"level":"error"'`
   - Loki: `{service="ingest-api", level="error"}`.
3. Dependencies: `make k8s-data-health` (k8s) or `scripts/lag.sh`, `docker ps` (compose); Kafka brokers
   `kafka_brokers`, Redis `redis_up`.
4. A trace of a failing request: Explore -> Tempo, `{ resource.service.name = "ingest-api" && status = error }`.
5. Was there a deploy? The deploy annotation on the Pipeline overview, or `helm --kube-context k3d-eventpulse history ingest-api -n ep-app`.

## Mitigation

- Dependency down: restore it first (Kafka: [kafka-brokers-down](kafka-brokers-down.md); Redis: Sentinel failover is
  automatic, check `make redis-sentinel-info`).
- Overloaded: scale ingest-api (`kubectl -n ep-app scale deploy/ingest-api --replicas=3`; the HPA from step 6a does it by
  itself) and check Kafka produce latency.
- Bad deploy: roll back (`helm --kube-context k3d-eventpulse rollback ingest-api -n ep-app`; CD does it automatically from step 7b).
- Policy-closed 503s with Redis down for long: switching `IDEM_FAILURE_POLICY=open` trades dedup for availability: a
  decision for the service owner, recorded in the incident.

## Escalation

The on-call engineer owns it. Kafka or Postgres data loss risk, or more than 30 minutes of fast burn: the service owner
(eventpulse-oncall). Write a postmortem if the incident spent more than 20% of the budget (error budget policy).

## Verification

The error ratio over 5 m back under the threshold (the page resolves within minutes); the canary sends 202s again
(`rate(ep_canary_acked_total[5m]) > 0`); `make k8s-smoke` passes.

## Related

[slo.md](../slo.md), [ingest-latency](ingest-latency.md), [kafka-brokers-down](kafka-brokers-down.md),
[failure-policy](../failure-policy.md), [delivery-guarantees](../delivery-guarantees.md).
