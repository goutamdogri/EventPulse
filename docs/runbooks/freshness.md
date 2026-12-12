# Runbook: freshness SLO burning (S7-F9)

Alerts: `ErrorBudgetFastBurn` / `ErrorBudgetSlowBurn` (page), `ErrorBudgetBurnTicket` (ticket) with `slo="freshness"`.
SLO: 99% of freshness probes counted in a queryable aggregate (Path A, the ClickHouse MV) within 5 s.

## Symptoms

- Dashboards and the query API show recent minutes short of events; `GET /v1/freshness` (query-api) p99 above 5 s.
- `ep_freshness_probe_timeouts_total{path="mv"}` growing: markers not visible at all within the probe timeout.

## Impact

Users see stale aggregates: alerts based on them fire late. Events are not lost (the canary would page), only late.

## Likely causes

1. The raw sink (sink-clickhouse) behind: consumer lag on `events.raw` (ClickHouse slow or down, the sink unhealthy).
2. ClickHouse inserts rejected or slow (too many parts, memory limit).
3. Kafka consumer group rebalancing repeatedly (pods restarting).
4. The prober itself failing (`ep_freshness_probe_errors_total`): ingest-api or ClickHouse unreachable from query-api.

## Diagnosis steps

1. Lag: `scripts/lag.sh` (compose) or `make k8s-status` (k8s), the Consumers dashboard (`$group=sink-clickhouse`).
2. Sink health: `ep_ch_sink_clickhouse_up`, insert errors and flush durations (Data plane dashboard); sink logs
   `kubectl --context k3d-eventpulse -n ep-app logs deploy/sink-clickhouse --tail=200 | grep -E 'error|warn'`.
3. ClickHouse: `SELECT count() FROM system.parts WHERE active AND table = 'events_raw'` and `system.errors`.
4. Rebalances: `rate(ep_consumer_rebalances_total[10m])` by service.
5. A probe's trace: markers are traced (`x-ep-trace`); Tempo `{ span.ep.event_type = "freshness_marker" }`.

## Mitigation

- Sink behind: scale sink-clickhouse (KEDA on lag from step 6b), or fix ClickHouse first (the sink buffers and retries
  by itself: [clickhouse-sink-lag](clickhouse-sink-lag.md)).
- Too many parts: raise the sink's batch size / flush interval temporarily.
- Restart loop: find why pods restart (OOM, liveness) before scaling.

## Escalation

On-call engineer; ClickHouse owner if inserts fail for more than 15 minutes.

## Verification

`GET /v1/freshness` p99 under 5 s; probe timeouts stop growing; lag back near zero.

## Related

[clickhouse-sink-lag](clickhouse-sink-lag.md), [processor-recovery](processor-recovery.md), [slo.md](../slo.md).
