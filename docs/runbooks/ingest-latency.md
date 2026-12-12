# Runbook: ingest-latency SLO burning (S7-F9)

Alerts: `ErrorBudgetFastBurn` / `ErrorBudgetSlowBurn` (page), `ErrorBudgetBurnTicket` (ticket) with
`slo="ingest-latency"`. SLO: 99% of `POST /v1/events` answered within 50 ms over 30 days.

## Symptoms

- p99 of `POST /v1/events` above 50 ms (Service RED dashboard, latency heatmap); producers see slow acknowledgements.
- Requests still succeed (if they fail, ingest-availability burns too).

## Impact

Producers wait longer for each acknowledgement; clients with a timeout may give up and retry (duplicates are
deduplicated by `event_id`). Throughput per producer connection drops.

## Likely causes

1. Kafka produce acknowledgements slow (a broker under load, ISR shrink, disk).
2. Redis (idempotency, limiter) slow: a gray failure, health checks pass.
3. CPU starvation of ingest-api pods (more requests than replicas; a noisy neighbour on the node).
4. GC pauses: heap close to its limit (`process_heap_bytes`, the heap line at start, ADR 0029).
5. Postgres slow for `AUTH_SOURCE=postgres` lookups after a cache flush (cold auth cache).

## Diagnosis steps

1. Where the time goes: a slow request's trace (Grafana: click an exemplar on the latency heatmap, or Tempo
   `{ resource.service.name = "ingest-api" && duration > 50ms }`): span durations for Kafka publish, Redis, Postgres.
2. Kafka produce: `histogram_quantile(0.99, sum by (le) (rate(ep_producer_ack_duration_seconds_bucket{service="ingest-api"}[5m])))`.
3. Redis: `histogram_quantile(0.99, sum by (le) (rate(ep_redis_command_duration_seconds_bucket[5m])))`.
4. CPU and memory: Resources USE dashboard (k8s), `kubectl --context k3d-eventpulse -n ep-app top pods -l app.kubernetes.io/name=ingest-api`.
5. Event loop lag: `nodejs_eventloop_lag_p99_seconds` of ingest-api.

## Mitigation

- Scale ingest-api out (more replicas spread the event loop load).
- A slow dependency: fix or fail it over (Redis Sentinel failover, a broker restart); a gray failure is worse than a
  dead one (I6): consider taking the slow node out.
- Heap pressure: raise the memory limit (the heap follows it) and look for the leak.

## Escalation

On-call engineer; a dependency owner if one dependency is slow for more than 30 minutes.

## Verification

p99 under 50 ms on the RED dashboard; the 5-minute error ratio of the SLO back under the threshold.

## Related

[slo.md](../slo.md), [ingest-availability](ingest-availability.md), [ADR 0029](../adr/0029-cpu-requests-and-limits.md).
