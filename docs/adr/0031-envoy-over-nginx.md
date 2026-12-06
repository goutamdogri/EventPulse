# ADR 0031: Envoy, not NGINX, at the edge

- **Status:** Accepted for Stage 7.
- **Date:** 2026-12-06
- **Author:** Goutam Dogri
- **Stage:** 7, step 5 (S7-F6)
- **Affects:** `deploy/envoy/envoy.yaml`, the envoy chart, every client path ([edge](../design/edge.md))

## Context

S7-F6 asks for "NGINX or Envoy in front, with tuned keep-alive, timeouts and health checks". The edge must:

- send traffic only to instances that are ready, and stop within seconds when one drains or fails, including the
  "gray" failure where an instance passes its health check and still fails requests;
- retry only where it is safe (a request that cannot have reached the API), within a budget;
- never race Node's keep-alive (send on a connection the server is closing);
- expose metrics the SLO and edge dashboards can use, and continue traces;
- run the same configuration in compose and Kubernetes.

## Decision

Envoy (v1.40.2, distroless image), one configuration template for both environments, with active health checks on
`/readyz`, outlier detection, per-route retry policies and timeouts, circuit breakers with a retry budget, and the
upstream idle timeout below Node's keep-alive timeout. Every number: [docs/design/edge.md](../design/edge.md).

| Need | Envoy | NGINX (open source) |
| --- | --- | --- |
| active health checks | built in (`/readyz`, thresholds, no-traffic interval) | not in the open-source build (NGINX Plus), passive `max_fails` only |
| eject a host that passes its check but fails requests | outlier detection (consecutive 5xx, gateway failures, max ejection %) | passive `max_fails` per host, no ejection limit |
| retries only on connect failure, per route, with a budget | `retry_on: connect-failure,…`, `retry_budget` | `proxy_next_upstream` per location; no budget |
| upstream DNS following ready pods | strict DNS, 1 s refresh | resolves at start unless `resolve` (Plus) or a third-party module |
| metrics | per-cluster, per-host Prometheus stats (`/stats/prometheus`) | stub_status (a handful of counters) or an exporter / Plus API |
| tracing | OpenTelemetry tracer built in | a module |
| config changes | the same file; no reload needed for DNS changes | reload |

## Consequences

- The edge is observable per upstream and per host (the Envoy dashboard: requests, 5xx, retries, ejections, health
  check failures, overflow, connection reuse).
- Two Envoy defaults were wrong for this system and are overridden, both found by the edge tests:
  `healthy_panic_threshold` (0: never send to a known-down host) and
  `successful_active_health_check_uneject_host` (false: a gray-failing host stays ejected). Recorded in edge.md.
- Envoy's configuration is verbose; it is kept readable as one commented template, validated in CI
  (`make envoy-validate`).
- A service mesh (sidecars everywhere) was not needed: one edge tier covers north-south traffic; service-to-service
  calls stay direct (they are few: query-api's prober, the notifier's webhooks).

## Alternatives considered

- **NGINX (open source)**: simpler config and familiar, but no active health checks or ejection limits, and DNS
  re-resolution needs extra modules: the requirements above would be half met.
- **Traefik (k3s' default ingress)**: good Kubernetes integration, weaker per-host control (outlier detection, retry
  budgets) and the same config could not run in compose without its provider setup.
- **A Kubernetes Gateway API implementation**: the right shape for cloud ingress later (step 8a may adopt Envoy
  Gateway, which is this Envoy configured through Gateway resources); for now one config file for both environments
  is the simpler thing to test.
