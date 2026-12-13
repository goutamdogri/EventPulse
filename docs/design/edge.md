# The edge: Envoy (Stage 7, S7-F6)

Every client request reaches EventPulse through Envoy: in compose on `:8080` (`infra/compose/docker-compose.edge.yml`),
in Kubernetes on the `envoy` Service (NodePort 30080, host `:18080` on k3d). Why Envoy and not NGINX:
[ADR 0031](../adr/0031-envoy-over-nginx.md). Measured: `make edge-int` (`docs/generated/edge.json`).

**One config.** `deploy/envoy/envoy.yaml` is a template with only hostnames and numbers from values. The envoy chart
renders it for Kubernetes (`tpl` in its ConfigMap); `scripts/envoy-config.sh` (`make envoy-config`, run by `make up`)
renders compose's copy from the same chart with `deploy/envoy/values-compose.yaml`. `make envoy-validate` runs
`envoy --mode validate` on both renderings (CI). Envoy `v1.40.2`, the distroless image (no shell).

## Routes

| Request | Upstream | Timeout | Retry |
| --- | --- | --- | --- |
| `POST /v1/events` with `Idempotency-Key` | ingest-api | 2 s (per try 2 s) | once, only `connect-failure, refused-stream, reset-before-request`: the request cannot have reached ingest-api, and the key makes even a duplicate harmless |
| `POST /v1/events` without a key | ingest-api | 2 s | none: the client decides (it dedups by `event_id`) |
| `GET /v1/events…`, `/v1/aggregates…`, `/v1/freshness` | query-api | 10 s (per try 5 s) | once on `5xx, connect-failure, reset`, inside the cluster's retry budget (20%) |
| `/v1/admin…` | admin-api | 5 s | none; not exposed in the cloud values (port-forward only) |
| anything else (`/metrics`, `/debug`, `/healthz`) | none: 404 at the edge | | |

## Settings and why

| Setting | Value | Why | Tested by |
| --- | --- | --- | --- |
| upstream `idle_timeout` | 60 s | **below Node's `keepAliveTimeout` (65 s, packages/lifecycle)**: Envoy always closes an idle connection first, so it never sends on a socket Node is closing (the keep-alive race that shows as a 502 on a healthy upstream) | keepalive: 4 001 requests over 15 upstream connections, 0 closed by the upstream |
| `max_requests_per_connection` | 10 000 | reuse, but connections still turn over | keepalive |
| downstream `idle_timeout` / `max_connection_duration` | 300 s / 600 s | a scale-up spreads: long-lived client connections reconnect and land on new Envoy pods | config (validate) |
| `request_headers_timeout` / `stream_idle_timeout` | 10 s / 30 s | a slow or stalled client cannot hold a connection | config |
| route timeouts | ingest 2 s, query 10 s, admin 5 s | ingest answers only after the Kafka ack (p99 well under 1 s): 2 s is "something is wrong"; queries may scan | timeouts: 3 s of injected latency -> 504 at 2.002 s |
| `connect_timeout` | 1 s | in-cluster connects take milliseconds | config |
| circuit breakers | 1 024 connections / pending / requests, 3 retries, retry budget 20% | bounded: a slow upstream fills them and the edge answers 503 (`x-envoy-overloaded`) at once instead of queueing; sized above the 6a load test's concurrency, revisited there | config (overflow is step 6a's load test) |
| active health check | `GET /readyz`, every 2 s, 2 failures / 2 successes, 5 s without traffic | the services' readiness (dependencies, draining) decides; with the 8 s preStop sleep a pod leaves before it stops serving | health: a draining instance left the pool after 1.0 s, 2 001 of 2 001 requests 202 |
| outlier detection | 5 consecutive 5xx or 3 gateway failures, 10 s base ejection, at most 50% of hosts | a host can pass `/readyz` and still fail every request (a gray failure) | outlier: ejected once, the 500s stopped within 1.3 s |
| `successful_active_health_check_uneject_host` | **false** (Envoy's default is true) | with the default, the next good `/readyz` (2 s) brought the failing host back and 5 more errors ejected it again: 4 cycles in 8 s, 95 errors instead of a handful | outlier |
| `healthy_panic_threshold` | **0** (Envoy's default is 50%) | below 50% healthy hosts Envoy's default "panic" balances over all hosts, dead ones included: with one healthy instance of three in compose, two thirds of requests were connection-refused 503s. Now Envoy never sends to a host it knows is down, and answers 503 at once when none is healthy. In Kubernetes DNS lists only ready pods anyway | every test (the first run failed on it) |
| `lb_policy` | least request | spreads unevenly slow requests better than round robin | config |
| DNS | strict DNS cluster on the headless Service, refreshed every 1 s, TTL respected (the `envoy.cluster.dns` extension: the Cluster-level fields are deprecated in 1.40) | only ready pods resolve, new pods within a second | config, k3d smoke |
| `--concurrency` | 2 (compose: the container's CPU limit; Kubernetes: the pod's share) | Envoy's default is one worker per CPU of the **host** (12 here): wasted threads, and every cluster change (an ejection) must reach each worker | outlier |
| `max_request_bytes` (buffer filter) / connection buffer | 1 MiB / 1.06 MiB | ingest's own `BODY_LIMIT` is 64 KiB: between the two, the API answers 413 (with its JSON reason); above 1 MiB Envoy answers 413 without reaching it | limits: 100 KiB -> the API's 413, 1.2 MiB -> Envoy's 413 |
| codec | HTTP/1.1 and HTTP/2 cleartext (prior knowledge) on 8080 | clients that multiplex (gRPC-style, k6 h2c) | h2c: 50 concurrent streams on one connection, 50 x 202 |
| overload manager | heap 192 MiB: shrink at 90%, stop accepting at 98%; 20 000 downstream connections | Envoy degrades predictably (503) before its 256 MiB limit OOM-kills it | config |
| access log | JSON to stdout, every 5xx and 1% of the rest | errors always, never a line per request at full volume (the 2a logging policy) | edge tests read it |
| tracing | OpenTelemetry to the collector, 10% of new traces (cloud 5%); `traceparent` continued | the proxy hop is a span in the request's trace | config |
| stats / readiness | `:9902` (`/stats/prometheus`, `/ready`, `/healthz`); the admin API (`:9901`) only on localhost | Prometheus and the probes without exposing the admin API | dashboards |

**Measured overhead** (200 requests/s, `POST /v1/events`, median of 2 rounds): p50 8.36 ms direct, 8.89 ms through
Envoy (+0.5 ms); p99 is dominated by the laptop's stalls (around 70 ms to 220 ms in both modes from run to run).

**Not explained yet**: under concurrent load the outlier ejection reached its decision 1.3 s after the faulty host's
first 500 (27 errors at 50 requests/s), while a sequential probe ejects after exactly 5. `--concurrency 2` did not
change it. The errors are bounded and stop, which is what the test asserts; the delay is worth a look in step 6a's
load tests.

## In Kubernetes

The `envoy` chart: Deployment (2 replicas, HPA on CPU 2 to 4), rolling update surge 1 / unavailable 0, preStop sleep
8 s and `--drain-time-s 15`, PDB `maxUnavailable: 1`, Service `envoy` (NodePort 30080) and `envoy-metrics`
(ServiceMonitor), NetworkPolicy (8080 from anywhere, 9902 from the monitoring namespace; out to the three APIs, DNS,
the collector). The canary and the smoke test send through it. How the cloud exposes it (a NodePort behind the cloud
load balancer, or hostNetwork on edge nodes) is decided in step 8a.

## Clients and the edge

The canary (`INGEST_URL`), the smoke test (`EDGE_URL`, default `localhost:18080`) and the edge tests go through
Envoy. The Stage 0-6 k6 scripts keep their `BASE_URL` default (`localhost:8000`, ingest directly): their recorded
results were measured without a proxy, and changing the default would silently change what those experiments
measure. `BASE_URL=http://localhost:8080` runs any of them through the edge.
