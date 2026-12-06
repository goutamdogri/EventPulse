# ADR 0030: Probe and shutdown policy

- **Status:** Accepted for Stage 7.
- **Date:** 2026-12-06
- **Author:** Goutam Dogri
- **Stage:** 7, step 3b (S7-F2)
- **Affects:** every service chart (the `ep-service` library), packages/lifecycle (step 1b: `/healthz`, `/readyz`,
  the shutdown phases), the rolling deployment of step 9

## Context

Step 1b gave every service two endpoints and an ordered shutdown (packages/lifecycle):

- `/healthz`: the process is alive and its event loop answers. No I/O, no dependency check.
- `/readyz`: the service can do its work now: its dependencies answered in the background checks (Kafka joined,
  ClickHouse pinged, the pools usable), and it is not shutting down.
- On SIGTERM: readiness turns false, in-flight work drains (HTTP requests, the consumer's batch and commit, the
  producer's flush, traces), then exit 0, all within `SHUTDOWN_DEADLINE_MS` (default 25 s).

Kubernetes acts on probes differently: a failed **liveness** probe restarts the container, a failed **readiness**
probe removes the pod from its Service's endpoints, and a **startup** probe holds the other two until it passes once.
Getting this wrong is a classic way to turn one slow dependency into a whole-fleet outage.

## Decision

| Probe | Path | Timing (default) | Why |
| --- | --- | --- | --- |
| startup | `/healthz` | every 2 s, 30 failures (60 s) | a cold start (Kafka join, schema registry, pools) must not be killed by liveness |
| readiness | `/readyz` | every 2 s, 3 failures | out of rotation within ~6 s when a dependency fails, back as soon as it recovers |
| liveness | `/healthz` | every 10 s, 3 failures | restart only a process that is truly stuck (its event loop does not answer for 30 s) |

1. **Liveness never checks a dependency.** It is always `/healthz`; the chart refuses any other path at render time.
   If liveness checked Postgres, a Postgres outage would restart every pod of every service at once, losing their
   caches, rejoining every consumer group (a rebalance storm) and turning a database blip into a pipeline outage.
   A dependency failure is readiness's job: the pod stays up, stops taking traffic and recovers by itself.
2. **Readiness does no I/O in the request.** `/readyz` reads the results of background checks (step 1b), so a probe
   is cheap and never times out because a dependency is slow.
3. **preStop sleeps 8 s before SIGTERM reaches the process.** Endpoint removal travels through the API server to
   kube-proxy (and Envoy, step 5) asynchronously; without the sleep a pod can be sent new connections after it began
   to shut down. The sleep is the kubelet's own `sleep` action: the distroless images have no shell or `sleep` binary.
4. **`terminationGracePeriodSeconds` > preStop + `SHUTDOWN_DEADLINE_MS`** (default 40 > 8 + 25), enforced at render
   time: otherwise the kubelet SIGKILLs a pod that is still draining, which is exactly the loss step 9 tests for.
5. **Consumers are probed the same way**: their health port answers `/healthz` and `/readyz`; readiness reflects the
   group join, so a pod that lost its brokers leaves no Service endpoint (consumers have none that matters) but shows
   as not ready, which is what the smoke test and the dashboards read.
6. **Rolling updates keep capacity**: `maxSurge: 1, maxUnavailable: 0`, and a PodDisruptionBudget of `maxUnavailable:
   1` on every service (never 0: it would block node drains forever; the chart refuses 0 too).

## Consequences

- A dependency outage shows as not-ready pods and 503s from the edge, not as restarts. The `ep_*` dependency metrics
  and the burn-rate alerts (4a) find the cause; restart counts stay meaningful (a restart means a crash or a stuck
  loop).
- A shutdown takes up to 33 s per pod (8 s sleep + up to 25 s of drain); a rolling update of N pods takes about N x
  (startup + 8 s) with surge 1. Step 9 measures it under load.
- Changing a probe path or loosening the grace period needs a chart change that fails the guardrail tests first
  (`deploy/helm/ingest-api/tests/guardrails_test.yaml`).

## Alternatives considered

- **Liveness on `/readyz`** (one endpoint for both): rejected, see 1.
- **No liveness probe at all**: defensible (a crashed process exits by itself), but a deadlocked event loop would then
  never be restarted. With the 30 s window and no I/O it is cheap insurance.
- **Longer readiness failure threshold**: slower to drain traffic from a pod that lost its database; 6 s matches the
  dependency checks' own period.
