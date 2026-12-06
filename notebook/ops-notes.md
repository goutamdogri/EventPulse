# Ops notes

Operational lessons, one section each. Stage 7 starts the file.

## Why a liveness probe must not check the database (Stage 7, S7-F1)

**Liveness answers one question: is this process broken in a way only a restart fixes?** A deadlock, a wedged event
loop, a corrupted in-memory state. If the answer is yes, killing the process helps. Readiness answers a different
question: should traffic be sent here right now?

**A database outage is not something a restart fixes.** The process is fine; the database is not. Restarting the
process cannot bring Postgres back, and it costs something:

- **Every replica fails the same check at the same moment.** One shared dependency goes down, so every pod's liveness
  probe fails together, and the orchestrator restarts all of them at once. A partial outage (the database is slow)
  becomes a total one (no API pod is up).
- **Restarts make the dependency's recovery harder.** Each restarting pod runs its startup: new connection pools, cache
  warm-ups, schema lookups. When the database comes back, it is hit by every pod reconnecting at the same time: a
  thundering herd, right when it is weakest. If the database fails again under that load, the cycle repeats: a restart
  storm.
- **State is lost for nothing.** In-flight requests are cut, the micro-batcher's queue and the sink's buffered batches
  must be re-read from Kafka, and the processor rebuilds window state from its checkpoints. All of that is waste when the
  process itself was healthy.
- **Recovery gets slower, not faster.** A process that stayed up reconnects in one retry (its pool's backoff). A
  restarted one first waits for CrashLoopBackOff (10 s, 20 s, 40 s... up to 5 minutes), so it comes back minutes
  after the database did.

**What readiness does instead.** `/readyz` returns 503 while a critical dependency is down. The load balancer (the
Kubernetes Service's endpoints) stops sending new requests to that pod. The pod keeps running: its pools keep retrying,
its caches stay warm. When the dependency returns, readiness returns to 200 within one check interval and traffic flows
again, with nothing restarted. Readiness can be wrong for a moment without damage: the worst case is that a request is
briefly not routed. Liveness being wrong kills the process.

**And only the dependencies the service cannot work without.** Readiness is not "every connection is up". ingest-api
keeps accepting events with Postgres down: API keys and tenant config come from caches, and the 202 depends only on
Kafka. So Postgres is not part of its readiness; Kafka (producer connected, breaker closed) is. query-api cannot answer
without ClickHouse, so ClickHouse is in its readiness and Postgres is not. A dependency that degrades a feature without
stopping the service belongs in metrics and alerts, not in readiness: a readiness probe that takes a working service out
of rotation is an outage of its own.

**What EventPulse does (packages/lifecycle).**

- `/healthz` returns 200 while the event loop runs: no check, no I/O, no `await`. If the event loop is wedged, the probe
  times out, and that is exactly the failure a restart fixes.
- `/readyz` is computed from named checks. Checks that need I/O (`SELECT 1`, a ClickHouse ping) run in the background
  every 2 s with a timeout, and `/readyz` reads the cached result, so a hanging database never hangs the probe either.
  The body lists every check and why it fails.
- Shutdown turns readiness false first, so traffic moves away before anything closes.

**Proof (tests/lifecycle/test/liveness.e2e-spec.ts).** Six services run against the test databases through Toxiproxy.
Cutting PgBouncer and then ClickHouse:

- `/healthz` stays 200 and answers in well under 250 ms on all six.
- `/readyz` turns 503 only on admin-api and outbox-relay (Postgres) and on query-api and sink-clickhouse (ClickHouse).
- Every service is ready again once the dependency is back, and none restarted.

**The probe settings follow from it (step 3b):** liveness with a generous `failureThreshold` (it must only trip on a
truly stuck process, never on a slow GC pause under load), readiness with a short period (it should follow dependencies
quickly), and a `startupProbe` so a slow start (checkpoint restore, schema lookup) is not mistaken for a dead process.
