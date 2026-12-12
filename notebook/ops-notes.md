# Ops notes

Operational lessons, one section each. Stage 7 starts the file. Each section answers one of the stage's self-test
questions: liveness vs readiness, a rolling update, KEDA and partitions, burn rate vs CPU alerts, node death, the
postmortem.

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

## A rolling update, one pod at a time (Stage 7, S7-F5)

What happens when `helm upgrade` changes ingest-api's image, and which setting keeps each moment from failing a
request (the full table, R1 to R8: [deployment.md](../docs/design/deployment.md#why-zero-downtime-needs-several-cooperating-settings-step-9)).

1. **A new pod is created first** (`maxSurge: 1, maxUnavailable: 0`). Capacity never drops below the replica count.
   The quota leaves room for that surge pod, or the rollout would stall Pending.
2. **It gets no traffic until it can serve.**
   - The startup probe covers the slow start.
   - Readiness turns true only once the Kafka producer is connected.
   - Envoy learns the new endpoint through DNS (TTL 5 s) and its active health check.
3. **Only then is an old pod chosen to go.** Kubernetes removes it from the Service endpoints and, at the same moment,
   runs its `preStop` sleep of 8 s. The process does not know yet. The sleep covers the time Envoy still has the old
   address: DNS TTL 5 s + propagation + margin. Without it, Envoy sends requests to a pod that is already closing.
4. **SIGTERM.** The pod:
   - turns `/readyz` to 503;
   - answers each in-flight request with `Connection: close`;
   - closes idle keep-alive connections;
   - flushes the micro-batcher, so every 202 already sent is in Kafka.
5. **Exit before the grace period** (40 s > 8 s preStop + 25 s shutdown deadline). A SIGKILL would cut a request or a
   consumer's final commit.
6. **The rest of the edge holds:**
   - Envoy's upstream idle timeout (60 s) is shorter than Node's keep-alive (65 s), so Envoy never reuses a connection
     Node just closed;
   - for ingest, Envoy retries only failures that prove the request never reached the app (connect failure, refused
     stream, reset before request). Retrying a POST that the app may have processed would duplicate it.

Consumers roll the same way, with their own step 4:

- leave the group after a final commit (the processor checkpoints on revoke);
- the survivors rebalance (eager assignment: everyone pauses);
- the cost is a bounded re-read, never a loss.

Each setting alone looks sufficient. Only all of them together are: `make rollout-config-check` checks the rules on
every rendered environment, and `make rollout-audit` proves them under load.

## KEDA and partitions (Stage 7, S7-F4)

**A Kafka partition has exactly one consumer in a group.** Six partitions means at most six busy consumers; a seventh
replica is assigned nothing and sits idle while costing a pod.

**So `maxReplicaCount` is the topic's partition count**, passed by helmfile from the same numbers that create the
topics. A chart value above it fails `helm template` ("maxReplicaCount 12 exceeds the 6 partitions of events.raw").
To scale further you add partitions, which reshuffles keys, so it is a planned change, not an autoscaler setting.

**Lag, not CPU, is the signal for consumers.** A sink waiting on ClickHouse inserts uses little CPU while falling
behind. KEDA runs `ceil(lag / lagThreshold)` replicas, and `limitToPartitionsWithLag` caps that at the partitions that
actually have lag: a burst on two partitions never starts six pods.

**Every scale step is a rebalance.** Every member pauses while partitions move, and the processor restores window
state from checkpoints for each partition it receives. Hence:

- the slow scale-down: a dip in load does not take away capacity needed again a minute later;
- consumers whose rebalance is expensive (stateful ones) scale less eagerly.

**Scaling a consumer does not scale its downstream writes.** A partition has one owner, so six sink pods still make
at most six concurrent inserts per role. Postgres connections do grow with replicas, which is why PgBouncer pools
bound them ([autoscaling.md](../docs/design/autoscaling.md)).

**Not everything scales.** The rule engine could only use KEDA once it became partition-parallel (ADR 0032): one
leader cannot be scaled. The outbox relay, partition-maint and tenant-migrator are singletons with a leader lock;
more replicas are standbys, not throughput.

## Why page on burn rate, not CPU (Stage 7, S7-F9)

**CPU is a cause; users feel symptoms.**

- High CPU with every request answered fast is fine: the HPA is about to add a pod. Paging on it wakes someone for
  nothing.
- Low CPU while every request fails is an outage: ingest answering 503 because Kafka is unreachable uses almost no
  CPU. A CPU page never fires there.

**A burn rate asks the user's question directly:** how fast are we spending the error budget the SLO allows?

- 1× spends the 30-day budget in exactly 30 days.
- 14.4× spends 2 % of it in one hour, which is worth waking someone for.
- Each alert needs the rate above its factor over a long window (it is real) and a short one (it is still happening,
  so it resolves soon after the errors stop).
- A minimum event count keeps one failed request at 03:00 from being "100 % errors".

What is left for the causes (CPU, memory, lag, restarts) is `info` or `ticket` alerts that annotate the dashboards,
so the person paged by the burn rate sees where to look. `alerts.md` lists both kinds, and every page links a
runbook. The one exception to "symptoms only" is an acknowledged event lost: there is no budget for it, so any loss
pages.

## Node death: what recovers on its own (Stage 7, chaos I2)

When a node stops (on a laptop, `docker stop k3d-eventpulse-agent-N`; in the cloud, a spot interruption):

- **The control plane notices slowly by design.** The node turns NotReady after the node controller's grace period.
  Its pods are evicted only after the default 300 s `not-ready` / `unreachable` toleration (the charts set no shorter
  one). A spot interruption is faster: the termination handler drains the node on its 2-minute notice, before it
  dies.
- **Stateless services (APIs, consumers, Envoy):**
  - the other replicas carry the load at once: the Service drops the dead endpoints as their readiness stops
    answering;
  - Envoy's outlier ejection stops sending to them sooner;
  - replacements start on the surviving nodes after the eviction, and the HPA or KEDA adds more if load needs it.
- **Kafka (3 brokers, RF 3, `min.insync.replicas` 2):**
  - partitions led by the lost broker elect a new leader from the in-sync replicas;
  - `acks=all` writes go on with two of three replicas, so nothing acknowledged is lost;
  - losing a second broker stops writes (503s), never silently.
- **Postgres core pair:** a lost replica just stops streaming. **A lost primary does not fail over by itself**: the
  role comes from the directory marker, and `scripts/k8s/pg-failover.sh` is a human decision (runbook `failover.md`).
  The data plane keeps accepting events (ingest needs only Kafka and its caches).
- **Redis "ep-main":** Sentinel (quorum 2 of 3) promotes the replica by itself; clients follow it.
- **Volumes:**
  - locally, `local-path` binds a PVC to its node: a stateful pod on the dead node waits for that node to come back.
    That is acceptable on a laptop and is the reason every stateful system tolerates restarting in place;
  - in the cloud, EBS volumes are zonal: the pod can move to another node in the same zone.

The rule of thumb is that stateless services, Kafka leadership and Redis recover on their own, while the Postgres
primary and node-bound local volumes need a person or the node. Chaos I2 (drain, then hard loss) measures the times.

## The postmortem (Stage 7, S7-F11)

*To be written from the first real postmortem* (`docs/postmortems/`). It records three things in a few lines: what
failed, how long it took to detect and mitigate (from `tools/incident timeline`), and the action item that matters
most. The process is in [docs/runbooks/incident-response.md](../docs/runbooks/incident-response.md).
