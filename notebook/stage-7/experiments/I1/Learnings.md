# I1 Learnings: what happens when a pod dies under load

Every EventPulse component runs as pods in Kubernetes. A pod can disappear at any moment: a crash, an OOM kill, a node going away, someone deleting it. Some components are written to cope: there is a second copy, or the work is in a durable log that another copy can pick up. Others look resilient but secretly depend on one process. Killing one pod of each component while traffic flows is the plainest way to find out which is which. Here is what happens when a pod is force-deleted:

1. The API server marks the pod deleted. With `--force --grace-period=0` the kubelet kills the container with SIGKILL straight away. Nothing in the process runs: no shutdown hook, no flush, no "leaving the group" message.
2. The endpoints controller removes the pod's IP from its Service. Envoy and other clients stop sending to it once they get the update, usually within a second or two. Requests already in flight on its connections are cut off.
3. The owner (Deployment, StatefulSet or Strimzi's StrimziPodSet) sees one replica fewer and creates a replacement. It starts, passes its readiness probe and is added back to the Service.
4. What the rest of the system notices depends on the component's role. A stateless HTTP server's traffic goes to the other replicas. A Kafka consumer's partitions are reassigned in a rebalance. A Kafka broker's partitions elect new leaders. A Redis primary is replaced by Sentinel. The Postgres core primary simply comes back, because failover is manual.
5. The system has recovered when the error rate, the lag and the replicas are back where they were. A recovery that needed nobody to step in is the real goal.

See also: [Explanation.md](Explanation.md) for the purpose, the hypothesis and the predictions.

## Concepts

**Graceful vs forced termination.** A normal `kubectl delete pod` sends SIGTERM first. The process gets the pod's grace period (30 s by default) to finish in-flight requests, flush batches and leave its consumer group. Then comes SIGKILL. A forced delete skips SIGTERM, so it behaves like a crash. I1 uses the forced kind, because a crash is the case where shutdown code can't save you. Graceful shutdown has its own tests (rolling deploy, I10).

**Stateless vs stateful pod.** A stateless pod keeps nothing that isn't somewhere else (ingest-api: an event is durable only once Kafka has acknowledged it). Losing it loses only what was in flight. A stateful pod owns data or a role: a Kafka broker's log, the Redis primary's dataset, the Postgres primary's WAL. Losing it means someone else has to take over that role, or everyone waits for it to come back.

**Single point of failure (SPOF).** A part whose loss stops something that matters. One replica is the obvious kind. The hidden kind is two replicas where only one can hold the role and switching over is manual, like the Postgres core pair here. A restart can hide that, because the same pod comes back quickly.

**Acknowledged request.** For EventPulse, a 202 from ingest means "this event is durable". The ingest API answers only after Kafka acknowledged the write with `acks=all`, meaning every in-sync replica has it. So killing an ingest pod should never lose an event that got a 202. It can only fail requests that had not been answered yet. The audit checks exactly this: every 202 of the run's tenant has to show up in ClickHouse.

**Consumer group rebalance.** The partitions of a topic are shared among the members of a consumer group. When a member disappears, the group coordinator (a broker) reassigns its partitions. With SIGKILL the member never says goodbye, so the coordinator only notices after the **session timeout**: no heartbeat for 30 s (processor's `CONSUMER_SESSION_TIMEOUT_MS`) or 45 s (rule-engine). When the replacement pod joins, a rebalance starts. With a single replica, nobody reads the topic from the kill until the new member owns the partitions. Lag grows by about the event rate times that gap: 300 events/s x 40 s = 12 000.

**At-least-once and duplicates.** Consumers commit their offset after they have done the work (the sink commits after the ClickHouse insert). If a consumer dies between the insert and the commit, its replacement starts from the last committed offset and inserts that batch again. Nothing is lost, but there are duplicates, up to one batch. Duplicates are expected. Loss is not.

**Kafka leader election.** Each partition has one leader broker and followers. Producers and consumers talk to the leader. With replication factor 3 and `min.insync.replicas = 2`, losing one broker leaves 2 in-sync copies. The controller elects a new leader for the dead broker's partitions within seconds, and writes keep working. Producers that were waiting on the old leader time out and retry, which shows up as a latency spike. When the broker returns it has to catch up before it is in sync again.

**Redis Sentinel failover.** Three Sentinels watch the Redis primary. When it hasn't answered for `down-after-milliseconds` (3000 ms here), a majority agrees it is down and promotes the replica (the failover itself is bounded by `failover-timeout`, 10 s). Clients ask Sentinel for the new address. Until then, Redis commands time out. In ingest, idempotency is `IDEM_FAILURE_POLICY=open` and the limiter falls back to local limits (`LIMITER_FAILURE_POLICY=local`). A Redis outage should therefore cost latency (command timeouts until the circuit breaker opens), not errors.

**Manual Postgres failover.** The core pair is two StatefulSets. Which one is primary comes from a marker row (`core_primary`) in the directory database, and promotion is a deliberate script. So killing the primary does not fail over: the StatefulSet restarts the same node, it reads the marker, and it is primary again. The outage lasts as long as that restart.

**Steady state, MTTD and MTTR.** The steady state is a short list of checks that say "the system is healthy" (error ratio, lag, canary loss). MTTD (mean time to detect) is the time from the injection to the first alert. MTTR (mean time to recover) is the time from the injection until the steady state holds again for a window (60 s here). If the checks use a long rate window, the MTTR includes that window. A 5 min error ratio stays above its threshold for up to 5 min after a 5 s burst. That is why I1's steady state uses a 1 min ratio.

**Blast radius.** The set of things a fault is allowed to touch: here one pod in one namespace. The chaos runner refuses a fault outside it. In I1 it is tiny on purpose, so a failure points at exactly one component.

## Signals and what they mean

- **Ingest error ratio (5xx / non-4xx), instantaneous.** The server's view. A spike of a few seconds after the kill is the "brief window". It cannot see requests that died inside the killed process, or were refused before they reached a pod. Those show up only on the client side.
- **k6 status counts, cumulative per run.** The client's view: 202, 503, other 5xx, network errors (connection reset or refused, no HTTP status), and dropped iterations (k6 could not start a request on time, so the generator, not the system, was the limit). Non-202 minus 429 is "requests the client saw fail".
- **Ingest p99 latency.** Failovers (Kafka leader, Redis) show up here first: requests wait on timeouts instead of failing.
- **Available replicas / Ready pods, instantaneous.** The dip and the time until it closes is the replacement time. For a single-replica consumer, 0 means the component is down.
- **Consumer lag, instantaneous.** How far the group is behind the newest message. It rises at about the event rate while nobody consumes, then drains at the consumer's top speed minus the arrival rate. Lag that never drains means the consumer didn't come back.
- **Rebalances, a counter (take the increase).** Expect about one or two per consumer kill. Many in a row means members keep joining and leaving.
- **kafka_brokers.** 3 normally. Below 2 every write fails (min.insync.replicas), and KafkaBrokersDown pages after 1 min.
- **Postgres heartbeat writes by result.** admin-api writes to the core primary every few seconds. A gap in `ok` is the time the core primary could not take writes.
- **Canary lost, a counter (take the increase).** An independent end-to-end probe. Any increase means an acknowledged event went missing. It must stay 0.
- **Audit (accepted, stored, lost, duplicates).** The run's own end-to-end proof, computed after the run: 202s counted by k6 vs unique event ids in ClickHouse. `lost > 0` disproves the hypothesis. `duplicates > 0` is allowed (at-least-once).
- **Alerts fired.** Each component's expectation is "no page". Any page during the run means detection is either too noisy or caught a real outage. Either way the run is refuted.

## Pitfalls

- **Server-side metrics undercount a crash.** The killed process never records the requests it was handling, and requests rejected by Envoy never reach any process. The k6 counts are the honest client view.
- **Rate windows stretch recovery.** A metric over `[5m]` keeps an incident "visible" for 5 minutes. The steady state uses `[1m]`, and the recorded series use a 15 s step, so the pods-ready time has about 15 s of resolution.
- **The primary moves.** After a Redis kill the old replica is primary. Killing "the redis pod" again would hit a replica and test nothing. The run script reads the current primary every time.
- **A restart can hide a SPOF.** If the Postgres primary comes back in 20 s, the run may look fine even though nothing took over. Look at the heartbeat gap, not only at the verdict.
- **One laptop runs everything.** k3d nodes, Prometheus, k6 and the desktop share 12 cores and about 14 GB. A recovery slowed by CPU or memory pressure says more about the laptop than about the design. Keep host CPU under ~70 % and watch for unrelated restarts (OOM).
- **Carry-over between runs.** A consumer still catching up, or a broker still re-syncing, would make the next run start from a sick system. The 120 s preflight steady-state check stops that, but only for the things it checks (error ratio, lag, canary).
- **KEDA can scale during the run.** If lag passes a consumer's KEDA threshold, a second replica may start. Then recovery isn't just "the replacement came back". Look at the replicas panel.
- **One victim per run.** For ingest-api and Kafka the runner kills the first matching pod. Over 3 repeats that may be the same pod each time, which is fine for "any single pod", but it is the same placement.
