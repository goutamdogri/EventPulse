# I10 Learnings: stopping a pod without hurting anyone

Every rollout, scale-down, node drain and eviction stops pods. Stopping a pod well is one of the main things zero-downtime deploys depend on. A pod that stops badly can cut requests in half, or leave Kafka partitions that nobody reads for half a minute, at every single deploy. I10 takes the two protections EventPulse has away, one at a time, to see what each is worth:

- **preStop sleep**, which keeps an API pod serving while the rest of the system learns it's leaving;
- **a drained, clean shutdown**: finish the in-flight work, commit, leave the consumer group, then exit.

See also: [I9 Learnings](../I9/Learnings.md) (probes, the readiness side) and [Explanation.md](Explanation.md) for the purpose and predictions.

## Concepts

**What happens when Kubernetes stops a pod.** Two things start at the same time, and nothing orders them:

1. The kubelet runs the container's preStop hook and then sends SIGTERM.
2. The endpoints controller removes the pod from the Service. kube-proxy and Envoy hear about it a little later, from under a second to a few seconds for a DNS-based Envoy cluster.

So right after the stop begins, traffic can still arrive. If the process stops listening at once, that traffic hits a closed port or a closed connection. When `terminationGracePeriodSeconds` (40 s here) runs out, the kubelet sends SIGKILL.

**preStop sleep.** Stage 7 step 9 set an 8 s sleep before SIGTERM. The pod keeps serving normally while the removal reaches Envoy, and only then starts shutting down. Without it, SIGTERM arrives while Envoy still sends requests.

**The drain (EventPulse's lifecycle package).** On SIGTERM:

1. `/readyz` starts answering 503.
2. The registered shutdown phases run in order, each with a timeout: stop accepting, finish in-flight requests, flush the Kafka producer, commit and leave the consumer group, close the pools.
3. The process exits.

`SHUTDOWN_DEADLINE_MS` (25 s) is the global limit. Setting it to 1 ms makes the process exit almost at once, before any phase runs. That's what a crash at shutdown, or a process that ignores SIGTERM and gets SIGKILL, looks like.

**What Envoy retries.** The edge retries `connect-failure`, `refused-stream` and `reset-before-request`, once. A request sent to a pod that has stopped listening is retried on another pod. A request already on a connection that the pod closes mid-way is not, because Envoy can't know whether it was processed. The client gets a 503.

**A consumer's clean leave.** A Kafka consumer in a group owns some partitions. On a clean shutdown it commits its offsets and sends LeaveGroup, so the coordinator rebalances at once and another member takes the partitions within a second or two.

If it just exits:

- The coordinator only notices when the session timeout (`CONSUMER_SESSION_TIMEOUT_MS`, 30 s) passes without a heartbeat.
- Until then its partitions belong to a dead member, and nobody reads them.
- When they're reassigned, reading restarts from the last committed offset, so everything after it is read again.

**Duplicates and why the audit may not see them.** Events read again after an unclean exit are duplicates inside the pipeline. The processor dedups by tenant and event id per partition (`ep_processor_duplicates_total` counts the skips), and the ClickHouse sink dedups too. So "duplicates" can be real work done twice without a single duplicate row at the end.

**Rebalance storm.** In a big group, members that come and go one after another, each with a 30 s wait, can keep the group rebalancing for minutes. With one processor replica there is only one member to lose, so a real storm needs more members than this cluster runs at 300 events/s.

## Signals and what they mean

- **Edge 5xx and k6 failed requests.** What users actually lost. Compare per cell with api-control.
- **Envoy upstream resets with an active request.** The pod closed a connection while a request was on it: the signature of no drain.
- **Connect failures and retries.** Envoy picked a pod that had stopped listening. Retries usually hide these from users.
- **Ingest 503s.** The pod answered while draining. With preStop these are rare, because Envoy already stopped sending.
- **Processor partitions held < 6.** Orphaned partitions. Their duration is the gap a clean leave avoids.
- **Processor lag.** Grows by about 300 events/s while partitions are orphaned or the new pod restores checkpoints.
- **Duplicates skipped.** Events read again after an exit without commit.
- **Rebalances.** Two or three per stop is normal (revoke, assign). Many in a row is a storm.

## Pitfalls

- **The pod's own spec decides its shutdown.** The override's rollout stops the old, normal pods. Only the kills and the rollback stop the changed ones. Looking at the first rollout would show nothing.
- **A rollout starts the new pod first** (maxSurge 1). For the processor, a new member joins before the old one leaves. A pod kill makes the new pod only after the old one is gone, so the gap includes the start-up.
- **1 ms deadline vs SIGKILL.** Both skip the drain, but `SHUTDOWN_DEADLINE_MS=1` exits with code 1 right after SIGTERM, while SIGKILL comes only after the grace period. Here the exit is at once, which is the harsher case.
- **The processor restores checkpoints before consuming.** Some lag after any processor stop is normal, so compare with proc-control.
- **One processor replica.** The "storm" part of the hypothesis needs more members. KEDA keeps one at this load.
- **Local timings.** Envoy's endpoint update speed and pod start times on a laptop differ from the cloud.
