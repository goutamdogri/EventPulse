# I9 Learnings: how probes can make an outage worse

Kubernetes probes let the kubelet ask a container "are you alive?" and "can you take traffic?" They're meant to make the system heal itself: restart what's stuck, hide what isn't ready yet. But a probe is also an automated action that runs on every pod at the same time. A wrong probe turns a small problem into a big one:

- **An aggressive liveness probe** (short timeout, one failure) restarts pods that are only busy. Their load moves to the other pods, which get busier and get restarted too.
- **No readiness probe** sends traffic to a pod as soon as its process runs, before it has connected to its dependencies, so the first requests fail.
- **A liveness probe that checks a dependency** restarts every pod when the dependency has a blip. Restarting doesn't fix the dependency, and the pods come back into a crash-loop back-off, so they recover later than they would have without the probe.

I9 tries each of these on ingest-api under load, each next to a control.

See also: [I4 Learnings](../I4/Learnings.md) (what a Kafka partition does to ingest-api with the normal probes) and [Explanation.md](Explanation.md) for the purpose and predictions.

## Concepts

**Three probes, three questions.**
- The **startup probe** asks "has it finished starting?". The other two probes only run after it has passed.
- The **readiness probe** asks "should it get traffic?". A failure removes the pod from the Service's endpoints. Nothing is restarted.
- The **liveness probe** asks "is it stuck beyond repair?". A failure (`failureThreshold` times in a row) makes the kubelet kill and restart the container.

ADR 0030 sets EventPulse's rule: readiness checks dependencies (ingest-api's `/readyz` includes Kafka), liveness checks only that the process answers (`/healthz`, no dependencies).

**Probe timing.** `periodSeconds` is how often the probe runs, `timeoutSeconds` how long the kubelet waits for an answer, and `failureThreshold` how many failures in a row count.
- The normal liveness (10 s, 2 s, 3) needs ~30 s of a stuck process before it restarts anything.
- The aggressive one (2 s, 1 s, 1) restarts after a single answer slower than 1 s.

**Why a busy Node process misses probes.** `/healthz` is answered by the same single-threaded event loop that handles the events. If the loop is busy (a burst of requests, a long GC, JIT compiling a cold process), the probe's request waits in line like any other. Event-loop lag above the probe timeout means a failed probe, even though nothing is broken.

**Restart cascades.** With two pods, restarting one moves all its load to the other, which is now twice as busy. Its event-loop lag rises and it may miss a probe too. The restarted pod comes back cold (JIT not warmed up, new connections), so it's slow at first and may fail again. The HPA adds pods, but new pods are cold too.

**CrashLoopBackOff.** After a container restarts a few times, the kubelet waits longer before each new start: 10 s, 20 s, 40 s… up to 5 minutes. The back-off protects the node from tight restart loops. But it also means that once the cause is gone, a pod may still be waiting out its back-off, so recovery takes longer than the outage.

**Readiness and cold pods.** Without a readiness probe a pod counts as ready as soon as its startup probe passes (here `/healthz`, i.e. the HTTP server listens). ingest-api's `/readyz` also waits for the Kafka producer to connect. Without it, the first requests to a new pod can arrive before the producer can send, and fail or wait. Old pods still leave the endpoints when they terminate, so only new pods are affected: at every rollout and every HPA scale-up.

**Pod network namespace survives a container restart.** A container restart keeps the pod and its network namespace. iptables rules added there (the partition) still apply to the restarted container. Only a new pod, from a rollout or the HPA, starts without them.

## Signals and what they mean

- **Restarts by pod.** 0 in a healthy run. Steps that come with probe failures are liveness kills. Steps on all pods at once are a storm.
- **Probe failures by type.** Liveness failures are the cause of the restarts. Readiness failures only take traffic away.
- **CrashLoopBackOff.** Containers waiting to start again. If it's above 0 after the cause is gone, recovery is limited by back-off, not by the system.
- **Ready vs total pods.** Ready 0 with total ≥ 2 is a storm or a dependency outage. Total rising is the HPA.
- **Event-loop lag p99 vs 1 s.** If it crosses the aggressive timeout, the aggressive probe will fail.
- **Ingest responses by code.** 5xx/503 from inside ingest-api at a rollout, with no readiness probe, means cold pods answering.
- **Edge responses.** Envoy's own 503s mean no ready pod at all.
- **Recovery after the fault.** For the blip cells, compare the time from the heal to recovery: normal probes vs dependency liveness. The difference is what the liveness probe cost.

## Pitfalls

- **The rollout is part of every cell.** Each override is a rolling restart, and so is the rollback. Compare with the control's rollouts before blaming a probe.
- **The startup probe protects the first seconds.** Liveness only starts after the startup probe passes, so a pod isn't killed while it's starting. The danger is the first minutes after startup, while it's still cold.
- **400 events/s may be too easy.** At ~270m a pod the event loop is far from busy, so the aggressive probe may never fail. That's why the 1200 events/s cell exists.
- **The HPA changes the picture at 1200 events/s.** It adds pods within a minute. A storm may start before the HPA helps, or not at all.
- **`/readyz` as a liveness path is a stand-in.** A real dependency-checking liveness check in the code behaves the same way, but its timeout and caching may differ.
- **Kubelet probe metrics may not be scraped.** Without `prober_probe_total`, the restarts and the probe settings are the only evidence of why a pod was killed.
