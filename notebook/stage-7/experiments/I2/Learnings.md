# I2 Learnings: losing a whole node, politely and not

A node is one machine (here, one k3d container) that runs many pods at once. Losing it is different from losing one pod (I1). Many components lose a pod at the same moment, and pods with data on that machine may not be able to move. Kubernetes has two very different ways a node goes away, and they test different things:

1. **Drain (planned).** Someone cordons the node, so no new pods land on it. Then they evict its pods one at a time through the Eviction API. An eviction is refused while it would break a PodDisruptionBudget. Each evicted pod gets SIGTERM and its grace period, and its controller creates a replacement on another node.
2. **Hard stop (unplanned).** The node simply disappears: power loss, kernel panic, a spot instance taken back. Nothing gets SIGTERM.
   - For a while the control plane doesn't know. The kubelet stops sending heartbeats, and only after the **node-monitor grace period** is the node marked NotReady. Its pods are then marked not ready and leave the Services' endpoints.
   - The pods are **not** deleted yet. Every pod tolerates `not-ready` / `unreachable` for 300 s by default, and only then is it evicted and replaced.
3. In both cases, a pod whose volume can only live on that node cannot be replaced elsewhere. It waits, Pending, for the node to come back.
4. When the node returns (uncordon or restart), the waiting pods start again. Stateful ones catch up: Kafka re-replicates, Postgres replays its WAL.

See also: [I1 Learnings](../I1/Learnings.md) for what happens to a single pod (graceful vs forced termination, rebalances, at-least-once), and [Explanation.md](Explanation.md) for the purpose and predictions.

## Concepts

**Cordon.** Marks a node unschedulable (`spec.unschedulable = true`). Running pods keep running. It is the first half of a drain and is undone by uncordon.

**Eviction API and PodDisruptionBudget (PDB).** An eviction is a delete that asks permission first. A PDB says how many pods of a group may be unavailable at once (`maxUnavailable: 1`) or must stay (`minAvailable: 2`). If an eviction would break it, the API answers 429 and `kubectl drain` waits and retries, up to its timeout (300 s here). PDBs protect only against these voluntary disruptions: a hard stop ignores them completely.

**Anti-affinity and topology spread.** These are scheduling rules that put copies of the same workload on different nodes or zones. With 2 ingest-api replicas spread over nodes, one node loss leaves one replica. Without spread, both could be on the same node, and a single drain would take out the whole service (the PDB would make the drain wait for the second one to start elsewhere first). The 3 k3d nodes are in 3 zones (z1, z2, z3).

**Node-monitor grace period and NotReady.** The node controller marks a node NotReady once it has gone that long without a heartbeat (40-50 s depending on the Kubernetes version; I have not checked which k3s 1.37 uses). Until then, the dead node's pods count as Ready and stay in the Service endpoints, so a share of new connections still goes to pod IPs that no longer answer. That share is roughly the fraction of endpoints on the dead node. These connections don't get "connection refused". They hang until a timeout, which is worse.

**Taint-based eviction (tolerationSeconds 300).** A NotReady node gets the taints `node.kubernetes.io/not-ready` / `unreachable`. Pods tolerate them for 300 s by default, so a Deployment only gets its replacement about 5 min after the node died. A single-replica consumer on a dead node is therefore down for about 5-6 min, not a few seconds. That is the main reason a hard node loss recovers more slowly than a drain.

**local-path volumes pin pods.** The local storage class (`local-path`, from k3s) keeps a PersistentVolume as a directory on one node, and the volume has node affinity for that node. A StatefulSet pod bound to it (Kafka broker, ClickHouse, Redis, Postgres, pg-directory) can only run on that node. Evicted, it stays Pending. In the cloud, an EBS volume can move to another node in the same AZ, so the cloud re-run will behave differently. That is why I2 is on the list of experiments re-run in the cloud.

**Kafka without one broker.** With replication factor 3 on 3 brokers, every partition has a copy on every broker. If one broker is gone, every partition it led elects a new leader, and **every** partition is under-replicated (2 of 3 copies) until the broker is back and caught up. Writes keep working, because `min.insync.replicas = 2`. On a drain the broker gets SIGTERM and does a controlled shutdown (it hands over its leaderships first). On a stop the controller only notices after the broker's session timeout (KRaft default 9 s). During that time, producers waiting on that broker stall.

**Single replicas meet node loss.** The Redis primary and the Postgres core primary are each one pod with one local volume. Redis has Sentinel, which promotes the replica within seconds. The Postgres core has manual failover only, so if its primary is on the lost node, core Postgres is down until the node returns. ClickHouse is a single pod too: while it is down the sink cannot insert. Nothing is lost (the events wait in Kafka), but lag grows by the event rate for the whole outage.

**Recovery after the node returns.** Containers on a restarted node start again (the restart counters go up), local volumes are intact, and Kafka replays its log and re-replicates what it missed. A drained node comes back empty: evicted stateless pods stay where they were rescheduled, so the cluster ends up less balanced than it started.

## Signals and what they mean

- **Node Ready (per node, 0/1).** Shows how long a dead node still looked alive: from the stop to the first 0. A drain never changes it.
- **Node unschedulable (per node, 0/1).** The cordon. It must be 0 again after the run.
- **Pending pods (per namespace, instantaneous).** Pods that want to run but can't. A short blip means a stateless pod being rescheduled. A plateau that lasts as long as the outage means pods pinned to the lost node.
- **Ready pods per workload / per pod.** Availability. A workload at 0 is down. Compare with the placement file to know what was on the node.
- **kafka_brokers, under-replicated partitions.** Brokers in the cluster, and partitions with fewer in-sync copies than replicas. Under-replicated is about "all partitions" while a broker is gone, and goes back to 0 only after it has caught up, which can be minutes after its pod is Ready.
- **Consumer lag.** Climbs at about the event rate while a consumer, or the thing it writes to (ClickHouse), is down, then drains.
- **Ingest error ratio, responses by code, p99.** The client-facing SLI, as in I1. A stop's damage mostly shows on the client side (connections to the dead node time out), so k6's network-error and status counts matter more than the server-side ratio here.
- **Container restarts.** On a stop, the stopped node's containers count one restart each when it comes back: expected. Restarts on other nodes are not.
- **Audit and canary.** No acknowledged event may be lost in either variant. Duplicates are allowed.

## Pitfalls

- **A drain that never finishes.** An eviction that would break a PDB is refused, and the drain retries until its timeout. A PDB that can never be satisfied (for example `minAvailable` equal to the replica count) makes the injection fail and aborts the run. That is a finding about the PDB, not a broken experiment.
- **Unmanaged pods block a drain.** `kubectl drain` refuses pods that no controller owns unless `--force` is given. The runner doesn't pass it.
- **The node choice decides the result.** What breaks depends on which pods happened to be on the node: ClickHouse? the Postgres core primary? an Envoy pod? Always read the run's placement file before comparing runs. Two repeats on "the same node" may still hold different pods, because pods move after each run.
- **Pods don't move back.** After a drain run, the drained node is nearly empty and the others carry more. The next run hits a different mix unless the cluster is rebalanced by hand. That rebalancing would itself be a human action, so it happens between runs, never during one.
- **k3d is not the cloud.** All three nodes share one kernel, disk and CPU. A "node" stop doesn't remove capacity, and the local-path volumes are the opposite of cloud volumes. Both make some local results not carry over.
- **MTTR includes the fault.** `recover_within` and MTTR count from the injection, so a 6 min fault means at least 6 min of MTTR whenever the steady state broke at all. To see how fast it recovered, look at the time from the revert to the recovery.
- **The 300 s toleration and the 6 min fault are close.** Pods on a stopped node are evicted only about 15 s before the node comes back. If the node returns slightly earlier or later, the run either shows rescheduling or doesn't.
