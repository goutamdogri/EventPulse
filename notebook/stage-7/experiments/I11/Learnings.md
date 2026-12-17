# I11 Learnings: autoscaling Kafka consumers

Scaling an HTTP service is simple: more pods, more requests served. A Kafka consumer is different:

- **Work is split by partition.** A group can't use more members than its topic has partitions.
- **Every change of members is a rebalance.** Partitions move, and each new owner has to get ready before it reads. For the processor that means restoring its window state from a checkpoint and replaying what came after.
- **The right signal is lag, not CPU.** A consumer that waits on a database looks idle on CPU while its backlog grows.

So a consumer autoscaler can waste work: it can scale up too late, scale down too early, flap between the two, or start pods that get no partition. I11 tries the processor's KEDA settings against bursts of lag to see which of these happen and what they cost.

See also: [docs/design/autoscaling.md](../../../../docs/design/autoscaling.md) (how the thresholds were chosen) and [Explanation.md](Explanation.md) for the purpose and predictions.

## Concepts

**KEDA and the HPA.** KEDA doesn't scale pods itself. For each ScaledObject it creates an HPA (`keda-hpa-processor`) and feeds it a metric, here the consumer group's lag.
- The HPA wants `ceil(lag / lagThreshold)` replicas.
- KEDA's `limitToPartitionsWithLag` caps that at the partitions that have lag, and `maxReplicaCount` caps it at the partitions (6).
- KEDA polls the lag every `pollingInterval` (15 s).

**Scale-down speed is the HPA behavior, not the cooldown.** `cooldownPeriod` is how long KEDA waits before scaling to zero. With `minReplicaCount: 1` the processor never goes to zero, so the cooldown does nothing. How fast it scales down is set by the HPA behavior KEDA writes:
- **Normal:** a 300 s stabilization window (it uses the highest wish of the last 5 minutes) and at most one pod a minute.
- **Scale-up:** immediate, up to +100 % or +4 pods every 15 s.

**Flapping.** If scale-down is fast, the replica count follows every dip in lag. A bursty load then means up, down, up, down. Each change costs a rebalance and a restore, and the next burst finds too few pods again. The stabilization window is the fix: hold the pods while bursts are still coming.

**Pausing a consumer.** KEDA's `autoscaling.keda.sh/paused-replicas: N` annotation freezes the Deployment at N replicas, and KEDA stops scaling. N = 0 stops reading, so lag grows by the input rate. Removing it hands control back to the HPA. The chaos `scale` injector uses the same annotation, which is how drain-8 runs more replicas than the chart allows.

**More replicas than partitions.** Each partition belongs to exactly one member. With 8 members and 6 partitions, 2 members get nothing and sit idle; they still join the group, so they still take part in every rebalance. The chart refuses `maxReplicaCount` above the partitions for this reason.

**Partition-bound throughput.** With one pod per partition, the drain rate is limited by:
- how fast one pod handles one partition;
- the start-up of each pod (image, connections, checkpoint restore);
- whatever is downstream: Kafka produce to aggregates.out, Postgres for checkpoints, the sink after it.

So "6x the pods" isn't "6x the drain speed", least of all for a backlog that one pod clears in under a minute.

**Downstream pressure.** More processor pods mean more Postgres clients (checkpoints through PgBouncer) and a faster flow of aggregates to the sinks. If PgBouncer clients start waiting, or ClickHouse insert time grows, scaling up moved the bottleneck instead of removing it.

## Signals and what they mean

- **Processor lag and its slope after a resume.** The drain speed. The time to fall below 5 000 is `drain_s`.
- **Replicas vs KEDA's desired replicas.** Desired moving and replicas following it. Zig-zags between bursts are flapping. Zeros are the pauses.
- **Throughput (events merged per second).** Peaks during a drain. If drain-8 ≈ drain-6, the extra replicas added nothing.
- **Rebalances.** Count per scale event. More scale events mean more rebalances.
- **Partitions per pod.** Pods at 0 are idle consumers.
- **Restores and replay.** The start-up work every partition move costs.
- **PgBouncer waiting clients and ClickHouse insert p99.** Downstream feeling the scale-up.

## Pitfalls

- **The pause itself is a scale event.** Each pause takes the processor to 0 and back, in every cell. Compare cells, don't count pauses as flapping.
- **KEDA restarts from 1 after a pause.** With the target at 0 replicas, the HPA is off. KEDA first brings it to `minReplicaCount`, then the HPA scales from there, so the first seconds after a resume always run on one pod.
- **A small backlog drains before help arrives.** One pod clears ~3 700 events/s. A 30 000 backlog is gone in ~10 s, about as long as KEDA takes to poll and a pod takes to start. That's why the normal lagThreshold is 75 000.
- **`limitToPartitionsWithLag`.** Six partitions all get lag from a pause, so it caps nothing here. With a skewed backlog it would.
- **Laptop CPU.** 8 pods restoring at once share 12 cores with Kafka, Postgres, ClickHouse and k6.
- **Not covered here:** the hypothesis's "HPA on CPU misjudges an IO-bound service". It would need a CPU-scaled consumer, and every consumer here scales on lag.
