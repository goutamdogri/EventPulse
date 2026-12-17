# I8 Learnings: what CPU and memory limits really do to a Node service

Kubernetes lets each container have **requests** (what the scheduler reserves for it) and **limits** (a hard cap the kernel enforces). They sound similar, but they fail in very different ways:

- **A CPU limit doesn't kill anything.** It makes the container wait. The waits are short (fractions of 100 ms) and only happen in bursts, so averages hide them while tail latency shows them.
- **A memory limit kills.** If the container's memory would go over it, the kernel's OOM killer ends the process. For Node, the V8 heap setting decides whether it crashes on its own first or gets killed by the kernel.

I8 puts low CPU limits and a small memory limit on ingest-api under load, and compares them with a control that only does the same two rolling restarts.

1. The limit is applied: a new pod spec, so a rolling restart.
2. Under load, the CPU-limited pod uses its quota early in each 100 ms period and then waits for the next one (throttling). Requests that arrive during the wait are delayed.
3. The memory-limited pod grows toward its limit. Either V8 collects harder to stay under its heap limit, or the total (heap + everything else) crosses the container limit and the kernel kills it.
4. Users see a higher p99 (CPU), or a short gap and errors while a killed pod restarts (memory).
5. The rollback removes the limits: a second rolling restart.

See also: [I6 Learnings](../I6/Learnings.md) (CPU contention without limits) and [Explanation.md](Explanation.md) for the purpose and predictions.

## Concepts

**CFS quota and period.** Linux enforces a CPU limit with the CFS bandwidth controller.
- The container gets a quota per **period** of 100 ms: a 300m limit means 30 ms of CPU time per 100 ms, summed over **all** its threads.
- Once the quota is used, every thread of the container stops until the next period starts.

A Node process isn't one thread: the main event loop, GC helper threads, libuv's thread pool and librdkafka's threads can all run at the same time. A burst of parallel work (a batch flush during a GC) can use the 30 ms in 10-15 ms of wall time, and then the whole process freezes for the remaining 85-90 ms.

**Why the average looks fine.** CPU usage is reported as a rate over 15 s to 1 min. A pod using 210m on average with a 300m limit is at 70 %, which looks comfortable on a dashboard. But it may be using 100 % of its quota in many 100 ms periods and almost nothing in others. The waits happen inside those full periods, and only `container_cpu_cfs_throttled_periods_total` shows them.

**Throttling hits the tail, not the median.** Most requests are handled while quota is left, so the median barely moves. The unlucky requests arrive just after the quota ran out and wait up to the rest of the period, ~70 ms with a 300m limit. That's why throttling shows up as p99 spikes, and why the ingest-latency SLO (50 ms) is the first thing to break.

**Requests, limits and the HPA.** Kubernetes requires `limit >= request`, so a low CPU limit needs a low request too. The HPA measures CPU as a share of the **request**, so lowering the request makes the HPA think the pod is busier and add pods. That would hide the throttling by spreading the load. I8 turns the HPA off to see the limit on its own. ADR 0029 is the reason EventPulse normally sets **no** CPU limit: throttling hurts p99 more than a noisy neighbour does.

**Memory limit, working set and the OOM killer.** The kernel counts the container's **working set** (roughly: memory it can't easily give back) against the limit. When an allocation would go over it, the kernel kills a process in the container (`OOMKilled`, exit code 137) and the kubelet restarts it. There's no warning and no graceful shutdown: in-flight requests on that pod fail.

**The V8 heap limit.** Node's garbage-collected heap has its own cap, `--max-old-space-size`. Near the cap, V8 runs full GCs more often. If live objects still don't fit, the process aborts with "JavaScript heap out of memory" (exit code 134, reason `Error`). Everything outside the heap isn't covered by this cap: Buffers, librdkafka's buffers, compiled code, thread stacks. So the container needs room for heap + non-heap.

**heapPercent: a guardrail in the chart.** EventPulse's Helm chart sets `--max-old-space-size` to a share of the memory limit (`heapPercent`, default 75 %, allowed 10-90 %). It can't be set by hand. So the PRD's misconfiguration, "a memory limit below the Node heap setting", **can't be built** with this chart. The closest is heapPercent 90, where the heap may use 144 MiB of a 160 MiB limit and only ~16 MiB is left for everything else.

**Rollouts are a fault of their own.** Every resource change is a new pod spec, so the pods are replaced. New pods start cold: JIT not warmed up, new Kafka connections, empty caches. That can cause a short p99 bump of its own. The control cell measures exactly this, so it isn't blamed on the limits.

## Signals and what they mean

- **Throttled periods share.** 0 means no throttling (or no CPU limit at all: then the series doesn't exist). 20-50 % with average CPU at 70 % is the hypothesis's "throttling while average CPU looks fine".
- **CPU per pod vs limit.** The average. Compare it with the throttled share: a big throttled share at a modest average means bursty demand.
- **p50 vs p99.** p99 up a lot and p50 up a little means throttling. Both up a lot means the pod is simply too small (it can't keep up on average).
- **Event-loop lag p99.** Node's own view of the waits: a throttled process can't run its loop. Roughly matches the extra p99.
- **Memory working set vs limit.** The distance to the OOM kill. A sawtooth reaching the limit, then dropping to the start value, means OOM kills and restarts.
- **Heap used vs heap limit.** If the heap is near its cap, V8 works hard (GC time up). If the working set hits the container limit while the heap is well under its cap, the memory is outside the heap.
- **Last termination reason.** `OOMKilled` means the kernel killed it at the container limit. `Error` (exit 134) means V8 gave up at its heap limit.
- **GC time.** Higher with a smaller heap: more frequent collections cost CPU, and with a CPU limit too, that CPU is more throttling.
- **Edge 503s, ready replicas.** A killed pod leaves the Service until it restarts. With 2 pods and the HPA off, one OOM halves the capacity for a moment, and two at once is an outage.

## Pitfalls

- **The control matters.** Each run has two rollouts. Without the control, a p99 bump at the override or the rollback looks like an effect of the limit.
- **CFS metrics exist only with a limit.** `container_cpu_cfs_periods_total` has no series for a container without a CPU limit. "No data" in the control and memory cells means no limit, not zero.
- **The HPA would hide it.** With the HPA on, the CPU cells would grow to 4-6 pods and the throttling would mostly go away. That's a valid finding for production, but a different experiment.
- **Averages over 1 min vs periods of 100 ms.** No dashboard rate can show a 100 ms freeze directly. The throttled share and the latency histogram are the only evidence.
- **Memory depends on load and time.** Working set grows with in-flight requests, batch sizes and Kafka buffers. A pod that fits at 100 events/s may not fit at 300. One that fits for 5 min may not fit for an hour.
- **`wait: false` in the memory cells.** Helm doesn't wait for the rollout, so the run sees the rollout and the OOM kills as they happen, not after.
- **Rollbacks bring back the HPA.** After the rollback the HPA owns the replica count again. If load is high, it may scale beyond 2 for a moment.
