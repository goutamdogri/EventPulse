# ADR 0029: CPU and memory requests and limits

- **Status:** Accepted for Stage 7.
- **Date:** 2026-12-06
- **Author:** Goutam Dogri
- **Stage:** 7, step 3b (S7-F2)
- **Affects:** every service chart (the `ep-service` library: `templates/_defaults.tpl`, `_deployment.tpl`), the
  namespace quotas (`ep-cluster`), the RAM budget ([deployment](../design/deployment.md))

## Context

Every EventPulse service is a Node process with a latency SLO measured at p99 (the API: under 50 ms; Stage 7 step 4a
turns it into burn-rate alerts). On Kubernetes each container can have a CPU request, a CPU limit, a memory request
and a memory limit, and they behave very differently:

- A **CPU request** reserves a share. The scheduler places pods so the requests fit on the node, and under contention
  the kernel (CFS weights) gives each container CPU in proportion to its request. It never slows a container down when
  the node has idle CPU.
- A **CPU limit** is a hard quota per 100 ms period. A container that uses its quota early in the period is
  **throttled** for the rest of it, even when the node is idle. For a Node process that is one event loop plus GC and
  libuv threads, a GC pause or a burst of requests uses the quota in a few milliseconds, and the throttle then adds up
  to the rest of the 100 ms period to every request in flight. That lands directly on p99. The compose stack saw the
  same thing: in Stage 6 a Redis ring node at 0.25 CPU was throttled for most of each period and the limiter missed its
  5 ms budget (G19 / G25).
- A **memory request** places the pod. A **memory limit** is the OOM-kill boundary. Memory is not compressible: past
  the limit the container is killed, and without one a leaking pod takes memory from its neighbours until the node
  evicts or OOM-kills something else.

## Decision

1. **CPU request on every container, always**, from the measured working rate (the defaults are per service in its
   chart, the environments size them). It is what spreads load fairly when the node is busy.
2. **No CPU limit by default.** A chart value (`resources.limits.cpu`) turns it on for one service. Throttling costs
   p99 even on an idle node, and the requests already decide each container's share when CPU is short. A service gets
   a limit only for a measured reason: a known runaway (a CPU-bound batch job), or a node shared with something that
   must be protected by a hard cap.
3. **Memory request and memory limit on every container, always.** The limit is required: the chart fails to render
   without it (`ep-service.validate`). The request is the measured working set; the limit is about twice that locally.
4. **The V8 heap follows the memory limit**: `NODE_OPTIONS=--max-old-space-size` is 75% of the limit, computed by the
   template (`heapPercent`). Node otherwise sizes its heap from the host's memory, not the container's, and the
   process is OOM-killed before V8 ever runs a full GC. The other 25% covers librdkafka buffers, sockets, stacks and
   native memory.
5. **Every namespace has a LimitRange** (default request and memory limit for a container that sets none, so nothing
   runs BestEffort) **and a ResourceQuota** (the namespace's share of the RAM budget: the sum of requests must fit the
   machine).

## Consequences

- Under contention a service gets CPU in proportion to its request, not a hard cap, so a noisy neighbour can slow it
  but not throttle it. The HPA (step 6a) scales on CPU utilization *relative to the request*, so requests must stay
  honest: re-measure them when a service changes (the RAM and CPU columns of the budget).
- Without CPU limits a runaway loop can use a whole node's idle CPU. That costs only the idle CPU, not anyone's
  share: the other containers still get their requests. The burn-rate alerts (4a) and the USE dashboard (CPU vs request)
  show it.
- Memory limits mean an OOM kill instead of a slow node. The USE dashboard shows working set vs limit and OOM kills;
  the heap at 75% means a leak shows as GC pressure and `heap_used` growth before the kill.
- Cloud values may set CPU limits for the job pods (bounded, CPU-bound, nobody waits on their p99), not for the
  services.

## Alternatives considered

- **CPU limit = request on everything (Guaranteed QoS).** The most predictable scheduling, and the default of many
  platform teams. Rejected for the services because of throttling at p99 (above); acceptable for batch work.
- **No memory limit.** Rejected: a leak would take memory from the databases on the same node, and the node-level OOM
  killer picks its victim by its own score, not by what is safe to kill.
- **Heap left to Node's default.** Rejected: on a 16 GB node Node would size the heap for the node and be OOM-killed
  at the container limit long before it collected.
