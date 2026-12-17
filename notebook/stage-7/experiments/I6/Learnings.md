# I6 Learnings: why a slow dependency can be worse than a dead one

A dependency that crashes is easy to deal with. Connections are refused, health checks fail, the pod restarts, failover kicks in, and dashboards turn red. A dependency that is only **slow** often does none of this. It still answers its health check, connections still work, and nothing restarts. Every caller just waits longer, holds more resources while waiting, and passes the delay on to its own callers. This is called a **gray failure**: the system is broken for its users but looks healthy to its own checks. I6 compares a slow ClickHouse (CPU, disk) and a slow Redis with a dead ClickHouse, under the same load.

1. The dependency gets slow: CPU starvation, a saturated disk, a noisy neighbour.
2. Its liveness and readiness probes are cheap (ClickHouse `GET /ping`, Redis `PING`), so they keep passing.
3. Callers wait longer for each call:
   - the ClickHouse sink's inserts take longer, so it inserts fewer rows per second;
   - ingest-api's Redis commands hit their 50 ms timeout.
4. What users feel depends on the caller's policy:
   - a timeout and fail-open (ingest → Redis): a small, bounded delay, and a feature (dedup) silently skipped;
   - no timeout that fires (sink → ClickHouse): data shows up later and later, and lag grows if the sink falls behind.
5. Detection depends on what is measured: health checks see nothing, latency SLIs see it, error-based SLIs maybe not at all.

See also: [I3 Learnings](../I3/Learnings.md) (timeouts, breakers, fail-open on a slow network) and [Explanation.md](Explanation.md) for the purpose and predictions.

## Concepts

**Gray failure.** A failure that some observers see and others don't. The classic case is a health check that passes while real requests are slow or failing. The danger: automation (restarts, failover, load balancer removal) only acts on the health check, so it does nothing, and humans only notice once users complain.

**Shallow vs deep health checks.**
- A **shallow** check (`/ping`, `PING`) shows the process is alive and its event loop answers.
- A **deep** check runs a real operation (a small query, a write) and fails if it is slow.

Deep checks catch gray failures, but they can also restart a pod that is only busy, or fail every pod at once when a shared dependency is slow. That's why most systems keep the probes shallow and detect slowness with latency SLOs instead.

**CPU contention without limits.** The app containers in this cluster have CPU **requests** but no CPU **limits** (ADR 0029).
- When the host has idle CPU, every container can use as much as it wants.
- When the host is full, the Linux scheduler (CFS) shares CPU by weight, and the weight comes from the requests.

The busy loops run in an ephemeral container *inside the target pod*, so under contention they compete with ClickHouse or Redis for that pod's share. A CPU **limit** would throttle the container instead (that's I8). Locally, the three k3d nodes are containers on one 12-core laptop, so 8 busy loops also take CPU away from every other pod.

**Disk IO contention.** `O_DIRECT` writes skip the page cache and go straight to the disk, so they compete with every real write.
- ClickHouse writes each insert as a new part on disk.
- Postgres fsyncs its WAL on every commit.
- Kafka writes to the page cache and lets the OS flush it.

So the stores that sync to disk feel a busy disk first. Locally all volumes are on the same disk, so slowing "ClickHouse's disk" slows everyone's disk.

**Freshness SLI.** query-api's prober sends a marker event through ingest-api every 5 s. It then polls until the ClickHouse materialized view counts it, with a 30 s timeout. The SLI is the share of markers visible within 5 s (target 99 %). It measures the whole path: ingest → Kafka → sink → ClickHouse insert → materialized view. That makes it the user-facing number for "is my dashboard up to date", and the one most likely to catch a slow ClickHouse.

**Burn-rate alerts and short faults.** ErrorBudgetFastBurn for freshness needs more than 14.4 % bad probes over **1 h** and over 5 min. A fault that ruins every probe for 4 min is only 4/60 ≈ 6.7 % of an hour, so it never pages, however bad it was. This is a deliberate trade-off: fast-burn alerts ignore short blips so they don't page for nothing. But it also means a 4-minute outage of the read path can go unpaged.

**Timeouts and fail-open (Redis).** ingest-api gives each Redis command 50 ms. Past that it counts an error and, with `IDEM_FAILURE_POLICY=open`, accepts the event without the duplicate check. After 5 failures in a row a breaker skips Redis for 2 s. A slow Redis therefore costs each request at most ~50 ms, and dedup is quietly turned off. The rate limiter falls back to local counting.

**Dead is loud.** A stopped ClickHouse refuses connections at once: `ep_ch_sink_clickhouse_up` drops to 0, inserts fail fast and are retried, lag grows at the full arrival rate, readiness disappears with the pod, and every freshness probe times out. Every signal points at ClickHouse. That clarity is exactly what the slow cells lack.

## Signals and what they mean

- **Target readiness.** 1 during a slow fault means the health check misses it (gray failure). 0 only in the dead cell.
- **ClickHouse insert p99.** The first and most direct sign of a slow ClickHouse. A rise without errors is slowness; errors and ch_up 0 is death.
- **Rows/s vs 300/s.** If inserts take longer but each batch carries more rows, rows/s keeps up and the lag stays flat. A slow store only hurts throughput once batching can't make up for it.
- **Sink lag.** Grows only when rows/s < arrival rate. A flat lag with a high insert p99 means the slowness is absorbed by bigger batches.
- **Freshness p99 and bad ratio.** The user's view of the read path. It rises with the insert time plus the batching wait.
- **Redis p99 by op.** It should sit near 50 ms (the timeout) during the Redis fault, with errors rising. Values far above 50 ms would mean the timeout doesn't hold.
- **Ingest p99.** Flat for the ClickHouse cells (not on the write path). Up to +50 ms for the Redis cell, then back down once the breaker opens.
- **Alerts by SLO.** Which SLO, if any, caught it.
- **Target pod CPU, host CPU, disk IO time.** Whether the fault stayed on its target or loaded the whole laptop.

## Pitfalls

- **Locally a "slow ClickHouse" is a slow laptop.** The busy loops and IO writers use shared CPU and disk. If ingest p99 or Postgres-backed consumers also slow down, that's the fault spreading, not ClickHouse's slowness. Check row 3 before blaming the target.
- **No contention, no slowness.** Busy loops only hurt when the CPU is full. On an idle 12-core host, 8 loops may leave ClickHouse almost untouched. Check host CPU busy: if it's well under 100 %, the CPU cell didn't really starve anything.
- **Bigger batches hide slow inserts.** The sink batches by size and time. Slower inserts mean bigger batches, which keep throughput up, so insert p99 rises while lag stays flat. "No lag" doesn't mean "not slow".
- **A short fault never pages.** With 1 h burn-rate windows, a 4 min fault is detected (if at all) only by the steady state, not by alerts. MTTD empty doesn't mean nothing happened.
- **Restarting ClickHouse costs extra time.** In the dead cell, the recovery includes the pod's start, loading its tables and the sink's drain of the backlog. That's longer than the slow cells, where nothing had to restart.
- **Sentinel can make a slow Redis a dead one.** If Redis can't answer Sentinel's PING within 3 s (`down-after-milliseconds`), Sentinel fails over. Then the "slow" cell becomes a failover experiment (I1).
