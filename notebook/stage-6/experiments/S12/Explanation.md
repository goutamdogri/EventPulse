# S12 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

Step 5b claims three things about the shard directory:
- the data plane keeps working from the cached map when the directory is down;
- tenant creation fails cleanly;
- the poll bounds how long a lost event leaves a router stale.

Step 6b adds that fencing makes the stale window safe. This experiment measures each claim: how long routers stay
stale with and without events, what a stale router does with and without a fence, and what an outage costs, as a
refused connection, as a hang, and right after a move. It will tell me whether the 5 s poll is a good default,
whether fencing is required (not just nice), and what to alert on.

## Hypothesis

Routers with cached maps keep working if the directory is down, but cannot learn changes. Propagation delay leaves a
window where some routers are stale. Fencing makes that window safe.

## Predictions (written before the run)

Setup for the numbers:
- Writers do one write about every 23 ms (20 ms pause + about 3 ms transaction): about 43/s each, 4 writers.
- Poll 5000 ms, and each router's poll phase is random relative to the change.
- The event path is LISTEN-woken (relay poll 200 ms otherwise) → Kafka acks=all → the driver's consumer.

1. **event**:
   - `pipeline_ms` (directory commit → event at the consumer) is 20-300 ms.
   - Observers converge in about `pipeline_ms` (max ≤ 500 ms).
   - Writers converge in ≤ 500 ms: by the event, or earlier through the fence.
   - `misrouted` = 0, `moved_failed` = 0, `fenced_moved` ≤ 20, `fenced_frozen` ≤ 20.
2. **event-delay** (2 s):
   - Observers converge by min(2 s + pipeline, their next poll). A poll falls inside the first 2 s with probability
     2/5, so the observer max is ≤ 2.5 s, and below 2 s in some runs.
   - Writers converge in < 200 ms. Their first write after the flip hits `EP001`, and the refresh it triggers
     loads the new map.
   - So `fenced_moved` is about one per writer (4, range 4-12).
   - `misrouted` = 0.
3. **poll-only**:
   - Observers converge at their poll: uniform 0-5 s, so the max of 2 is about 3.3 s on average and always ≤ 5.1 s.
   - Writers converge in < 200 ms (fence).
   - `misrouted` = 0.
4. **poll-only-nofence**: writers stay stale until their own poll (uniform 0-5 s each), and every write meanwhile
   lands on the old shard. Expected `misrouted` ≈ 4 × 43/s × 2.5 s ≈ 430 per run (range about 0-860). `moved_failed`
   = 0: nothing tells the writer it is wrong. This is the run that shows why fencing matters.
5. **down** (refuse, 20 s):
   - `neighbour_failed` = 0 and `moved_failed` = 0 (nothing moved).
   - `p99_during_ms` within 1.5x of `p99_before_ms` (the data plane needs no directory).
   - `map_age_max_s` 20-26 s (the outage plus up to one poll).
   - About 20 placements tried while down, 0 succeed, `placement_fail_ms_p50` < 50 ms.
   - `placement_recover_ms` ≤ 1000 ms (the next attempt after the restore).
   - All routers reconfirm their map within 5 s of the restore (`routers_reconfirmed_after_restore` = 1).
6. **down-hang**: the data plane is the same as `down`. Placements fail by timeout: `placement_fail_ms_p50` between
   900 and 2100 ms (connection timeout 1 s for a new connection, query timeout 2 s on a held one). So about 7-10
   attempts in 20 s, not 20.
7. **flip-then-down**:
   - The event still arrives (Kafka is up), but nobody can reload the map.
   - Each writer's first write after the move gets `EP001`, then cannot resolve the tenant (`directory_unavailable`)
     and fails. Its writes keep failing until the restore: `moved_unavailable_s` about 19-21 s, `moved_failed` in
     the hundreds (about 8 attempts/s per writer × 4 × 20 s ≈ 650).
   - `misrouted` = 0 and `neighbour_failed` = 0.
   - Observers converge only after the restore: `converge_observers_ms_max` about 20-25.5 s.
8. **Across all**:
   - `neighbour_failed` = 0 in every run.
   - `misrouted` = 0 in every run with fences.
   - `routers_never_converged` = 0 in every move run (each has at least 10 s after the change or the restore,
     which is more than one poll).

## Setup (planned)

- Machine: 12 threads, 14 GB RAM.
- Dev stack from `make up`: PgBouncer :6432 (directory, s2, s3), schema registry, 3 Kafka brokers, outbox-relay
  publishing the directory's outbox, Prometheus.
- `driver.mjs` (Node 24) on cpus 3,9,4,10. Its routers:
  - 4 writers, 2 observers, 1 placer;
  - each with its own directory pool (max 2, connection timeout 1 s, query timeout 2 s) through the driver's TCP
    proxy;
  - `SHARD_MAP_POLL_MS` 5000;
  - `config.changed` consumed by a fresh consumer group per run.

## Method (planned)

1. 7 variants × 3 repeats, the order rotated.
2. Each run:
   - 10 s warm;
   - the change (move or cut) at 10 s;
   - outages restored at 30 s;
   - the run ends at 40 s.
3. The driver records per router the time from the flip to the move's epoch. It also records every write's result
   and shard, misrouted writes (committed on the old shard after the flip), fenced counts from the routers'
   registry, p99 before / during / after, map age, placements, and recovery after the restore.
4. A prediction holds if it holds in all 3 repeats.
5. Discard rules, decided now:
   - a run with verdict `DRIVER_ERROR`;
   - a move run with no `pipeline_ms` (the event never arrived) when its variant delivers events;
   - any run with `neighbour_failed` > 0 caused by something outside the run (checked in the log).

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
