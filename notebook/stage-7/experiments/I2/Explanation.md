# I2 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to know if EventPulse stays available when a whole node goes away, both the planned way (a drain, like a node upgrade) and the unplanned way (a hard stop, like a spot interruption), and how much longer the unplanned case takes to recover. I1 showed what one pod costs. A node takes several pods at once, and with local volumes some of them can't move. The answer tells me whether the PDBs, spread and replica placement I set up in Stage 7 really protect against a node upgrade. It also tells me which components have to come back on the same node, and what to look for when I re-run this in the cloud, where volumes can move.

## Hypothesis

PodDisruptionBudgets and anti-affinity keep the service available during a drain. A hard node loss (including a spot interruption simulation) causes a longer recovery.

The mechanism I think is behind it:

- A drain is polite: one eviction at a time, PDBs respected, SIGTERM and a grace period. The multi-replica parts (ingest-api, Kafka, Redis via Sentinel) hand over cleanly.
- A hard stop is invisible for ~40-50 s (the node-monitor grace period), so traffic still goes to the dead pods. Their replacements only come after the 300 s not-ready toleration.
- In both cases, pods on local-path volumes (Kafka, ClickHouse, Redis, Postgres) cannot move and wait for the node.

## Predictions (written before the run)

The load is 300 events/s for 12 min. One agent node that runs a Kafka broker is drained or stopped at 2 min, for 6 min (360 s).

1. **Drain: ingest stays available.**
   - Evictions are graceful and ingest-api's second replica is on another node. I predict fewer than 20 non-202 requests over the run, a server error window of at most 10 s, and no 5xx plateau.
   - The broker does a controlled shutdown, so the p99 bump is small, under 500 ms.
2. **Drain: stateful pods on the node sit Pending for the whole 6 min.** They are pinned by local-path: Pending pods >= 1 from about 0-30 s after the drain until about 360 s, then 0 shortly after the uncordon.
   - `kafka_brokers` goes 3 -> 2. Under-replicated partitions go from 0 to (about) every partition, because RF 3 on 3 brokers puts a copy of every partition on every broker. They are back to 0 1-3 min after the uncordon.
   - No KafkaBrokersDown (that needs < 2).
3. **Drain: what else breaks depends on placement.**
   - If ClickHouse is on the node, the sink can't insert. Its lag grows ~300/s x ~380 s ≈ 114 000, then drains at about 4 160/s net (4 460 - 300) in ~30 s, so MTTR ≈ 380 + 30 + 60 s window ≈ 470 s. That is inside 600 s.
   - If the **Postgres core primary** is on the node, core Postgres is down for 6 min (no automatic failover). PostgresCoreDown pages after about 3 min (2 min rate window + 1 min `for`), which refutes the run. I think this is the most likely way the drain hypothesis fails.
   - If the Redis primary is on the node, Sentinel promotes the replica in under 10 s, with no ingest errors (fail-open).
4. **Stop: errors for about the grace period.**
   - For ~40-50 s, new connections that land on the dead node's endpoints (ingest-api, maybe Envoy) hang instead of failing fast. Say 1 of 2 ingest replicas and Envoy retries once: I predict a few hundred failed or timed-out requests at most. My range is 50 to 3 000 (3 000 = 300/s x 50 s x 20 %).
   - Server error window 40-90 s. The k6 p99 for the run rises above 1 s, and the max is about the connect or request timeout.
5. **Stop: single-replica consumers on the node are down for about 6 min, not seconds.**
   - Their pods are evicted only after 300 s + ~45 s ≈ 345 s, so their replacements barely start before the node itself is back at 360 s.
   - Their group's lag reaches ~300/s x 360 s ≈ 108 000 (for an events.raw consumer).
6. **Stop: the Kafka broker dies without a controlled shutdown.**
   - Produce stalls until its session times out (~9 s), so ingest p99 jumps towards ~10 s for those seconds. There may be some 503s if ingest's produce timeout is shorter than that.
   - Under-replicated partitions as in prediction 2, but longer, because the broker also runs log recovery after the restart.
7. **Stop recovers more slowly than drain.**
   - Revert-to-recovered: drain under 1 min if only Kafka was on the node (steady state never broken, MTTR 0), up to ~2 min if ClickHouse was. Stop 1-3 min, because the whole node restarts its containers.
   - MTTR from the injection: stop 7-9 min, drain 0-8 min.
   - I predict stop's median MTTR is higher than drain's in all 3 pairs.
8. **Both: `lost = 0`.** Events wait in Kafka (2 of 3 copies), and consumers commit after their work. I expect duplicates > 0 in the stop runs (the sink dies mid-batch), and 0 or near 0 in the drain runs (graceful shutdown commits first).

What I expect NOT to change: the 202 rate during the drain, and the steady state of components not on the node.

## Setup (planned)

| Item | Value |
| --- | --- |
| Cluster | local k3d `eventpulse`: 1 server + 2 agents, zones z1/z2/z3, `local-path` volumes, nothing pinned |
| Target | one agent node running a Kafka broker (`NODE=auto`); its ep-app / ep-data pods recorded before every run |
| Fault | drain (`kubectl drain`, PDBs respected, timeout 300 s) or stop (`docker stop` of the node container), at 2 min, reverted at 8 min |
| Generator | k6 `loadtests/k6/stage-7/ingest-stages.js` started by the chaos runner, 300 events/s through Envoy, fresh tenant per run |
| Steady state | 1 min ingest error ratio <= 0.1 %, sink-clickhouse and processor lag <= 5000, no canary loss; 120 s preflight, 60 s recovery window, recover_within 600 s |
| Matrix | 2 variants x 3 repeats, alternating, ~17 min a run, ~1 h 50 min |
| Dashboard | [I2 - Kill and drain nodes.json](../../../../infra/observability/dashboards/stage-7/I2%20-%20Kill%20and%20drain%20nodes.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. `loadtests/k6/stage-7/I2/run.sh` waits until the node is Ready and schedulable and records its pods. Then it runs the chaos runner on a copy of the variant's file aimed at that node, and flattens the record into one `summary.tsv` row.
2. Every run is measured. There are no probe runs: the placement listing happens before the run starts.
3. For each variant I compare, as median and range over 3 repeats:
   - non-202 count and error window;
   - MTTR, and the time from the revert to recovery;
   - node NotReady delay (stop only);
   - max Pending pods and when they cleared;
   - under-replicated partitions and minimum brokers;
   - peak lag and p99;
   - lost and duplicates, and alerts.

   Each run is read together with its placement file.
4. Discard criteria, decided now:
   - k6 dropped iterations > 0;
   - a restart of a container that was not on the target node;
   - the run aborted for a reason other than the fault (preflight never held, injection failed);
   - host CPU above ~70 % for more than a minute around the fault.

   A drain that fails because of a PDB is **not** discarded: it is a result.
5. A run counts against the hypothesis if acknowledged events were lost, a page fired, a human had to act, or recovery took longer than 600 s. I'll name which.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
