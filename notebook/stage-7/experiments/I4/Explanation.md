# I4 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to test my explicit failure policies at system level, in the cluster: what happens when ingest-api can't reach Kafka at all, and when the consumers can't reach Postgres. Those policies were written and unit-tested in earlier stages: the breaker, the bounded queue, the readiness gate, the checkpoint retry, and offsets stored with the data. A partition is where they matter most, and where a missing one becomes an outage or an OOM. Once I know, I can say whether clients get fast and honest 503s, whether memory stays bounded, whether the consumers lose anything, and whether my alerts even notice. That last one decides whether the SLI needs an edge-side signal.

## Hypothesis

Partitioning the API from Kafka yields fast 503s with bounded memory. Partitioning consumers from Postgres grows lag but loses nothing.

The mechanism I think is behind it:

- ingest-api's Kafka health check feeds `/readyz`, so both pods go unready within seconds, and Envoy answers every request with a fast 503. The breaker and the bounded queue cover the few seconds before that.
- rule-engine can't finish a batch without Postgres, so it stops and its lag grows, while Kafka keeps the messages.
- The processor only needs Postgres for checkpoints, so it keeps working. I expect the hypothesis's "grows lag" to be **wrong** for the processor.

## Predictions (written before the run)

The load is 300 events/s. The cut is at 60 s and heals at 240 s (180 s long), so all times below count from the cut.

1. **Kafka DROP: a few slow seconds, then fast 503s from Envoy.**
   - The first batches hang until the 5 s send timeout. The health check (every 2 s, 2 s timeout) fails after one or two checks, and readiness needs 3 failures 2 s apart. So both pods are unready about 6-10 s after the cut, and Envoy answers 503 from about 8-12 s on.
   - Requests in those first seconds wait up to 5 s and get a 503 from ingest-api. That is about 300/s x 10 s ≈ 3 000 slow 503s; the k6 max latency is about 5 s.
   - In-flight peaks near 300/s x 5 s ≈ 1 500 across both pods, still under the 10 000-message queue bound.
   - Memory stays flat, within +20 MB of baseline (1 500 small events of ~1 KB ≈ 1.5 MB). No abort.
   - Fault-window medians: edge 5xx ≈ 300/s and edge 2xx ≈ 0, with only canary traffic left. Ready ingest replicas min = 0.
2. **Kafka DROP recovery.** After the heal, the producer reconnects within its backoff (at most 10 s) and readiness passes after one probe (2 s), so 202s come back within ~2-15 s.
   - The 1 min edge error ratio needs another ~60 s to clear. Recovered after heal ≈ 60-80 s, and MTTR ≈ 180 + 70 ≈ 250 s, inside 300 s.
3. **Kafka REJECT: the same shape, faster.**
   - Sends fail in milliseconds and the breaker opens after 3 instant failures, so ingest-api answers 503 almost at once. The health check fails at its next run (≤ 2 s) and the pods are unready after ~6-8 s.
   - The k6 p99 for the run stays under 100 ms, against seconds for DROP, and in-flight barely moves.
   - Recovery is about the same as DROP, or a bit longer if the reconnect backoff grew to its 10 s maximum during 180 s of refused connections.
4. **The Kafka cells probably miss their expected alert.**
   - The SLI is server-side, and once the pods are unready ingest-api sees no traffic. It counts only the first ~10 s of 503s (≈ 3 000). The 5 min window then burns hard: 3 000 / ~21 000 ≈ 14 %, which is 140x the 0.1 % budget.
   - The 1 h window holds the earlier runs too (each run sends ~90 000 requests), so its ratio is only ~0.5-1 %, i.e. 5-10x, under the 14.4x needed.
   - I predict ErrorBudgetFastBurn does **not** fire in most Kafka runs (MTTD empty, verdict refuted for "expected alert missing"). It may fire in the first run after a quiet hour.
   - This is the finding I most want to check: the SLI can't see failures that Envoy answers.
5. **Kafka cells: nothing lost.** `lost = 0`, `duplicates = 0`. A batch whose ack was dropped may be in Kafka even though its requests got 503: stored but not acknowledged, which is not a loss.
6. **processor ↔ PgBouncer: no lag.** Checkpoints fail (outcome `error`, about once per tick) and are retried while consuming continues.
   - Processor lag stays under its 5 000 limit, MTTR 0, ingest unaffected, verdict confirmed. The hypothesis's "grows lag" is wrong here.
   - I'm about 70 % sure. If a checkpoint query blocks the consume loop instead of running beside it, the processor stalls and lag grows by ~300/s x 180 s ≈ 54 000.
7. **rule-engine ↔ PgBouncer: stalls, then catches up exactly once.**
   - Its batch blocks on Postgres, so its lag grows by the aggregates.out rate x 180 s. With a few messages per second that is a few hundred to ~1 800, so it may or may not cross its 1 000 limit.
   - After the heal the batch is retried and the offsets in `rule_engine_offsets` keep it from being applied twice. Drained within ~10 s of the heal.
   - No restart (liveness has no Postgres check), no ingest impact, no page.
8. **All cells:** no container restarts, the canary loses nothing, and memory stays bounded. The consumer cells keep the 202 rate at ~300/s.

## Setup (planned)

| Item | Value |
| --- | --- |
| Cluster | local k3d `eventpulse`, whole platform, ingest-api 2 replicas (memory limit 384 Mi), nothing pinned |
| Fault | iptables DROP or REJECT both ways in the source pods (ephemeral debug container), towards the destination's pod and Service IPs, 60 s -> 240 s |
| Cells | ingest-api ↔ Kafka DROP; ingest-api ↔ Kafka REJECT; processor ↔ PgBouncer DROP; rule-engine ↔ PgBouncer DROP |
| Generator | k6 `loadtests/k6/stage-7/ingest-stages.js` started by the chaos runner, 300 events/s through Envoy, 5 min, fresh tenant per run |
| Steady state | edge 5xx ratio (1 min) <= 0.1 %, the cell's lag limit, no canary loss; 60 s preflight, 60 s recovery window, recover_within 300 s |
| Matrix | 4 cells x 3 repeats = 12 runs, rotated, ~9.5 min a run, ~2 h |
| Dashboard | [I4 - Network partition.json](../../../../infra/observability/dashboards/stage-7/I4%20-%20Network%20partition.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. `loadtests/k6/stage-7/I4/run.sh` runs the chaos runner once per (cell, repeat) and flattens each record into a `summary.tsv` row. Fault-window values are medians of the 15 s samples from 60 s after the cut until the heal.
2. Every run is measured. There are no probe runs.
3. For each cell I report the median and range over 3 repeats of:
   - first edge 503 and the edge 5xx/2xx rates in the cut;
   - minimum ready ingest replicas, and peak memory against the baseline;
   - k6 p99 and max, and peak in-flight;
   - processor checkpoint errors, rule-engine batch p99, peak lag;
   - recovery after the heal, MTTD and the alert;
   - lost and duplicates.
4. Discard criteria, decided now:
   - k6 dropped iterations > 0;
   - a restart of a pod outside the cell's source pods;
   - the run aborted for a reason other than the cut (preflight never held, injection failed);
   - host CPU above ~70 % for more than a minute during the cut.

   A memory abort is **not** a discard: it is a result.
5. A run counts against the hypothesis if acknowledged events were lost, memory reached the abort, a human had to act, recovery took longer than 300 s, or the expected alert was missing or an unexpected one fired. I'll say which.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
