# I6 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to know whether a slow dependency hides from my monitoring while a dead one doesn't. That's the question behind the PRD's "a slow ClickHouse or Redis is worse than a dead one". I compare three slow faults (ClickHouse by CPU, ClickHouse by disk, Redis by CPU) with a dead ClickHouse under the same load. For each one I measure: what the health checks said, which number moved first, how long until a user-facing check broke, whether any alert fired, and what users felt. Once I know, I can decide whether EventPulse needs a latency-based signal for ClickHouse (insert p99, freshness), deeper probes, or an alert that a 4 min read-path problem can trigger.

## Hypothesis

A slow ClickHouse or Redis is worse than a dead one because health checks pass while latency rises everywhere.

The mechanism I think is behind it:

- ClickHouse's probe (`/ping`) and Redis's (`PING`) are shallow, so they pass while real work is slow.
- The sink has no tight timeout on inserts, so a slow ClickHouse makes data late, not lost.
- ingest-api has a 50 ms Redis timeout with fail-open, so a slow Redis costs at most ~50 ms per request.
- A dead ClickHouse, by contrast, breaks every check at once.

I expect the hypothesis to be right about **detection** (slow hides, dead is loud) and wrong about **impact**: a dead ClickHouse hurts the read path more than a slow one.

## Predictions (written before the run)

The load is 300 events/s for 7 min. The fault runs from 60 s to 300 s (240 s). "Fault" values are medians from 60 s after the start until the end.

1. **ch-dead is visible fast and from every angle.**
   - At the stop: ClickHouse readiness 0, ch_up 0, inserts fail and are retried, and lag grows at ~300/s. The lag check (5 000) breaks at about 5 000 / 300 ≈ 17 s, so `visible_after_s` ≈ 15-25 s, by lag first and then freshness.
   - Every freshness probe times out (30 s), so the bad ratio is 1.0 from about 60 s on.
   - Peak lag ≈ 300 x 240 ≈ 72 000, under the 200 000 abort.
   - After the restart, ClickHouse starts in ~10-30 s and the sink drains 72 000 rows in tens of seconds, then the 1 min freshness ratio needs another minute. Recovered after the end ≈ 90-150 s, MTTR ≈ 330-390 s, inside 420 s.
   - Ingest isn't touched (p99 flat). Lost 0.
2. **ch-cpu is slow but stays green.**
   - 8 busy loops on a 12-core host that the platform already uses partly (~3-4 cores at 300/s) push host CPU to ~95-100 %. Under contention ClickHouse shares its pod's CPU weight with the loops.
   - Insert p99 rises from ~50-100 ms to 0.3-1 s (3-10x). Readiness stays 1 (`target_ready_min = 1`) and ch_up stays 1.
   - The sink keeps up with bigger batches: rows/s ≈ 300, lag under 5 000.
   - Freshness p99 rises from ~1-2 s to ~2-5 s, so the bad ratio may cross 5 % some of the time. I'd guess `visible_after_s` is empty or later than 60 s in at least 2 of 3 runs.
   - Ingest p99 may rise a little because the whole host is loaded, not because of ClickHouse.
3. **ch-io is slow but stays green, like ch-cpu but through the disk.**
   - 4 O_DIRECT writers saturate the laptop disk (IO time ≈ 1). ClickHouse's part writes slow down: insert p99 2-5x.
   - Postgres (fsync on commit) slows too, but Kafka mostly writes to the page cache, so ingest p99 stays within +20 ms.
   - Readiness 1, lag under 5 000, freshness p99 up, impact maybe only via freshness.
4. **redis-cpu costs ingest at most the timeout, and dedup is quietly skipped.**
   - Redis is single-threaded and its pod requests only 10m CPU, so under contention it gets very little. Its commands go past 50 ms and ingest's Redis errors rise.
   - The idempotency breaker opens after 5 failures and then skips Redis for 2 s at a time (fail-open).
   - Ingest p99 rises from ~20 ms to ≤ 70 ms, under the 250 ms steady-state limit, so `impact` is false and no check breaks.
   - Duplicates in the audit stay 0, because k6 sends unique ids, so skipping dedup costs nothing here.
   - Sentinel doesn't fail over: PING is answered within 3 s even on a starved CPU. Redis readiness stays 1.
5. **No alert fires in any cell.** The freshness FastBurn needs > 14.4 % bad over 1 h. Even the dead cell gives only ~4/60 ≈ 6.7 % (plus a little from the recovery minute). The ClickHouse cells will be refuted for "expected alert missing", the dead one included. A 4 min read-path outage is not paged.
6. **The verdict on the hypothesis:**
   - **detection:** slow is worse. The dead cell breaks a steady-state check within ~20 s, while the slow cells break one late or never, with the health checks green throughout;
   - **impact:** dead is worse. Freshness bad 100 % vs ≤ ~20 %, lag 72 000 vs < 5 000.
7. **All cells:** lost = 0, duplicates = 0. No restarts (scaling ClickHouse to 0 replaces the pod; it doesn't restart a container).

## Setup (planned)

| Item | Value |
| --- | --- |
| Cluster | local k3d `eventpulse` (1 server + 2 agents) on one 12-core laptop; app containers have CPU requests and no CPU limits; all volumes on the laptop disk |
| Faults | 8 busy loops in the target pod (ClickHouse or the current Redis primary); 4 O_DIRECT 256 MiB write loops on ClickHouse's volume; ClickHouse StatefulSet scaled to 0. All 60 s -> 300 s |
| Generator | k6 `loadtests/k6/stage-7/ingest-stages.js` started by the chaos runner, 300 events/s through Envoy, 7 min, fresh tenant per run |
| Steady state | ingest 5xx (1 min) <= 0.1 %, ingest p99 (1 min) <= 250 ms, freshness bad (1 min) <= 5 %, sink lag <= 5 000, no canary loss; 60 s preflight, 60 s recovery window, recover_within 420 s |
| Matrix | 4 cells x 3 repeats = 12 runs, rotated, ~11 min a run, ~2 h 20 min |
| Dashboard | [I6 - Slow dependency.json](../../../../infra/observability/dashboards/stage-7/I6%20-%20Slow%20dependency.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. `loadtests/k6/stage-7/I6/run.sh` runs the chaos runner once per (cell, repeat) and flattens each record into a `summary.tsv` row. The baseline is the minute before the fault. Fault values are medians of the 15 s samples from 60 s after the start until the end.
2. Every run is measured. There are no probe runs.
3. For each cell I report the median and range over 3 repeats of:
   - `visible_after_s` and which check broke, MTTD and the alert, recovery after the end;
   - minimum target readiness and ch_up;
   - insert, freshness, Redis and ingest p99, each at baseline and in the fault;
   - peak freshness bad ratio and sink lag, rows/s, Redis errors;
   - target and host CPU;
   - lost and duplicates.
4. Discard criteria, decided now:
   - k6 dropped iterations > 0;
   - a container restart;
   - a Redis failover during a redis-cpu run (that's I1, not I6);
   - the run aborted for a reason other than the fault (preflight never held, injection failed).

   Host CPU near 100 % in the CPU cells is the fault itself, not a reason to discard.
5. A run counts against the hypothesis if a slow cell is visible as early as the dead cell (within ~30 s) **and** its health check failed. I also note loss, human action, recovery longer than 420 s, and missing or unexpected alerts.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
