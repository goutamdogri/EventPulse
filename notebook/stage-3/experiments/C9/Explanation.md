# C9 Experiment explanations

Status: PRE-RUN. Written 2026-12-15 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to measure what it costs when the error classifier in `packages/retry` puts an error in the wrong class, in each direction, and when a database outage is treated as a record-level error. Stage 3 built the whole failure path (in-process retries, bisection, three retry tiers, a rate limiter, the DLQ and a replay tool) on the assumption that the class is right, and `docs/delivery-guarantees.md` lists misclassification as a condition that breaks its retry guarantee. With numbers for retry topic volume, extra database work, dead letters and the delay of healthy events, I can say how much the error taxonomy matters, whether the tier bound and the rate limiter really contain a retry storm, and whether a DLQ replay (dry run first) gets every recoverable event back exactly once.

## Hypothesis

From the PRD: classifying a permanent error as transient creates an endless retry loop that wastes capacity; classifying a transient error as permanent sends recoverable events to the DLQ.

What I think happens in EventPulse, from the code:

- Permanent as transient: not endless, because the tiers are bounded (`RETRY_MAX_ATTEMPTS=3`). But each bad record costs 2 in-process retries of its whole chunk, a bisection, 3 tier records and 3 failed tier writes before it ends in the DLQ anyway, and the in-process waits hold up the healthy records around it.
- Transient as permanent: recoverable events go to the DLQ at once. The hot path is cheaper than with the right class, but the events are missing until a replay. After the cause is gone, a replay brings them back, and a second replay adds no rows because the sink's write is idempotent.
- Outage treated as record-level (the case the PRD calls a long database outage): with no limiter every record is routed to the tiers and a big part of the input ends in the DLQ. With the limiter (100/s) the tier traffic is capped, but every blocked chunk is still bisected before the limiter refuses it, so the database work is not capped. With the right class (block) nothing is routed and the only cost is lag.

## Predictions (written before the run)

Common numbers: 500 events/s; poison and flaky trials send 60 s = 30,000 events, every 100th marked, so 30,000 / 100 = 300 marked events (5/s); outage trials send 100 s = 50,000 events, the outage lasts from 20 s to 80 s, so 60 s x 500 = 30,000 events arrive during it. Tier delays 2 s, 10 s, 30 s with equal jitter: tier 1 to DLQ takes between 1 + 5 + 15 = 21 s and 2 + 10 + 30 = 42 s, mean 0.75 x 42 = 31.5 s. "Chunk" = up to 500 records of one partition; at 500/s over 6 partitions the chunks in a healthy trial are small (I guess 10 to 100 rows, not verified).

**Part poison (22P05 on marked events, on the main and the retry-tier write).**

1. clean: 0 tier records, 0 dead letters, 30,000 rows, 0 failed write transactions. Its write transactions per 1,000 rows (`attempts_per_1k`) is the base line for the other trials.
2. correct (22P05 = PERMANENT_DB): 300 dead letters with class PERMANENT_DB and `attempts=0`, 0 tier records, 29,700 rows, `missing_healthy = 0`. Failed transactions about 300 x (1 + log2 c): with c between 8 and 500 that is 300 x 4 = 1,200 to 300 x 10 = 3,000 (more if two marked events share a chunk).
3. mis (22P05 = TRANSIENT_RECORD): still finite. Exactly 300 records on each tier (900 tier records, `retry_amp` = 900 / 300 = 3.0), 300 dead letters with class TRANSIENT_RECORD and `attempts=3`, 29,700 rows, `missing_healthy = 0`. Each dead letter arrives 21 to 42 s after its event, not at once. Kafka records per poison event: 1 + 3 + 1 = 5 instead of 1 + 1 = 2 (2.5 times). Failed transactions per poison event: 2 more in-process retries + 3 failed tier writes = 5 more than in correct, so about 300 x 5 = 1,500 more per trial.
4. Healthy traffic in poison-mis is slower than in poison-correct. Each poisoned chunk waits 150 to 300 ms in in-process backoff while holding one of the 2 concurrency slots: 5 poisoned chunks/s x 0.225 s (mean) = about 1.1 slot-seconds per second, more than half of the 2 slots. I expect the healthy p99 of `stored_at - received_at` to be clearly higher than in poison-correct (my guess: several hundred ms more) and the main lag to stay bounded (under about 2,000), because the slots are not fully used. If the lag keeps growing, my slot arithmetic is wrong.

**Part flaky (40001 on marked events, main write only; the retry-tier write succeeds).**

5. correct (40001 = TRANSIENT_RECORD): 300 records on tier 1, 0 on tiers 2 and 3 (`retry_amp` = 1.0), all stored by the tier (`tier_stored` = 300), 0 dead letters, 30,000 rows, `missing_marked = 0`. The marked events are stored 1 to 2 s after the others (one tier-1 delay). The replay dry run selects 0.
6. mis (40001 = PERMANENT_DB): 300 dead letters with class PERMANENT_DB and `attempts=0`, 0 tier records, 29,700 rows before the replay (`missing_marked = 300`). Healthy traffic is a bit faster than in flaky-correct (no in-process waits), which is the trap: the wrong class looks better on the latency panels.
7. Recovery in flaky-mis: the dry run selects 300 and shows 0 that would fail the pre-check (the pre-check only parses, and the bytes are fine). After `--execute`: 300 replayed, 0 failed, rows = 30,000, `missing_marked_after = 0`. The second replay (`--include-replayed`) replays 300 again, adds 0 rows and 300 counted duplicates.

**Part outage (ECONNREFUSED on every write for 60 s).**

8. correct (TRANSIENT_SYSTEMIC = block): 0 tier records, 0 dead letters, 50,000 rows at the end, `missing_healthy = 0`. The lag grows to about 30,000 (60 s x 500/s) and drains after the outage. Failed transactions are few: per partition about 10 backoff tries per 20 s window, then a 5 s pause, so 6 partitions x 10 x (60 s / 25 s) = about 150 (between 100 and 300). The slowest healthy events wait about the outage length: `healthy_max` around 60 to 65 s.
9. mis-unlimited (ECONNREFUSED = TRANSIENT_RECORD, no limiter): the retry storm. Almost every event that arrives during the outage is routed to tier 1: about 30,000 tier-1 records. Each costs the main consumer about 2 failed transactions (a fully failing bisection is 2c - 1 transactions for c rows), so about 60,000 failed main transactions, plus the failed tier writes: hundreds of times the 150 of outage-correct. Events whose tier 3 attempt still falls inside the outage end in the DLQ: if the retry consumer kept up, those are the events consumed before 80 - 31.5 = 48.5 s (mean), so about (48.5 - 20) x 500 = 14,000 dead letters, between (80 - 42 - 20) x 500 = 9,000 and (80 - 21 - 20) x 500 = 19,500. I expect fewer, because the retry consumer handles one record at a time and will fall behind (its `ep_retry_lag_seconds` grows). So: thousands of dead letters, `retry_amp` between 1 and 3 (most likely 1.5 to 2.5), and none of these dead letters were bad events.
10. mis-limited (same, RETRY_MAX_RATE_PER_S = 100): tier traffic never above 100 records/s summed over the tiers (the main and the retry consumer share the bucket), so at most 100 x 60 = 6,000 tier records during the outage; I expect much less (a few hundred to about 2,000), because as soon as a chunk has more than 100 records it can never get enough tokens and its partition is paused instead. Dead letters at most the tier-1 records of the first seconds. But the database work is NOT capped: every refused chunk was bisected first (999 failed transactions for a 500-row chunk), and it is read again after every 5 s pause. With 6 partitions that is about 6 x 999 / 5 s = 1,200 failed transactions/s, the same order as mis-unlimited. Rows 50,000 at the end; lag and healthy delay like outage-correct.
11. Recovery in the outage part: after the outage the DLQ of mis-limited and mis-unlimited is replayed and every dead letter is stored: `missing_healthy_after = 0`, rows = 50,000. The second replay adds 0 rows; its duplicates equal the number replayed.
12. What I expect NOT to change: `stored_twice = 0` and `extra = 0` in every trial (the primary key and ON CONFLICT make a double row impossible), `dropped = 0`, no event the client gave up on, `ep_dlq_duplicates_total = 0` (no process is killed).

## Setup (planned)

| Item | Value |
| --- | --- |
| Server | ingest-api (`node --env-file=.env dist/main.js`, cpus 0,6, idempotency keys off) and ONE consumer-sink with `SINK_ROLE=both` (main + retry-tier consumer, cpus 1,7, `PG_POOL_MAX=6`, chunks up to 500, 2 partitions in parallel), both started by `run.sh` for every trial |
| Sysctls | none changed |
| Route / generator | `POST /v1/events`, k6 `constant-arrival-rate` 500/s through `loadtests/k6/runner.sh`, cpus 4,10; brokers 2,8,3,9; Postgres, registry, monitoring and the replay tool 5,11 |
| Matrix | 3 repeats x (poison: clean, correct, mis + flaky: correct, mis + outage: correct, mis-limited, mis-unlimited) = 24 trials, variant order reversed in even repeats; poison/flaky 60 s, outage 100 s with the outage from 20 to 80 s; tier delays 2 s / 10 s / 30 s; about 76 min |
| Dashboard | [C9 - Retry storm and misclassification](../../../../infra/observability/dashboards/stage-3/C9%20-%20Retry%20storm%20and%20misclassification.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. Every trial gets its own topics (main, `-retry-1..3`, `-dlq`, 6 partitions, RF 3), its own tenant and consumer groups, and fresh ingest-api and consumer-sink processes, so the sink's counters are the trial's counts. The variant is set only through the sink's start environment (`FAULT_ERRORS`, `CLASSIFIER_OVERRIDE`, `RETRY_MAX_RATE_PER_S`); the outage is armed and disarmed through `POST`/`DELETE /debug/faults`.
2. After k6 ends, `run.sh` waits until the main group and the retry-tier group have nothing left to read, then audits: rows by kind, missing healthy and marked events, the healthy events' `stored_at - received_at` (p50, p99, max), records on each tier topic and on the DLQ topic, `dlq_meta` by class, and the sink's counters (write transactions by result, retries, tier results, limiter refusals).
3. Recovery (flaky and outage parts): disarm the faults, replay the trial's dead letters with `tools/dlq-replay` (dry run, then `--execute`), audit again, replay the same dead letters once more and check that no row was added.
4. Numbers I will quote: the median and range over the 3 repeats of each variant. The correct variant of each part is the comparison for its mis variants; the clean trial is the base for database work per stored row.
5. A trial is discarded if: k6 dropped iterations > 0; any event the client gave up on; the sink or the API restarted during the trial; the status in `trials.tsv` is not `ok` (`DRAIN_TIMEOUT`, `ARM_FAILED`, `K6_FAILED`, `SQL_FAILED`); k6 CPU above 70 %. A trial whose marked count is not 300 (poison and flaky) is also discarded.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
