# C12 Experiment explanations

Status: PRE-RUN. Written 2026-12-15 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to measure what one bad message inside a batch costs the sink, with no isolation (the Stage 2 behaviour), with the bisection the sink already does, and with a per-row fallback I added for this experiment. The sink writes 500 rows per transaction to be fast, and a single poison row fails all 500, so the way the failure is isolated decides both how long healthy rows wait and how much database work is thrown away. Once I know the numbers I can choose the isolation strategy and chunk size with data, and explain the batch-efficiency vs failure-isolation trade-off with my own measurements.

## Hypothesis

From the PRD: one bad message fails the whole batch; naive retry reprocesses good messages repeatedly.

What I think happens in EventPulse, from the code:

- Naive (`SINK_DLQ_ENABLED=false`): the first chunk that holds a poison row throws, the Kafka client reads the same batch again at once, and it throws again. A hot loop that stores nothing on that partition, forever. Every loop is one failed transaction with the same 500 rows.
- Bisect: the failed chunk is split in halves until the bad row is alone; the 499 good rows are stored in about 9 transactions and the bad one goes to the DLQ. About 19 transactions per poisoned chunk, so the drain is a few times slower than clean, not hundreds.
- Per-row: the failed chunk is written one row per transaction, 501 transactions whatever the number of bad rows. Each pays the fixed cost of a transaction, so the drain is far slower than bisect when bad rows are rare.
- As the poison density grows, bisection writes more and more of its tree and gets closer to per-row.

## Predictions (written before the run)

Common numbers: 25,000 events per trial, 1 partition, chunks of 500, so 25,000 / 500 = 50 chunks. Marked events: 1 in 500 = 50, 1 in 50 = 500, 1 in 10 = 2,500, i.e. about 1, 10 and 50 per chunk.

Cost model (my guess, to be checked with panel 2.5): a committed transaction costs `c0 + c1 x rows`, with `c0` about 2 ms (pool, BEGIN, INSERT, `sink_offsets` upsert, COMMIT with fsync) and `c1` about 0.04 ms per row (a 500-row transaction about 22 ms). A failed transaction here costs about 1 ms (the injected error throws before the INSERT, so only BEGIN and ROLLBACK). One DLQ publish (acks=all) plus its `dlq_meta` insert about 10 ms per chunk.

Transactions per poisoned chunk (the tree of halves has 9 levels for 500 rows, since 2^9 = 512):

| bad rows per chunk | bisect | per-row |
|---|---|---|
| 1 (1 in 500) | 1 + 2 x 9 = **19** (10 failed, 9 ok) | 1 + 500 = **501** (2 failed, 499 ok) |
| 10 (1 in 50, 50 apart) | failing nodes per level 1, 2, 4, 8, then 10 on levels 4..8 = 65 splits, 1 + 2 x 65 = **about 131** | **501** |
| 50 (1 in 10, 10 apart) | 1 + 2 + 4 + 8 + 16 + 32 + 50 + 50 + 50 = 213 splits, 1 + 2 x 213 = **about 427** | **501** |

1. **clean**: 50 transactions, 0 failed. Per chunk about 22 ms + a Kafka commit, so the drain is about 50 x 30 ms = **1.5 s**, a few seconds with the start-up of the first fetch. `tx_per_1k_rows` = 50 / 25 = 2.
2. **naive-500**: `rows` close to 0 (at most the rows before the first poisoned chunk; with chunk 0 = events 0..499 holding event 499, nothing). `missing_healthy` about 24,950. Failed transactions at the loop rate: Stage 2 measured about 28 loops/s for a parse error; here each loop also opens a transaction, so I expect **15 to 30 loops/s**, i.e. 900 to 1,800 failed transactions in the 60 s hold, with 500 rows each = **450,000 to 900,000 rows thrown away** for 0 stored. `chunkfail_poison` equals the failed transactions. Lag stays at 25,000. Status `STUCK`.
3. **bisect-500**: 50 x 19 = **950 transactions** (500 failed). Per chunk: 10 failed x 1 ms + 9 ok x 2 ms + 499 rows x 0.04 ms + 10 ms DLQ = about 58 ms, so a drain of about 50 x 60 ms = **3 s, about 2 times clean**. Isolation time p50 about **50 ms**. Rows in failed transactions per chunk 500 + 250 + 125 + 63 + 32 + 16 + 8 + 4 + 2 + 1 = about 1,000, so `wasted_rows_per_row` about **2**.
4. **per-row-500**: 50 x 501 = **25,050 transactions**. Per chunk 500 one-row transactions x 2 ms = about 1 s, so the drain is about **50 s, 15 to 20 times bisect** and about 30 times clean. Isolation time p50 about **1 s**. `wasted_rows_per_row` about 1 (500 + 1 per chunk).
5. **bisect-50**: about 50 x 131 = **6,550 transactions**; per chunk about 75 failed x 1 ms + 56 ok x 2 ms + 20 ms rows + 10 ms DLQ = about 0.2 s, drain about **11 s**. per-row-50: again about 25,050 transactions and about **50 s**.
6. **bisect-10**: about 50 x 427 = **21,350 transactions**; per chunk about 263 failed x 1 ms + 164 ok x 2 ms + 18 ms rows + 20 ms DLQ = about 0.63 s, drain about **32 s**. per-row-10: about 25,050 transactions, about **48 s**. So the gap closes from about 17 times (1 in 500) to about **1.5 times** (1 in 10), and bisect is still the faster one at every density I run. With a real poison (failed transactions that do real work in Postgres) the crossover would come earlier.
7. Correctness, in every bisect and per-row trial: `missing_healthy = 0`, `missing_marked` = `kafka_dlq` = `dlq_meta_rows` = the marked count (50 / 500 / 2,500), `stored_twice = 0`, `extra = 0`, `duplicates = 0`, `chunkfail_poison = 0`, isolations = 50 (one per chunk). The two strategies must produce exactly the same stored rows and dead letters; only the time and the number of transactions differ.
8. What should not change: the produce phase is the same in every case (k6 `dropped = 0`, all 202). The DLQ class is PERMANENT_DB for every dead letter. The pool wait stays near 0 (one partition, one write at a time).

## Setup (planned)

| Item | Value |
| --- | --- |
| Server | ingest-api (produce phase only) and one consumer-sink (drain phase only), `node --env-file=.env dist/main.js`; ingest-api on cpus 0,6, sink on 1,7, `SINK_ROLE=main`, chunks of 500, `PG_POOL_MAX=4`, DLQ on (except naive), retry tiers on |
| Sysctls | none changed |
| Route / generator | `POST /v1/events`, k6 `constant-arrival-rate` 500/s for 55 s through `loadtests/k6/runner.sh`, cpus 4,10 |
| Fault | `FAULT_ERRORS=consumer:before-insert=22P05x*:marker=c12poison` (every write of a chunk with a marked row fails with PERMANENT_DB) |
| Matrix | 8 cases (clean, naive-500, bisect-500 / 50 / 10, per-row-500 / 50 / 10) x 3 repeats = 24 trials, 25,000 events each, 1 partition, about 57 min; order reversed in even repeats |
| Other pinning | Kafka brokers 2,8,3,9; Postgres, schema registry and monitoring 5,11 |
| Dashboard | [C12 - Poison inside a batch](../../../../infra/observability/dashboards/stage-3/C12%20-%20Poison%20inside%20a%20batch.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. Per trial: fresh topics (1 partition), the API starts, k6 sends 25,000 events while no sink is running, the API stops, and the Kafka end offset is checked.
2. The sink starts with the case's settings. The drain is timed from "partition assigned" to "everything consumed" (the sink's consumed counter, read every 0.2 s). Naive is watched for 60 s and then stopped.
3. After the drain: the row audit (`sql/audit.sql`), the DLQ end offset and `dlq_meta` count, and the sink's counters from `/metrics`. The numbers I compare are medians over the 3 repeats of `drain_s`, `tx_ok + tx_err`, `tx_per_isolation`, `isolation_s_avg` and `wasted_rows_per_row`.
4. All trials are measured trials; there are no probe runs (nothing heavy runs during a drain).
5. A trial is discarded, decided now: k6 `dropped > 0` or `produced < 25,000` (`SHORT_BACKLOG`); a sink restart inside the drain (uptime panel); `DRAIN_TIMEOUT`; a chunk size p50 well under 500 (the per-chunk poison numbers no longer hold); `missing_healthy > 0` in a bisect or per-row trial is not a discard but a finding (a bug), and is reported.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
