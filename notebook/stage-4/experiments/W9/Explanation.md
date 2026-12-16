# W9 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

The Stage 4 design puts Kafka between ingest and ClickHouse and lets the sink retry a failed batch forever, with the same dedup token, while its lag grows. It claims that this isolates ClickHouse failures. I want to measure, for a slow, starved, cut, crashing ClickHouse, and one whose answers get lost:
- whether ingest (the producer into Kafka) and the processor (Path B) really keep their rate and latency;
- how fast the sink's lag grows, how long it takes after the fault to store the first row again, and how long the drain takes;
- whether the stored data is complete and free of duplicates afterwards: no missing offset, no half-written batch, no batch stored twice.

With the numbers I can decide whether the retry settings (500 ms .. 30 s backoff, 30 s request timeout) fit the freshness target, or whether the cap should be lower. I can also write the runbook's expectations for an outage: how big the lag gets and how long recovery takes.

## Hypothesis

- **Ingest and the processor are unaffected** by any ClickHouse fault: their rates stay at the input rate and the producer's send latency does not change.
- **The sink lags and recovers.** When ClickHouse is cut, killed, or loses its answers, the lag grows at the input rate. When it is slow or limited, the lag grows less or settles at a higher level. After the fault the lag drains, and the recovery time is dominated by the backoff's wait for its next attempt, not by the drain itself.
- **No half-written batches, no duplicates.** Inserts are atomic per block, and a retried batch whose first attempt was written is dropped by its token. So every offset is stored exactly once, also after a kill in the middle of an insert.

## Predictions (written before the run)

### Numbers used below

| Item | Value |
|---|---|
| Input | 2,000 events/s on 3 partitions (about 667/s each), 280,000 events per run |
| Fault | 60 s, from second 20 to second 80 |
| Batches | 10,000 rows or 1 s, per partition; buffer bound 40,000 rows per partition |
| Backoff | equal jitter: attempt n waits between cap/2 and cap, cap = 500 ms x 2^(n-1), at most 30 s |
| Request timeout | 30 s (`CLICKHOUSE_REQUEST_TIMEOUT_MS`) |
| Row size on the wire | about 350 bytes, so 2,000 rows/s is about 700 KB/s |

### 1. Ingest and the processor

In every fault: `produce_rate_fault` about 2,000/s (within 1 % of `produce_rate_warm`), `send_p99_ms_fault` the same as warm-up (Kafka does not know about ClickHouse), `proc_rate_fault` about 2,000/s, and `max_proc_lag` small (about one fetch, a few hundred to a few thousand records), the same as in `none`.

### 2. Lag, first insert and drain per fault

Baseline (`none`): the lag is about the input of one flush interval plus one insert, `baseline_lag` about 2,000 to 3,000.

The backoff after a 60 s outage: the waits are about 0.4 + 0.75 + 1.5 + 3 + 6 + 12 = 23.6 s for the first six attempts, then 15 to 30 s each. At second 60 of the outage a retry is somewhere in a 15 to 30 s wait, so the next attempt comes 0 to 30 s after the fault ends, on average about 12 s (the leftover of an interval drawn uniformly from 15 to 30 s: E[I²] / 2E[I] = 525 / 45 = 11.7 s).

| Fault | Lag during the fault | `max_lag` | `first_insert_s` | `drain_s` |
|---|---|---|---|---|
| `none` | flat | about 3,000 | about 0 | about 0 |
| `slow` (2 s per answer) | settles higher: every insert takes 1 s + 2 s, so the batches grow to about 3 s of input | about 6,000 to 8,000, flat | about 0 | about 0 to 5 s |
| `bw` (100 KB/s) | grows at about 2,000 - 290 = 1,700/s (100 KB/s is about 290 rows/s) | about 100,000 | about 0 (slow inserts keep going) | 5 to 20 s |
| `cut` | grows at 2,000/s | about 120,000 + 2,000 x first_insert_s, about 145,000 | 0 to 30 s, mean about 12 s | first_insert_s + 3 to 10 s |
| `ackloss` | grows at 2,000/s (every answer lost) | about 145,000 to 180,000 | 0 to 30 s (an attempt still hanging on its 30 s timeout, or a backoff wait) | first_insert_s + 3 to 10 s |
| `cpu` (0.2 cores) | small growth: inserts of about 670 rows plus the views should still fit in 0.2 cores, but slower | 5,000 to 20,000 | about 0 | 0 to 10 s |
| `kill` | grows at about 1,700/s for 5 s, then 2,000/s; the outage lasts 55 s + the restart (5 to 20 s) | about 150,000 to 190,000 | restart + 0 to 30 s | first_insert_s + 3 to 10 s |

The drain itself: once the sink inserts full 10,000-row batches, one per partition at a time, I expect a peak of 20,000 to 60,000 rows/s (`peak_drain_rows_s`). So a 150,000 lag is gone in about 3 to 10 s once inserts work again. **For cut, ackloss and kill, more than half of the recovery time will be the backoff wait, not the drain.**

`not_ready_s`: readiness needs the last ping or insert to have succeeded, so it turns false soon after the fault starts and true at the first success: about 60 s + first_insert_s for cut and kill. For ackloss it is false only after the first timeout (30 s in). For slow, bw and cpu it stays about 0 (inserts succeed, slowly).

`retries` (failed attempts, 3 partitions): cut about 3 x 8 = 24 (attempts at about 0.4, 1.1, 2.6, 5.6, 11.6, 23.6, then every 15 to 30 s); ackloss about 3 x 2 = 6 (each attempt waits 30 s for its timeout); kill like cut, plus 3 for the inserts cut off by the kill; slow, bw, cpu 0 unless an insert passes the 30 s timeout.

### 3. Stored data

- `missing_offsets` = 0 in every run.
- `dup_rows` = 0 in every run. In `ackloss` the batches written during the fault are retried with their tokens, so ClickHouse drops them: `token_hits` about 3 (one per partition: the first attempt that gets its answer back, after the fault), and up to 6 if every timed-out attempt was written.
- `kill`: a batch that was only partly transferred when ClickHouse died is not stored at all, so the retry stores it once (no duplicated run shorter than a batch). A batch that ClickHouse had committed just before dying, whose answer never left, is dropped by its token on the retry (a token hit, not a duplicate), because a process kill does not lose what the page cache already holds.
- `raw_final` = `raw_rows` = 280,000, and `a_minus_ref` = `b_minus_ref` = 0 for 1m, 1h and 5m (the reference is 280,000 / 280,000 / 1,400,000).

### What I expect NOT to change

- The producer's rate and send latency, the processor's rate and lag: identical to `none` in every fault.
- Dead letters and bisected batches: 0 (an outage is a retryable error, never a data error).
- The sink and the processor never exit.

## Setup (planned)

| Item | Value |
| ---- | ----- |
| Pipeline | a full Stage 4 pipeline per run on throw-away topics (3 partitions): bench producer, processor (:8042), sink raw + agg roles (:8032) with CLICKHOUSE_URL through Toxiproxy `ch` (:18123), the test databases |
| ClickHouse | the shared `ep-clickhouse` container (4 CPUs, 6 GB unless `CH_CPUS` / `CH_MEM` say otherwise). Nothing CPU-pinned |
| Load | 2,000 events/s for 140 s (20 s warm-up, 60 s fault, 60 s after), event time = wall time, one day partition |
| Faults | none; slow (2 s latency on answers); bw (100 KB/s on inserts); cut (proxy disabled); ackloss (answers dropped); cpu (`docker update --cpus 0.2`); kill (5 s of bw, then `docker kill -s KILL`, `docker start` at the fault end) |
| Sink settings | production defaults: 10,000 rows / 1 s, backoff 500 ms .. 30 s, unhealthy after 30 s, request timeout 30 s |
| Sysctls | none changed |
| Matrix | 7 faults x 3 repeats = 21 runs, order rotated per repeat, about 64 min |
| Dashboard | [W9 - ClickHouse slow or down.json](../../../../infra/observability/dashboards/stage-4/W9%20-%20ClickHouse%20slow%20or%20down.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. `run.sh` checks the containers, the proxy, the ports and the test env file, records ClickHouse's CPU limit, writes `env.txt`, builds and migrates.
2. Per run: fresh pipeline; producer and 1 s sampler start; at 20 s the fault is applied, at 80 s removed (for kill: the container started and waited for); the producer stops at 140 s; the bench waits for the raw sink to drain, then checks the stored rows by Kafka offset, settles Path B and compares the totals.
3. I will quote medians of the 3 repeats per fault for the times and lags, and every repeat for the data checks (one missing or duplicated row matters).
4. Criteria for discarding a run, decided now:
   - status `ERROR` (the run did not finish, or a fault could not be applied or removed).
   - a fault still active after `fault_end_epoch` (a toxic or the CPU limit left in place): visible as a lag that never drains.
   - other load on ClickHouse during the run, or a run where the warm-up lag was already above 10,000 (the pipeline had not settled).

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
