# W2 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to know whether the processor's checkpoint protocol really gives the same aggregates after a crash at any step as a run that never crashed, and what a crash costs: how long the stream is not processed, how many events are read twice, and how many records are published twice. The e2e suite already proves the equality on a small stream (2,400 events). W2 repeats it on a stream large enough that the state, the replay and the timings are real. It also measures the other side of the protocol: what checkpointing costs while nothing goes wrong. Once I know both, I can explain the checkpoint protocol step by step with numbers, and choose `CHECKPOINT_INTERVAL_MS` from a measured trade-off (checkpoint cost against replay work) instead of keeping the 5 s default because it is the default.

## Hypothesis

With state and offset checkpointed in one Postgres transaction, a restart after a crash at any step gives aggregates identical to an uninterrupted run. A crash after records were published but before the next checkpoint produces duplicate emissions (the same key and version published again during the replay), and the version-replacing sink absorbs them, so the stored aggregates do not change.

The mechanism I think is behind it:

- Merging a batch is synchronous, so between two batches the state matches "every offset below `position`" exactly. The checkpoint stores that state and that offset together. Postgres commits both or neither, even if the process dies with the transaction open.
- After a restart the processor restores the last committed pair and reads Kafka again from its offset. Within one partition the replay is deterministic, so every window ends with the same final record (same key, version and content) as before the crash.
- Records published after the last checkpoint are published again. The ones built when a window fires are deterministic, so they repeat with the same (key, version). The sink keeps the highest version per key, so a repeat replaces itself.
- Records that were built but not yet published at checkpoint time are part of the checkpoint (the pending store), so a crash right after the checkpoint loses nothing.

For the interval sweep: replay work grows linearly with the interval (half an interval of events on average), and the checkpoint cost falls as 1 / interval, because every checkpoint rewrites the whole state blob.

## Predictions (written before the run)

Numbers used below: rate `R` = 2,000 events/s, 60 s per run = 120,000 events covering 1 h of event time (event time runs 60x faster than the wall clock), one source partition, default interval `I` = 5 s, crash armed at 30 s, session timeout 10 s.

1. **Equality.** `diffs_1m = diffs_1h = diffs_5m_s1m = 0` in every run that crashed: all six crash points and the SIGKILL at all four intervals. The three baselines are identical to each other (finals are deterministic within one partition), and each baseline's 1 h windows equal the SQL reference (`ref_diffs_1h = 0`), because the late events fall inside the still-open 1 h window. `fenced = 0` everywhere; every crash run has exactly one `restored` outcome.

2. **Downtime is the session timeout, not the protocol.** `downtime_ms` ≈ 10 s (the group waits for the dead member) + about 1 to 2 s (start node, connect, join) = **10.5 to 12.5 s** in every crash run, independent of the crash point and the interval.

3. **Replayed records = backlog + the protocol's share.** The backlog is what arrived while nothing consumed it: about 11.5 s x 2,000/s ≈ **23,000**. The protocol's share is the distance from the last good checkpoint to the crash:

   | Crash point (I = 5 s) | Distance to the last good checkpoint | Share (x R) | Predicted `replayed` |
   |---|---|---|---|
   | `before-checkpoint`, `during-checkpoint` | a whole interval: it dies exactly when the next checkpoint was due | 5 s x 2,000 = 10,000 | ≈ 33,000 |
   | `after-checkpoint-before-emit` | about 0: it dies right after a checkpoint committed | under one batch (≤ 1,000) | ≈ 23,000 |
   | `after-update`, `after-emit-before-checkpoint`, `after-side-output-before-checkpoint`, SIGKILL | random, uniform in 0..I | 0 to 10,000, mean 5,000 | ≈ 28,000 ± 5,000 |

   The clearest check: `before-checkpoint` and `during-checkpoint` replay about **10,000 more** records than `after-checkpoint-before-emit` (one interval x R), whatever the downtime is.

4. **Sweep: replay grows linearly with the interval.** The mean share is `I x R / 2`: 500, 2,000, 5,000 and 15,000 records for 0.5, 2, 5 and 15 s, so the mean `replayed` goes from about 23,500 to about 38,000. A slope of R / 2 = 1,000 records per second of interval. With only 3 random kill moments per interval the spread is large (a uniform distribution has a standard deviation of 0.29 x `I x R`: ±4,300 at 15 s), so I expect the trend to be clear at 5 and 15 s and lost in the noise between 0.5 and 2 s.

5. **Blob size.** At 30 s the processor has merged about 60,000 events. All of them are still inside the dedup horizon (1 h 2 min of event time), so the dedup index holds about 60,000 `tenant|event_id` entries. About 70 bytes of JSON each (id, separators, a timestamp) is 4.2 MB of JSON. The random hex of a UUID barely compresses (16 bytes of entropy), the rest does, so I expect about 25 bytes per id after gzip: **blob ≈ 1.5 MB at the crash** (I am unsure by a factor of 2), growing linearly through the run to about 3 MB at the end. The windows themselves are small: a few hundred entries.

6. **Checkpoint cost (from start to the crash, mean blob about 0.75 MB).** Checkpoints are taken on the 200 ms timer tick, so an interval that is not a multiple of 200 ms is rounded up: 500 ms becomes 600 ms.

   | Interval | Checkpoints/s | Bytes written/s ≈ 0.75 MB / interval | Time in checkpoints (mean ~50 ms each) |
   |---|---|---|---|
   | 500 ms (600 ms real) | 1.67 | ≈ 1.25 MB/s | ≈ 8 % |
   | 2 s | 0.5 | ≈ 375 KB/s | ≈ 2.5 % |
   | 5 s | 0.2 | ≈ 150 KB/s | ≈ 1 % |
   | 15 s | 0.067 | ≈ 50 KB/s | ≈ 0.3 % |

   The 50 ms is my guess for JSON.stringify + gzip of about 2 MB of JSON + one Postgres transaction with a 0.75 MB `bytea`. Bytes/s should follow 1 / interval closely (it is just arithmetic). The time share is the less certain one.

7. **Restore and recovery.** `restore_ms` (read two rows, inflate 1.5 MB, parse 4 MB of JSON, rebuild a 60,000-entry index, claim) ≈ **50 to 100 ms**. It depends on the blob size (where in the stream the crash happens), not on the interval. `recovery_ms` = restore + (replayed / catch-up rate). I have no measurement of the catch-up rate of one partition. If it is about 30,000 events/s, 23,000 to 38,000 records take **0.8 to 1.3 s**. In every case `recovery_ms` is much smaller than `downtime_ms`: the time until results are correct again is about 90 % session timeout.

8. **Duplicate emissions are finals of the replayed share, and nothing else.** One final per type per event-minute for `1m` and for `5m_s1m` (one sliding window ends each minute), 4 types, and event time runs 1 event-minute per wall-second: about **8 finals per second of stream**. The backlog was never published, so only the share counts:

   | Run | Seconds of stream replayed that were already published | Predicted `dup_final` |
   |---|---|---|
   | `before-checkpoint`, `during-checkpoint` | 5 s | ≈ 40 |
   | `after-checkpoint-before-emit` | ≈ 0 | ≈ 0 |
   | `after-update`, `after-emit-before-checkpoint`, `after-side-output-before-checkpoint` | 0 to 5 s | 0 to 40, mean ≈ 20 |
   | SIGKILL at 0.5 / 2 / 5 / 15 s | mean I / 2 | ≈ 2 / 8 / 20 / 60 |

   `dup_early` stays near 0. The replay runs about 15x faster than real time, so the 1 s early tick hardly fires during it. The few early records it builds have versions that the first run never published (other moments in the stream). So `dup_emissions` ≈ `dup_final`, and the replayed share of early records is far smaller than the first run's.

9. **The side-output point** is reached only when the late events are published (75 % of the stream, 45 s), so its `arm_to_crash_ms` ≈ 15,000. All the others are reached within a second of arming, except maybe `after-checkpoint-before-emit`, which needs unsent records at checkpoint time. I expect that to happen within a few checkpoints (under 20 s), not `NOT_HIT`.

What I expect NOT to change: the equality (with every point and every interval), the downtime (with the point or the interval), the restore time (with the interval), and the processor's events/s before the crash (the stream rate, 2,000/s).

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | `services/processor/dist/main.js` (built by `run.sh`), spawned by the bench through `tests/stream/src/pipeline.ts`, one instance at a time on port 8042, not CPU-pinned. `sink-clickhouse` (roles raw + agg) spawned the same way |
| Processor config  | `CHECKPOINT_INTERVAL_MS` = 5000 (baseline, points) or 500 / 2000 / 5000 / 15000 (sweep); `EARLY_EMIT=true` at 1 s; `TIMER_TICK_MS=200`; `CONSUMER_SESSION_TIMEOUT_MS=10000`; lateness 2 min, out-of-orderness 10 s, dedup on, `CHECKPOINT_EVERY_EVENTS=50000` (never reached: 15 s x 2,000 = 30,000) |
| Sysctls           | none changed |
| Route / generator | no HTTP: a paced Kafka producer in the bench writes straight to a throw-away source topic with 1 partition, 2,000 events/s for 60 s (120,000 events, 4 types, 1 tenant, event time 00:00 to 01:00), plus 200 events 44 min late at 45 s |
| Crash injection   | points: `POST /debug/faults?faults=processor:<point>@1` at 30 s, the processor SIGKILLs itself at the next hit. Sweep: SIGKILL from the bench at a seeded moment in 24 to 36 s |
| Storage           | the e2e test databases: ClickHouse `eventpulse_test`, Postgres from `services/sink-clickhouse/.env.test` |
| Matrix            | 3 repeats x (1 baseline + 6 points + 4 intervals) = 33 runs of about 95 s, about 52 min |
| Dashboard         | [W2 - Crash the processor mid-window.json](../../../../infra/observability/dashboards/stage-4/W2%20-%20Crash%20the%20processor%20mid-window.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. `run.sh` checks the containers, the port and the memory, builds the services, applies the test migrations and writes `env.txt`.
2. Each repeat starts with a baseline. The first baseline of the whole experiment is the reference for every `diffs_*` column. The other two baselines are compared with it as well (determinism between runs).
3. The other ten cells of a repeat run in an order rotated by 3 per repeat. Every run has its own topics, tenant, groups and processor id, and starts with no checkpoint (`fresh`).
4. In a crash run the bench scrapes the first processor's `/metrics` right after it is ready and right before the crash (checkpoint cost), crashes it, restarts it at once without fault injection, waits until all events are merged, flushes, waits for the sink, then measures equality, duplicates, restore, recovery and replay (`summary.tsv`). The time windows go to `runs.tsv` for the dashboard.
5. Medians over the 3 repeats per cell are what I will quote. Every single run is kept in `summary.tsv`.
6. Criteria for discarding a run, decided now:
   - status not `OK` (`NOT_HIT`: the armed point was never reached; `WRONG_EXIT`: the process died for another reason; `ERROR`).
   - `fenced` > 0, or any `refused` / `corrupt` restore.
   - emit errors or backpressure pauses during the run (dashboard row 4).
   - host memory available under 3 GB, or any swapping during the run.
   - If the baselines differ from each other, or a baseline's `ref_diffs_1h` ≠ 0, the equality comparison of that repeat is not valid (the reference itself moved). That would be a finding to explain, not a run to discard silently.
   - A run with `diffs` ≠ 0 is **not** discarded: it is the result the experiment exists to catch. I will check its log in `runs.jsonl` before believing it.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
