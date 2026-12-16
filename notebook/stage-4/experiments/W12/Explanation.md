# W12 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

Stage 4 claims that reprocessing is a safe, first-class operation: Path B's aggregates have deterministic keys and versions and are stored with replace semantics, so a backfill (`make processor-backfill`) or a full replay gives identical results. Path A must never be backfilled by re-inserting raw events. I want to measure, by replaying one day of data while live traffic continues:
- whether Path B is really identical after a backfill, row by row;
- how a design that adds instead of replacing behaves under the same replay;
- what a raw replay does to `events_raw` and Path A;
- how long a day takes to reprocess, and what the live traffic notices.

With the numbers I can decide whether backfills can be run during the day with live traffic, and I can write the runbook's numbers (time per day, expected live impact). It will also show with real numbers which designs must never be fed a replay.

## Hypothesis

- **Replacement makes reprocessing idempotent.** After the backfill, Path B's rows have the same keys, versions and counts as before; the day total equals the reference.
- **Additive writes double.** The additive table counts the day twice after the backfill; Path A counts it twice after the raw replay, while `events_raw FINAL` and Path B stay right.
- **The live traffic is barely affected.** The backfill runs in its own group and process, so the live processor's lag and the live Path B freshness stay near their baseline.

## Predictions (written before the run)

### Numbers used below

| Item | Value |
|---|---|
| Day | 86,400 events over 2026-11-28, 4 types, 3 source partitions |
| Path B keys of the day (1m) | 4 types x 1,440 minutes x 3 source partitions = 17,280 (about 5 events per key, so nearly all exist) |
| Windows of the day | 1m: 4 x 1,440 = 5,760; 1h: 4 x 24 = 96; 5m_s1m: about 4 x 1,444 = 5,776 |
| Live | 200 events/s; at the raw replay the topic holds the day plus about 200 x (30 + backfill + 15) = 15,000 to 20,000 live records |
| Watermark | out-of-orderness 10 s, timer tick 1 s, `EARLY_EMIT=false`: a 1m window is final about 10 s after its end |

### 1. Equality and doubling (all as counts over the day's 1m windows)

| Column | Prediction |
|---|---|
| `ref_day`, `b_day_initial`, `a_day_initial`, `add_day_initial` | 86,400 each (one final per key, so the additive table starts out right) |
| `backfill_rows_written` | about 17,280 (one re-sent row per 1m key; 1h and 5m rows go to their own tables) |
| `b_day_after_backfill` | 86,400 |
| `b_identical_after_backfill` | 1 |
| `diffs_ref_b_after_backfill` | 0 |
| `add_day_after_backfill` | **172,800** (doubled) |
| `raw_rows_day` | close to 172,800 (between 86,400 and 172,800, depending on how much the background merges collapsed before the count) |
| `raw_final_day`, `ref_day_after_replay`, `b_day_after_replay` | 86,400 |
| `a_day_after_replay` | **about 172,800** (only a batch that happens to have exactly the same offsets as a live-sink batch would be dropped by its token: I expect none or almost none) |
| `diffs_ref_b_end` | 0 |
| `diffs_ref_a_end` | about 11,600 (every 1m, 1h and 5m window of the day differs) |

### 2. Time to reprocess

- `backfill_s`: 10 to 30 s. That is node start-up and the consumer join (a few seconds), reading about 100,000 records at tens of thousands per second, the exit once the watermark passes the horizon (the live records are past it, so it does not need the 5 s quiet flush), and the agg sink writing about 17,280 + 1h and 5m rows.
- `raw_replay_s`: 5 to 15 s. That is start-up, then about 100,000 to 110,000 records in batches of 7,000, a few inserts per second per partition.

So one day of this tenant reprocesses in well under a minute; the cost scales with the records in the range.

### 3. Impact on live traffic

- `live_proc_lag_max_*`: the same order in all three phases (a few hundred records at most: one fetch at 200/s).
- `live_fresh_s_base`: the newest final window of the live tenant ends about 10 to 70 s behind its event-time head (10 s out-of-orderness plus up to a minute until the next window closes), so the median is about 40 s.
- `live_fresh_s_backfill` and `live_fresh_s_replay`: within a few seconds of the baseline median. `live_fresh_s_max_backfill` may rise by a few seconds if the agg role is busy with the backfill's burst (`agg_lag_max_backfill` up to about 20,000 records, drained in seconds).
- `live_cores_backfill` about equal to `live_cores_base`: the backfill runs in another process; the host has CPUs to spare.

### What I expect NOT to change

- The reference (`events_raw FINAL`) and Path B, through both replays.
- The live processor's late events, side output and dead letters: 0.
- All of the above identical in every repeat, except the times.

## Setup (planned)

| Item | Value |
| ---- | ----- |
| Pipeline | a full Stage 4 pipeline per repeat on throw-away topics (3 partitions): golden producer, live processor (:8042), sink raw + agg roles (:8032), the test databases |
| Replays | `tools/processor-reset backfill` of 2026-11-28 (temporary processor on :8041, own group); then a raw-role sink (:8031, own group) reading from the beginning with 7,000-row batches |
| Additive design | a SummingMergeTree fed by a materialized view on `agg_1m` that adds every written row of the day tenant |
| Load | 86,400 day events at once; 200 live events/s from the baseline to the end |
| Sysctls | none changed |
| Matrix | 3 repeats, about 12 min |
| Dashboard | [W12 - Backfill and reprocessing.json](../../../../infra/observability/dashboards/stage-4/W12%20-%20Backfill%20and%20reprocessing.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. `run.sh` checks the containers, the ports and the test env file, writes `env.txt`, builds and migrates.
2. Per repeat: pipeline and additive table; produce the day, settle, measure and save Path B's rows; start live traffic and sampling; 30 s baseline; backfill, measure, compare; 15 s; raw replay, measure; 15 s; stop live, settle, final diffs; drop the additive table.
3. I will quote the counts and the equality per repeat (they should be the same in all three), and medians of the 3 repeats for the times and the live-impact numbers.
4. Criteria for discarding a run, decided now:
   - status `ERROR` (a settle, the backfill or the replay timed out).
   - `b_day_initial` or `add_day_initial` not equal to `ref_day` (the starting point was already wrong).
   - live late events, side output or dead letters above 0 (panel 4.1, 4.2).

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
