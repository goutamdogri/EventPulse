# W8 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

EventPulse is at-least-once from Kafka to ClickHouse, and the design says duplicates are handled by three layers: the sink's `insert_deduplication_token` (insert deduplication, window 1000), `events_raw` being a `ReplacingMergeTree(inserted_at)` read with `FINAL`, and the processor's dedup index for Path B. Path A (materialized views) relies on the first layer alone. I want to measure:
- which kind of duplicate each layer stops and which it lets through: a sink retry, a retry without a token, a replay cut into different batches;
- what happens to Path A in each case, since a view cannot be corrected after the fact;
- what `FINAL` costs on a table with duplicates still waiting for a merge, compared with the same query without it and with the other ways to ignore duplicates;
- whether Path B with `PROCESSOR_DEDUP=true` really matches the reference when the stream carries true duplicates, and by how much it is off with the index turned off.

With the numbers I can decide whether reading `events_raw` with `FINAL` everywhere is affordable, and which kinds of duplicates Path A will count, so they must be prevented upstream. I can also decide whether the processor's dedup index is worth its memory.

## Hypothesis

- **Insert deduplication catches retries, not replays.** A re-insert of the same batches with the same tokens writes nothing (and the views run on nothing). The same rows without a token, or cut into different batches, are all written, in every variant.
- **Only ReplacingMergeTree removes what gets through, and only for `events_raw`.** `FINAL` and a forced merge bring the raw count back to the distinct count; a plain MergeTree keeps the copies forever. Path A keeps every copy that was written, merge or not.
- **FINAL costs CPU, not reads.** On unmerged data a FINAL query reads about the same rows as the plain one but takes a few times longer; on merged data the difference shrinks.
- **The processor's dedup index makes Path B exact.** With it on, Path B matches the reference; with it off, Path B is above the reference by exactly the number of duplicates in each window.

## Predictions (written before the run)

### Numbers used below

| Item | Value |
|---|---|
| scn base load | 1,000,000 rows, one day, 100 inserts of 10,000 rows, tokens `b0` .. `b99` |
| scn re-insert | the last 10 batches = 100,000 rows (`reshaped`: as 4 inserts of 25,000) |
| Path A view target | AggregatingMergeTree, deduplication window 1000, in every variant |
| final table | 20,000,000 rows over 30 days = 666,667 rows per day; `bench_0` about 10 % |
| final duplicates | 5 % = about 1,000,000 rows, about 33,300 per day, merges stopped |
| proc stream | 20,000 events + 10 % = 2,000 true duplicates, 22,000 records |

### 1. scn: which layer stops what

The re-inserted rows have the same tenant, type, `occurred_at` and `event_id` as the originals, so a ReplacingMergeTree collapses each pair. They differ only in `inserted_at` (the default `now64()`), so without a token their block hash differs from the original's.

| Variant / scenario | rows | rows_final | patha_cnt | dup blocks dropped | rows_merged | patha_cnt_merged |
|---|---|---|---|---|---|---|
| `rmt` notoken | 1.1M | 1.0M | 1.1M | 0 | 1.0M | 1.1M |
| `rmt` token | 1.0M | 1.0M | 1.0M | 10 | 1.0M | 1.0M |
| `rmt` reshaped | 1.1M | 1.0M | 1.1M | 0 | 1.0M | 1.1M |
| `rmt` mvoff | 1.0M | 1.0M | 1.0M | 10 | 1.0M | 1.0M |
| `rmt0` notoken | 1.1M | 1.0M | 1.1M | 0 | 1.0M | 1.1M |
| `rmt0` token | 1.1M | 1.0M | **1.0M** | 10 (in the view's target) | 1.0M | 1.0M |
| `rmt0` reshaped | 1.1M | 1.0M | 1.1M | 0 | 1.0M | 1.1M |
| `rmt0` mvoff | 1.1M | 1.0M | 1.1M | 0 | 1.0M | 1.1M |
| `plain` notoken / reshaped | 1.1M | 1.1M | 1.1M | 0 | 1.1M | 1.1M |
| `plain` token / mvoff | 1.0M | 1.0M | 1.0M | 10 | 1.0M | 1.0M |
| `plain0` token | 1.1M | 1.1M | **1.0M** | 10 (in the view's target) | 1.1M | 1.0M |
| `plain0` notoken / reshaped / mvoff | 1.1M | 1.1M | 1.1M | 0 | 1.1M | 1.1M |

The reasoning per scenario:
- **notoken**: the block hash includes `inserted_at`, which is new, so nothing is recognised: +100,000 everywhere, in Path A too. `distinct_ids` stays 1,000,000 in every cell.
- **token**: with window 1000 the 10 tokens are among the last 100 ids, so all 10 blocks are dropped and the view does not run (+0 raw, +0 Path A). With window 0 the source table writes them (+100,000 raw). The view's block gets an id derived from the same token, and the view's target remembers the base load's ids (window 1000), so I expect it to be **dropped in the view** (Path A stays 1.0M while the raw table has 1.1M). This is the one prediction I am least sure of; it depends on how this ClickHouse version derives the view's block id.
- **reshaped**: 4 new tokens, 4 new blocks: +100,000 everywhere. Insert deduplication cannot help a replay.
- **mvoff**: with window 1000 the source drops the blocks and the views never run, so the setting does not matter (+0 everywhere). With window 0 the source writes them and the view's block is not checked: +100,000 everywhere. Comparing `rmt0 token` with `rmt0 mvoff` shows what the setting does.
- **After OPTIMIZE FINAL**: `rmt*` back to 1,000,000 in every scenario (the copies are in the same day partition). `plain*` unchanged. Path A **never** changes: `patha_cnt_merged = patha_cnt` in all 48 cells.
- `dup_inserts_written_0` = 10 exactly where blocks were dropped from the source table (`rmt`, `plain` with token / mvoff), 0 elsewhere (a view-only drop still writes the source rows).

### 2. final: the price of FINAL

Answers (newest day, unmerged): `day_count` about 666,667 + 33,300 = 700,000; `day_count_final` = `day_uniq` = `day_limit_by` = 666,667. `tenant_hour` about 27,800 x 10 % = 2,780 rows per hour for `bench_0`, plus 5 %: about 2,920 without FINAL. After OPTIMIZE FINAL every pair is in one part, so all four day answers are 666,667 and `tenant_hour` = `tenant_hour_final`.

Cost, unmerged:
- **read_rows**: `tenant_hour_final` reads about the same rows as `tenant_hour` (the same key range, in more parts). FINAL has to read the sort-key columns and `inserted_at` as well, so `read_bytes` grows more than `read_rows`.
- **Time**: `tenant_hour_final` 1.5 to 4x `tenant_hour`. `day_count` may be answered almost from part metadata (the filter covers the whole partition), so `day_count_final` could be 10x or more slower; the absolute FINAL time is what matters there, about 700,000 rows read and merged, which I expect in the tens of milliseconds.
- **Memory**: FINAL a few MB (it streams through sorted parts); `day_uniq` holds about 667k ids, tens of MB; `day_limit_by` about the same or more (a sort of 700k keys). Both slower than `day_count_final`.

Cost, merged: one part per day, so FINAL has little to merge. I expect `tenant_hour_final` within 1.5x of `tenant_hour` and `day_count_final` much closer to its unmerged plain time. `parts_unmerged` is about 30 more than `parts_merged` (the duplicate insert adds parts to every day).

### 3. proc: Path B with and without its dedup index

The duplicates are separate Kafka records (other offsets), so the sink's token does not catch them. Most land in the same sink batch as their original, and a ReplacingMergeTree collapses equal keys inside one inserted block (`optimize_on_insert`), so `raw_rows` should be close to 20,000 already, and `raw_final` = 20,000 exactly. The view, I expect, sees the block as inserted, before that collapse.

| Run | ref (1m / 1h / 5m) | Path A minus ref (1m / 1h / 5m) | Path B minus ref (1m / 1h / 5m) | duplicates skipped |
|---|---|---|---|---|
| dedup on | 20,000 / 20,000 / 100,000 | +2,000 / +2,000 / +10,000 | 0 / 0 / 0 | about 2,000 |
| dedup off | 20,000 / 20,000 / 100,000 | +2,000 / +2,000 / +10,000 | +2,000 / +2,000 / +10,000 | 0 |

(The 5m window slides by 1 minute, so every event is in 5 windows.) If Path A turns out equal to the reference, the view runs on the collapsed block, and Path A is safe from duplicates inside one batch (but not across batches).

### What I expect NOT to change

- `distinct_ids` (1,000,000) in every scn cell, and `raw_final` (20,000) in every proc run.
- The reference totals between dedup on and off.
- Failed queries, processor side output and dead letters: 0.

## Setup (planned)

| Item | Value |
| ---- | ----- |
| Server | the running `ep-clickhouse` container (4 CPUs, 6 GB unless `CH_CPUS` / `CH_MEM` say otherwise), driven by `clickhouse-client` in the container; the proc phase starts its own processor (:8042) and sinks. Nothing CPU-pinned |
| scn | 4 variants (`rmt`, `rmt0`, `plain`, `plain0`: engine x deduplication window 1000 / 0) x 4 scenarios (`notoken`, `token`, `reshaped`, `mvoff`), each a fresh table with a mini Path A view; 1M base rows, 100k re-inserted |
| final | `ReplacingMergeTree(inserted_at)`, events_raw's key, 20M rows over 30 days, merges stopped, +5 % duplicates; 6 queries x (2 + 10) runs, unmerged then merged |
| proc | 20,000 events + 10 % true duplicates, one hour of event time, through the full pipeline; `PROCESSOR_DEDUP` true / false |
| Data | generated in ClickHouse from hashes of the row number: every variant and repeat gets the same rows |
| Sysctls | none changed |
| Matrix | 3 repeats of every phase: 48 scn tables, 3 big tables, 6 pipeline runs, about 30 min |
| Dashboard | [W8 - Duplicates in ClickHouse.json](../../../../infra/observability/dashboards/stage-4/W8%20-%20Duplicates%20in%20ClickHouse.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. `run.sh` checks the containers, writes `env.txt` and creates `eventpulse_w8`.
2. scn, per repeat, variant and scenario: create, base load, re-insert, count (raw, FINAL, distinct, Path A, parts), read the dropped blocks from `system.query_log`, `OPTIMIZE FINAL`, count again, drop.
3. final, per repeat: create, load, wait for merges, stop merges, re-insert 5 %, record answers and run the 6 queries, start merges, optimize, record answers and run them again, drop.
4. proc: the W8 bench, 6 runs, order alternated per repeat.
5. I will quote the scn counts (they should be identical in every repeat), the medians of the 3 repeats of each final query's median server time, and the proc differences per window.
6. Criteria for discarding a run, decided now:
   - status not `OK` in `runs.tsv`, or a bench run not `OK`.
   - an scn repeat whose counts differ from the other repeats (the data is the same, so a difference means a fault).
   - in final, `parts_unmerged` not above `parts_merged` (the merges were not really stopped), or other queries on the server during a query window (panel 4.3).
   - in proc, side output or dead letters above 0 (panel 4.2), or `raw_final` not equal to the events.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
