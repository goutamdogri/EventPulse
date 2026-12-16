# W8 Duplicates in ClickHouse

Why this experiment and what I expect: see [notebook/stage-4/experiments/W8/Explanation.md](../../../../notebook/stage-4/experiments/W8/Explanation.md)

## 1. Run the server

There is no server to start by hand. [run.sh](run.sh) has three phases:

```
scn    run.sh --docker exec clickhouse-client--> eventpulse_w8.<variant>_<scenario> + _mv -> _mvt  (a mini Path A)
final  run.sh --docker exec clickhouse-client--> eventpulse_w8.big  (events_raw's engine and key, 20M rows)
proc   run.sh -> vitest (tests/stream/bench/w8.bench.ts) -> golden producer -> Kafka (throw-away topics)
              -> processor (:8042, PROCESSOR_DEDUP true/false) -> sinks -> ClickHouse test databases
```

- `scn` and `final` need only ClickHouse (`make ch-up`, or `make up`). `proc` also needs Kafka, Schema Registry and Postgres (`make up`) and a free port 8042 (stop a live processor that uses it): the bench starts its own processor and sinks from `dist/`, like the stream tests.
- Prometheus, node_exporter and Grafana only for the dashboard. The processor of the proc phase is scraped on :8042.
- Nothing else should query ClickHouse during the final phase's query windows.
- Nothing is CPU-pinned.

## 2. Run configuration

**scn: how duplicates get in, and which layer stops them.** Per repeat, every (variant, scenario) gets a fresh table with the columns, partitioning and sort key of `events_raw`, plus a mini Path A: a materialized view counting rows per (tenant, type, minute) into an AggregatingMergeTree (deduplication window 1000), like `clickhouse/migrations/0002_path_a.sql`.

1. Base load: 1M rows (one day, `2026-11-27`) as 100 inserts of 10k rows, each with its own `insert_deduplication_token` (`b0` .. `b99`) and `deduplicate_blocks_in_dependent_materialized_views = 1`: what the sink sends.
2. The scenario re-inserts the rows of the last 10 batches (100k rows).
3. Counts right away, then `OPTIMIZE TABLE ... FINAL`, then the counts again.

| Variant | Engine | `non_replicated_deduplication_window` |
|---|---|---|
| `rmt` | `ReplacingMergeTree(inserted_at)` | 1000 (`events_raw` today) |
| `rmt0` | `ReplacingMergeTree(inserted_at)` | 0 (no insert deduplication) |
| `plain` | `MergeTree` | 1000 |
| `plain0` | `MergeTree` | 0 |

| Scenario | The re-insert | Where it happens for real |
|---|---|---|
| `notoken` | the same 10 batches, no token | the sink with `CH_DEDUP_TOKEN=false`, or a client without tokens |
| `token` | the same 10 batches, the same tokens, MV dedup on | the sink retrying a batch after a timeout |
| `reshaped` | the same 100k rows as 4 batches with new tokens | a replay (offset rewind, restart) that cuts the batches differently |
| `mvoff` | the same 10 batches, the same tokens, MV dedup off | the default setting of `deduplicate_blocks_in_dependent_materialized_views` |

4 variants x 4 scenarios = 16 tables per repeat, x 3 repeats, about 12 minutes.

**final: what FINAL costs.** `eventpulse_w8.big` (events_raw's engine, key and window): 20M rows over 30 days (`2026-10-29 .. 2026-11-28`), 1,000 skewed tenants (`bench_0` about 10 %), merges allowed to settle. Then `SYSTEM STOP MERGES`, and 5 % of the rows (chosen by a hash) are inserted again with a newer `inserted_at`. Six queries, 2 untimed + 10 timed runs each, first unmerged, then after `START MERGES` and `OPTIMIZE FINAL`:

| Query | What it does |
|---|---|
| `tenant_hour` / `tenant_hour_final` | `bench_0`, the newest hour, count per minute; without / with `FINAL` |
| `day_count` / `day_count_final` | all tenants, the newest day, `count()`; without / with `FINAL` |
| `day_uniq` | the same day, `uniqExact(tenant_id, event_id)`: the distinct count, another way to ignore duplicates |
| `day_limit_by` | the same day, `LIMIT 1 BY` the sort key: the newest version of each row by hand |

One big table per repeat, about 9 minutes in all.

**proc: Path B.** The W8 bench streams 20,000 events (one hour of event time) plus 10 % true duplicates (the same event, `event_id` and content, a few positions later), through a full pipeline on throw-away topics, with `PROCESSOR_DEDUP=true` and `false`, order alternated per repeat. Per run: the reference (`events_raw FINAL`), Path A and Path B totals per window, raw rows with and without FINAL, and the processor's skipped-duplicates counter. 2 x 3 = 6 runs, about 7 minutes.

| Env | Default | Meaning |
|---|---|---|
| `RESULTS_NAME` | `w8-<date>` | results go to `results/$RESULTS_NAME/` |
| `PHASES` | `scn final proc` | which phases to run |
| `REPS` | 3 | repeats of every phase |
| `SCN_VARIANTS` / `SCENARIOS` | `rmt rmt0 plain plain0` / `notoken token reshaped mvoff` | the scn matrix |
| `SCN_ROWS` / `BATCH` | 1M / 10k | base load per scn table, rows per insert |
| `RETRY_BATCHES` / `RESHAPE_INTO` | 10 / 4 | batches re-inserted; batches the `reshaped` scenario cuts them into |
| `BIG_ROWS` / `DUP_PCT` | 20M / 5 | the final phase's table and its duplicate share |
| `WARMUP` / `WARM` | 2 / 10 | untimed / timed runs per query |
| `MERGE_WAIT_S` | 900 | longest wait for merges after the big load |
| `PROC_EVENTS` / `PROC_DUP_PCT` | 20000 / 10 | proc phase stream and duplicate share |
| `METRICS_PORT` | 8042 | the proc phase processor's metrics port |
| `SKIP_BUILD` / `SKIP_MIGRATE` | 0 / 0 | 1 = skip the pnpm build / the test-database migrations before proc |
| `CH_KEEP` | 0 | 1 = keep the tables (then `make w8-drop`) |

What each run records:

| File | Columns |
|---|---|
| `scn.tsv` (per repeat, variant, scenario) | `base_rows`, `reinserted_rows`; before merging: `rows`, `rows_final` (equal to `rows` for `plain*`: a MergeTree has no FINAL), `distinct_ids`, `patha_cnt` (Path A's count), `parts`; `dup_blocks_dropped` (`DuplicatedInsertedBlocks` of the re-inserts), `dup_inserts_written_0` (re-inserts that wrote 0 rows); after `OPTIMIZE FINAL`: `rows_merged`, `patha_cnt_merged`; `load_s` |
| `final.tsv` (per repeat, state, query) | `state` = `unmerged` / `merged`; `n`, `p50_ms`, `p95_ms` (server time), `read_rows`, `read_bytes`, `memory_bytes`, `result_rows` |
| `final_answers.tsv` (per repeat, state) | `day_count`, `day_count_final`, `day_distinct`, `active_parts`: the answers, not the cost |
| `final_tables.tsv` (per repeat) | `base_rows`, `dup_rows`, `load_s`, `merge_wait_s`, `dup_load_s`, `optimize_s`, `parts_unmerged`, `parts_merged` |
| `summary.tsv` (proc, per run) | `dedup`, `events`, `duplicates`, `sent`, `raw_rows`, `raw_final`, `proc_duplicates_skipped`, and per window (`1m`, `1h`, `5m`): `ref_*`, `a_*`, `b_*`, `a_minus_ref_*`, `b_minus_ref_*` |

## 3. Instrumentation needed

No new metric. scn and final read `system.query_log` (`ProfileEvents['DuplicatedInsertedBlocks']`, `written_rows`, `read_rows`, `memory_usage`, selected by `log_comment`), `system.parts` and the tables themselves.

ClickHouse (`job="clickhouse"`, :9363): `ClickHouseProfileEvents_DuplicatedInsertedBlocks`, `…InsertedRows`, `…SelectedRows`, `…SelectQuery`, `…SelectQueryTimeMicroseconds`, `…MergedRows`, `…FailedQuery`, `…Query`, `ClickHouseMetrics_Merge`, `ClickHouseMetrics_MemoryTracking`, `ClickHouseAsyncMetrics_CGroupMemoryUsed`.

Processor (`job="eventpulse-processor"`, :8042): `ep_processor_events_total`, `ep_processor_duplicates_total`, `ep_processor_side_output_total`, `ep_processor_dlq_total`. node_exporter: `node_cpu_seconds_total`.

## 4. Grafana panels

Every ClickHouse query has `job="clickhouse"` (omitted). `[w]` = `$__rate_interval`.

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | Duplicate blocks dropped / s | `rate(…DuplicatedInsertedBlocks[w])` | blips in `token` / `mvoff` of the window-1000 variants, nothing else |
| 1.2 | Rows inserted / s | `rate(…InsertedRows[w])` | a dropped block inserts 0 rows |
| 2.1 | Rows read / s | `rate(…SelectedRows[w])` | FINAL reads about the same rows |
| 2.2 | Average SELECT time | `rate(…SelectQueryTimeMicroseconds[w]) / rate(…SelectQuery[w]) / 1e6` | FINAL slower while unmerged |
| 2.3 | Merges running and rows merged / s | `ClickHouseMetrics_Merge`, `rate(…MergedRows[w])` | 0 while stopped, a burst at OPTIMIZE |
| 3.1 | ClickHouse memory | `ClickHouseMetrics_MemoryTracking`, `…CGroupMemoryUsed` | FINAL and LIMIT BY hold state |
| 3.2 | Host CPU by mode | `node_cpu_seconds_total` by mode / CPUs | |
| 3.3 | Processor: merged and duplicates skipped / s | `rate(ep_processor_events_total[w])`, `rate(ep_processor_duplicates_total[w])` | about 10 % skipped with dedup on, 0 with off |
| 4.1 | Failed queries / s | `rate(…FailedQuery[w])` | must be 0 |
| 4.2 | Side output and dead letters | `increase(ep_processor_side_output_total[1m])`, `…dlq_total` | must be 0 |
| 4.3 | Queries / s | `rate(…Query[w])` | no other load in the query windows |

Verify in Grafana Explore during a run:

```promql
rate(ClickHouseProfileEvents_DuplicatedInsertedBlocks{job="clickhouse"}[1m])
```

## 5. Run it

From the repo root.

```bash
# (a) the plan and the time estimate; creates and measures nothing
make w8-dry

# (b) plumbing trial: one repeat, small tables, ~5 min. Never quoted as a result
REPS=1 SCN_ROWS=200k BIG_ROWS=2M WARM=3 RESULTS_NAME=w8-trial loadtests/k6/stage-4/W8/run.sh

# (c) the full experiment: 48 scn tables, 3 big tables, 6 pipeline runs, ~30 min
make w8-run

# one phase only
PHASES=final loadtests/k6/stage-4/W8/run.sh

# charts of a finished run (results/<name>/charts/)
make w8-chart NAME=w8-20261216-1800
```

`run.sh` does, in order: print the plan; check the containers (ClickHouse; for proc also Kafka, Schema Registry, Postgres, a free :8042 and `services/sink-clickhouse/.env.test`); write `env.txt`; create `eventpulse_w8`; scn (per repeat, variant, scenario: create, base load, re-insert, count, optimize, count, drop); final (per repeat: create, load, wait for merges, stop merges, re-insert 5 %, queries, start merges, optimize, queries, drop); proc (build, migrate the test databases, the vitest bench).

To look at the duplicate log of a table by hand while it exists (`CH_KEEP=1`):

```bash
docker exec ep-clickhouse clickhouse-client -q "SELECT query_id, written_rows, ProfileEvents['DuplicatedInsertedBlocks'] FROM system.query_log WHERE type = 'QueryFinish' AND log_comment LIKE 'w8%dup' ORDER BY event_time DESC LIMIT 20"
```

Results in `loadtests/k6/stage-4/W8/results/<RESULTS_NAME>/`:
- `runs.tsv`: one line per scn table, big table and pipeline run, with the phase, `start_epoch`, `loaded_epoch`, `end_epoch` and the status: the windows to zoom the dashboard to. Pipeline runs are also in `proc_runs.tsv`
- `scn.tsv`, `final.tsv`, `final_answers.tsv`, `final_tables.tsv`, `summary.tsv`, `runs.jsonl`: section 2
- `env.txt`: date, commit, machine, ClickHouse version and limits, the relevant settings
- `charts/`: from `make w8-chart`

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc.
- Creates the ClickHouse database `eventpulse_w8` (kept, empty at the end): one scn table at a time (about 100 MB) and one big table at a time (about 1 GB), dropped after their measurements (`CH_KEEP=1` keeps them; `make w8-drop` drops the database).
- The final phase runs `SYSTEM STOP MERGES eventpulse_w8.big` and `START MERGES` on that table only.
- The proc phase builds the services (`pnpm ... build`), migrates the test databases (`make migrate-test ch-migrate-test`), creates and deletes throw-away Kafka topics, and starts and stops its own processor and sinks.
- `system.part_log` and `system.query_log` keep the history (14 days TTL).

## 7. Analyze in Grafana

Dashboard: [infra/observability/dashboards/stage-4/W8 - Duplicates in ClickHouse.json](../../../../infra/observability/dashboards/stage-4/W8%20-%20Duplicates%20in%20ClickHouse.json) (generated from [dashboard.spec.json](dashboard.spec.json)). Import it in Grafana (Dashboards -> New -> Import -> upload the file) and pick the Prometheus datasource for `ds`.

Read it one phase at a time (the `phase` column of `runs.tsv`):
1. scn: row 1. A blip of dropped blocks in the `token` and `mvoff` cells of `rmt` and `plain`, none elsewhere. The per-table numbers are in `scn.tsv`.
2. final: row 2. From `loaded_epoch` to `end_epoch`: merges at 0 while the unmerged queries run, a burst at OPTIMIZE, then the merged queries. The per-query times are in `final.tsv`.
3. proc: row 3, panel 3.3. About 10 % of the records skipped with dedup on, none with off.
4. Row 4 the whole time: no failed queries, no side output or dead letters, no other load.
