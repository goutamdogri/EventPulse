# W10 Partition granularity

Why this experiment and what I expect: see [notebook/stage-4/experiments/W10/Explanation.md](../../../../notebook/stage-4/experiments/W10/Explanation.md)

## 1. Run the server

There is no server to start by hand. [run.sh](run.sh) works inside the running ClickHouse container (`ep-clickhouse`, limited by `CH_CPUS` / `CH_MEM`, default 4 CPUs / 6 GB) through `clickhouse-client`, in its own database `eventpulse_w10`. One table exists at a time: it is created, filled, fed live inserts, queried, trimmed and dropped.

```
run.sh --docker exec clickhouse-client--> eventpulse_w10.raw_<variant>  (base INSERT ... SELECT, 300 live INSERTs, q1..q3, drop a day)
       --background sampler every 2 s--> system.parts                    (active parts -> timeline.tsv)
                                     --> system.part_log / query_log     (parts written, merges, mutations, query costs)
```

- Only ClickHouse must be running (`make ch-up`, or `make up`). Prometheus, node_exporter and Grafana only for the dashboard.
- Nothing else should query or insert into ClickHouse during a run: the dashboard's part counts are server-wide.
- Nothing is CPU-pinned.

## 2. Run configuration

Three tables with events_raw's columns and sort key `(tenant_id, type, occurred_at, event_id)`, plain MergeTree, differing only in the partition key:

| Variant | `PARTITION BY` | Partitions for 30 days |
|---|---|---|
| `hour` | `toYYYYMMDD(occurred_at) * 100 + toHour(occurred_at)` | about 720 |
| `day` | `toYYYYMMDD(occurred_at)` (events_raw today) | 30 |
| `month` | `toYYYYMM(occurred_at)` | 2 (3 days of October, 27 of November) |

Per table:
1. **Base**: 20M rows over 30 days (`2026-10-29 .. 2026-11-28`, 1,000 skewed tenants with `bench_0` about 10 %, 21 skewed types) in one `INSERT ... SELECT` with 2M-row blocks; merges allowed to settle.
2. **Live**: 300 inserts of 2,000 rows, back to back, like the sink's batches. 95 % of each batch is in the newest hour (`2026-11-27 23:00`); 5 % is late by `pow(u, 3) x 168 h` (median 21 h, at most 7 days), so a batch also writes into older partitions.
3. **Queries right after the live inserts** (merges still running), then **after the merges settle**: 2 untimed + 10 timed runs each.

| Query | Filter | What it stresses |
|---|---|---|
| `q1` | `bench_0`, the newest hour, count per minute | the dashboard query: few rows, one partition in every variant |
| `q2` | all tenants, the newest day, count per hour | no tenant filter: only partition pruning can limit the scan by time |
| `q3` | `bench_0`, all 30 days, count per day | a wide range: every partition, and every part, is opened |

4. **Remove the oldest day** (`2026-10-29`), the way each variant has to: `hour` drops 24 partitions, `day` drops 1, `month` must run `ALTER TABLE ... DELETE` (a mutation that rewrites the October parts).

3 variants x 3 repeats = 9 tables, order rotated per repeat, about 45 minutes (the hour variant's merges dominate).

| Env | Default | Meaning |
|---|---|---|
| `RESULTS_NAME` | `w10-<date>` | results go to `results/$RESULTS_NAME/` |
| `VARIANTS` | `hour day month` | partition keys |
| `CH_REPS` | 3 | repeats |
| `CH_ROWS` | 20M | base rows per table |
| `LIVE_INSERTS` / `LIVE_BATCH` | 300 / 2000 | live inserts and rows per insert |
| `LATE_PCT` / `LATE_MAX_H` | 5 / 168 | share of late rows per insert, maximum lateness |
| `WARMUP` / `WARM` | 2 / 10 | untimed / timed runs per query |
| `MERGE_WAIT_S` | 600 | longest wait for merges (after the base load and after the live inserts) |
| `SAMPLE_S` | 2 | part-count sampling interval |
| `CH_KEEP` | 0 | 1 = keep the tables (then `make w10-drop`) |
| `MIN_FREE_DISK_GB` | 10 | refuse to start below this much free disk |

What each run records:

| File | Columns |
|---|---|
| `tables.tsv` (per repeat, variant) | the base load: `base_insert_ms`, `base_new_parts`, `base_merges`, `base_merge_ms`, `base_settle_s`, then `parts`, `partitions`, `bytes_on_disk`, `pk_bytes` |
| `live.tsv` (per repeat, variant) | `live_s`, `insert_p50_ms`, `insert_p99_ms`, `delayed_inserts`, `delayed_ms`, `new_parts`, `partitions_touched`, `parts_per_insert`, `peak_parts`, `peak_parts_in_partition`, `settle_s`, `parts_settled`, `max_parts_in_partition_settled`, `merges`, `merge_ms`, `merged_rows`, `merged_bytes` |
| `summary.tsv` (per repeat, variant, state, query) | `state` = `live` / `settled`; `n`, `p50_ms`, `p95_ms`, `read_rows`, `read_bytes`, `memory_bytes`, `selected_marks`, `selected_parts`, `result_rows`, `result_hash` (the same answer in every variant) |
| `lifecycle.tsv` (per repeat, variant) | `method`, `drop_ms`, `rows_before`, `rows_after`, `mutated_parts`, `mutated_read_rows`, `mutated_read_bytes`, `mutated_written_bytes` |
| `timeline.tsv` (every 2 s, live phase to settled) | `active_parts`, `max_parts_in_partition`, `partitions`, `merges_running` |
| `explain/<variant>_<state>_<query>.txt` | `EXPLAIN indexes = 1` (first repeat): parts and granules kept by the partition key, the minmax index and the primary key |

## 3. Instrumentation needed

No new metric. Per table: `system.parts`, `system.part_log` (`NewPart`, `MergeParts`, `MutatePart`), `system.query_log` (insert and query costs, `ProfileEvents['SelectedParts' / 'SelectedMarks' / 'DelayedInserts']`), `system.merges`, `EXPLAIN indexes = 1`.

ClickHouse (`job="clickhouse"`, :9363): `ClickHouseProfileEvents_MergeTreeDataWriterBlocks`, `…InsertQuery`, `…MergedRows`, `…SelectQuery`, `…SelectQueryTimeMicroseconds`, `…SelectedParts`, `…DelayedInserts`, `…RejectedInserts`, `…FailedQuery`, `…Query`, `ClickHouseAsyncMetrics_MaxPartCountForPartition`, `…TotalPartsOfMergeTreeTables`, `…CGroupMemoryUsed`, `ClickHouseMetrics_Merge`, `…MemoryTracking`, `…PartMutation`. node_exporter: `node_cpu_seconds_total`, `node_disk_written_bytes_total`.

## 4. Grafana panels

Every ClickHouse query has `job="clickhouse"` (omitted). `[w]` = `$__rate_interval`.

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | Parts written vs inserts | `rate(…MergeTreeDataWriterBlocks[w])`, `rate(…InsertQuery[w])` | parts per insert: ~57 / ~7 / 1 |
| 1.2 | Active parts | `…MaxPartCountForPartition`, `…TotalPartsOfMergeTreeTables` | the total explodes for hour, the worst partition is the newest hour |
| 2.1 | Merges and rows merged | `ClickHouseMetrics_Merge`, `rate(…MergedRows[w])` | many small merges for hour |
| 2.2 | SELECT time and parts per SELECT | `rate(…SelectQueryTimeMicroseconds[w]) / rate(…SelectQuery[w]) / 1000`, `rate(…SelectedParts[w]) / rate(…SelectQuery[w])` | q3 opens hundreds of parts for hour |
| 2.3 | Delayed and rejected inserts | `rate(…DelayedInserts[w])`, `rate(…RejectedInserts[w])` | too many parts in one partition |
| 3.1 | ClickHouse memory | `…MemoryTracking`, `…CGroupMemoryUsed` | |
| 3.2 | Host CPU by mode | `node_cpu_seconds_total` by mode / CPUs | |
| 3.3 | Disk written / s | `rate(node_disk_written_bytes_total[w])` | merges and the month mutation |
| 4.1 | Failed queries | `rate(…FailedQuery[w])` | must be 0 |
| 4.2 | Queries / s | `rate(…Query[w])` | no other load |
| 4.3 | Mutations running | `ClickHouseMetrics_PartMutation` | only during month's delete |

Verify in Grafana Explore during a run:

```promql
ClickHouseAsyncMetrics_TotalPartsOfMergeTreeTables{job="clickhouse"}
```

## 5. Run it

From the repo root.

```bash
# (a) the plan and the time estimate; creates and measures nothing
make w10-dry

# (b) plumbing trial: one repeat, small tables, ~5 min. Never quoted as a result
CH_REPS=1 CH_ROWS=2M LIVE_INSERTS=50 WARM=3 RESULTS_NAME=w10-trial loadtests/k6/stage-4/W10/run.sh

# (c) the full experiment: 9 tables
make w10-run

# charts of a finished run (results/<name>/charts/)
make w10-chart NAME=w10-20261216-2000
```

`run.sh` does, in order: print the plan; check the container and the free disk; write `env.txt`; create the database; then per repeat and variant: create, base load, settle, live inserts (sampler on), queries, settle, queries, remove the oldest day, drop.

To look at the partitions of a table by hand while it exists (`CH_KEEP=1`):

```bash
docker exec ep-clickhouse clickhouse-client -q "SELECT partition_id, count() AS parts, sum(rows) FROM system.parts WHERE active AND database = 'eventpulse_w10' AND table = 'raw_hour' GROUP BY partition_id ORDER BY parts DESC LIMIT 10"
```

Results in `loadtests/k6/stage-4/W10/results/<RESULTS_NAME>/`:
- `runs.tsv`: one line per table with `start_epoch`, `loaded_epoch`, `live_epoch`, `live_end_epoch`, `settled_epoch`, `end_epoch` and the status (`OK`, `MERGES_RUNNING` = a settle gave up, `ERROR`): the windows to zoom the dashboard to
- `tables.tsv`, `live.tsv`, `summary.tsv`, `lifecycle.tsv`, `timeline.tsv`, `explain/`: section 2
- `env.txt`: date, commit, machine, ClickHouse version and limits, the part-count and merge-pool settings
- `charts/`: from `make w10-chart`

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc.
- Creates the ClickHouse database `eventpulse_w10` (kept, empty at the end) and one table at a time of about 1.5 GB, dropped after its measurements (`CH_KEEP=1` keeps them; `make w10-drop` drops the database).
- `system.part_log` and `system.query_log` keep the history (14 days TTL); the hour variant adds tens of thousands of part_log rows per table.

## 7. Analyze in Grafana

Dashboard: [infra/observability/dashboards/stage-4/W10 - Partition granularity.json](../../../../infra/observability/dashboards/stage-4/W10%20-%20Partition%20granularity.json) (generated from [dashboard.spec.json](dashboard.spec.json)). Import it in Grafana (Dashboards -> New -> Import -> upload the file) and pick the Prometheus datasource for `ds`.

Read it one table at a time (a line of `runs.tsv`):
1. Row 1, from `live_epoch` to `settled_epoch`: parts written per insert, and the total active parts climbing for hour, barely moving for month.
2. Row 2: merges running until `settled_epoch`; query time and parts per select in the two query windows; no delayed inserts.
3. Row 3: memory, CPU, disk writes; a write burst at the end of the month tables (the mutation).
4. Row 4: no failures, no other load.

The numbers to quote are in `live.tsv`, `summary.tsv` and `lifecycle.tsv`; `timeline.tsv` has the part count over time.
