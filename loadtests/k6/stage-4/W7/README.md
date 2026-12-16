# W7 Bad ordering key

Why this experiment and what I expect: see [notebook/stage-4/experiments/W7/Explanation.md](../../../../notebook/stage-4/experiments/W7/Explanation.md)

## 1. Run the server

There is no server to start by hand. [run.sh](run.sh) works inside the running ClickHouse container (`ep-clickhouse`, limited by `CH_CPUS` / `CH_MEM`, default 4 CPUs / 6 GB) through `clickhouse-client`, in its own database `eventpulse_w7`. One table exists at a time: it is created, filled, measured and dropped.

```
run.sh --docker exec clickhouse-client--> eventpulse_w7.raw_<variant>  (create, INSERT ... SELECT FROM numbers, merges, EXPLAIN, queries)
                                       --> system.parts / part_log / query_log  (sizes and costs)
```

- Only ClickHouse must be running (`make ch-up`, or `make up`). Prometheus, node_exporter and Grafana only for the dashboard.
- The rest of the pipeline may be stopped; anything else querying ClickHouse during the query windows distorts the times.
- Nothing is CPU-pinned.

## 2. Run configuration

Every table holds the **same 50M rows**: 1,000 tenants skewed like the S4-F8 generator (`bench_0` is the heaviest, about 10 % of the rows), 21 types skewed (`type_0` is the most frequent, about 22 %), `occurred_at` uniform over 30 days (`2026-10-29 .. 2026-11-28`, one partition per day, about 1.67M rows each). The rows are hashes of the row number, so every variant and every repeat stores exactly the same data.

| Variant | Sort key | Extra |
|---|---|---|
| `base` | `(tenant_id, type, occurred_at, event_id)` | none: `events_raw` today |
| `minmax` | the same | `INDEX occ_minmax occurred_at TYPE minmax GRANULARITY 1` (a skipping index) |
| `proj` | the same | `PROJECTION by_time (SELECT * ORDER BY occurred_at)` (the rows again, sorted by time) |
| `timekey` | `(toStartOfHour(occurred_at), tenant_id, type, occurred_at, event_id)` | none |

| Query | Filter | Who would ask it |
|---|---|---|
| `q1` | `bench_0`, the newest hour, count per minute | the dashboard (the access pattern the key was designed for) |
| `q2` | **all tenants**, the newest hour, count per minute | an operator view: filters on a column that is not leading in the key |
| `q3` | `type_0` across all tenants, the newest day, top 10 tenants | filters on the second key column only |
| `q4` | `bench_0` + `type_0`, all 30 days, count per day | the case the current key is best at |

Per table: 2 untimed + 10 timed runs of each query, and once (first repeat) `EXPLAIN indexes = 1` of each. 4 variants x 3 repeats = 12 tables, order rotated by one per repeat, about 25 to 45 minutes (the merges after each 50M-row load dominate).

| Env | Default | Meaning |
|---|---|---|
| `RESULTS_NAME` | `w7-<date>` | results go to `results/$RESULTS_NAME/` |
| `CH_ROWS` | 50M | rows per table |
| `VARIANTS` | `base minmax proj timekey` | table variants |
| `CH_REPS` | 3 | repeats |
| `WARMUP` / `WARM` | 2 / 10 | untimed / timed runs per query |
| `MERGE_WAIT_S` | 900 | longest wait for merges after a load |
| `CH_KEEP` | 0 | 1 = keep the tables (then `make w7-drop`) |
| `MIN_FREE_DISK_GB` | 10 | refuse to start below this much free disk |

What each run records:

| File | Columns |
|---|---|
| `summary.tsv` (per repeat, variant, query) | `n` timed runs, `p50_ms`, `p95_ms` (server time), `read_rows`, `read_bytes`, `memory_bytes`, `selected_marks`, `selected_parts`, `projections` (the projection the query used, if any), `result_rows`, `result_hash` (the same answer in every variant) |
| `tables.tsv` (per repeat, variant) | `rows`, `parts`, `bytes_on_disk`, `projection_bytes`, `marks`, `pk_bytes`, `insert_ms`, `insert_mem_bytes`, `merges`, `merge_ms`, `merge_wait_s` |
| `explain/<variant>_<query>.txt` | `EXPLAIN indexes = 1`: per index (partition, primary key, skip index) how many parts and granules it kept |

## 3. Instrumentation needed

No new metric. Per query and per table: `system.query_log` (`read_rows`, `read_bytes`, `memory_usage`, `ProfileEvents['SelectedMarks' / 'SelectedParts']`, `projections`), `system.parts`, `system.projection_parts`, `system.part_log` (part_log and query_log are on in `infra/compose/clickhouse/config.d/eventpulse.xml`), and `EXPLAIN indexes = 1`.

ClickHouse (`job="clickhouse"`, its built-in endpoint on :9363): `ClickHouseProfileEvents_SelectedRows`, `…SelectedMarks`, `…SelectedParts`, `…SelectedBytes`, `…ReadCompressedBytes`, `…SelectQuery`, `…SelectQueryTimeMicroseconds`, `…InsertedRows`, `…MergedRows`, `…FailedQuery`, `…Query`, `ClickHouseMetrics_Merge`, `ClickHouseMetrics_MemoryTracking`, `ClickHouseAsyncMetrics_CGroupMemoryUsed`.

node_exporter (`job="node"`): `node_cpu_seconds_total`, `node_disk_read_bytes_total`

## 4. Grafana panels

Every ClickHouse query has `job="clickhouse"` (omitted). `[w]` = `$__rate_interval`.

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | Rows read / s | `rate(ClickHouseProfileEvents_SelectedRows[w])` | which query reads most, per variant |
| 1.2 | Marks selected / s | `rate(…SelectedMarks[w])`, `rate(…SelectedParts[w])` | how much the indexes kept |
| 2.1 | Average SELECT time | `rate(…SelectQueryTimeMicroseconds[w]) / rate(…SelectQuery[w]) / 1e6` | latency follows rows read |
| 2.2 | Bytes read / s | `rate(…SelectedBytes[w])`, `rate(…ReadCompressedBytes[w])` | |
| 2.3 | Selects / s | `rate(…SelectQuery[w])` | when the query windows run |
| 3.1 | Rows inserted and merged / s | `rate(…InsertedRows[w])`, `rate(…MergedRows[w])` | the projection's extra write |
| 3.2 | Merges running | `ClickHouseMetrics_Merge` | run.sh waits for 0 |
| 3.3 | ClickHouse memory | `ClickHouseMetrics_MemoryTracking`, `…CGroupMemoryUsed` | |
| 3.4 | Host CPU by mode | `node_cpu_seconds_total` by mode / CPUs | a quiet host during queries |
| 3.5 | Disk read bytes / s | `rate(node_disk_read_bytes_total[w])` | warm queries read from the page cache |
| 4.1 | Failed queries / s | `rate(…FailedQuery[w])` | must be 0 |
| 4.2 | Queries / s | `rate(…Query[w])` | no other load |

Verify in Grafana Explore during a run:

```promql
rate(ClickHouseProfileEvents_SelectedRows{job="clickhouse"}[1m])
```

## 5. Run it

From the repo root.

```bash
# (a) the plan and the time estimate; creates and measures nothing
make w7-dry

# (b) plumbing trial: two variants of 5M rows, 3 timed runs, ~3 min. Never quoted as a result
CH_REPS=1 CH_ROWS=5M VARIANTS="base timekey" WARM=3 RESULTS_NAME=w7-trial loadtests/k6/stage-4/W7/run.sh

# (c) the full experiment: 12 tables of 50M rows
make w7-run

# charts of a finished run (results/<name>/charts/)
make w7-chart NAME=w7-20261216-1700
```

`run.sh` does, in order: print the plan; check the container and the free disk; write `env.txt`; create the database; then per repeat and variant: create, load, wait for merges, sizes, EXPLAIN, queries, drop.

To look at one plan by hand while a table exists (`CH_KEEP=1`):

```bash
docker exec ep-clickhouse clickhouse-client -q "EXPLAIN indexes = 1 SELECT count() FROM eventpulse_w7.raw_base WHERE occurred_at >= '2026-11-27 23:00:00'"
```

Results in `loadtests/k6/stage-4/W7/results/<RESULTS_NAME>/`:
- `runs.tsv`: one line per table with `start_epoch`, `loaded_epoch`, `merged_epoch`, `end_epoch` and the status: the windows to zoom the dashboard to (queries run from `merged_epoch` to `end_epoch`)
- `summary.tsv`, `tables.tsv`, `explain/`: section 2
- `env.txt`: date, commit, machine, ClickHouse version and limits, the relevant settings
- `charts/`: from `make w7-chart`

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc.
- Creates the ClickHouse database `eventpulse_w7` (kept, empty at the end) and one table at a time of about 1.5 GB (about 3 GB for `proj`), dropped after its measurements (`CH_KEEP=1` keeps them; `make w7-drop` drops the database).
- `system.part_log` and `system.query_log` keep the history (14 days TTL).

## 7. Analyze in Grafana

Dashboard: [infra/observability/dashboards/stage-4/W7 - Bad ordering key.json](../../../../infra/observability/dashboards/stage-4/W7%20-%20Bad%20ordering%20key.json) (generated from [dashboard.spec.json](dashboard.spec.json)). Import it in Grafana (Dashboards -> New -> Import -> upload the file) and pick the Prometheus datasource for `ds`.

Read it one table at a time (a line of `runs.tsv`):
1. Row 1, from `merged_epoch` to `end_epoch`: four steps of rows read (q1 .. q4). q2's step is the one that changes most between variants.
2. Row 2: SELECT time following rows read.
3. Row 3, from `start_epoch` to `merged_epoch`: the load and merges, longer for `proj`.
4. Row 4: no failed queries, no other load during the query window.

The numbers to quote are in `summary.tsv` and `tables.tsv`; `explain/` shows why (granules kept by each index).
