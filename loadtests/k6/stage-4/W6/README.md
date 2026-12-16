# W6 Tiny inserts and too many parts

Why this experiment and what I expect: see [notebook/stage-4/experiments/W6/Explanation.md](../../../../notebook/stage-4/experiments/W6/Explanation.md)

## 1. Run the server

There is no server to start by hand. Every run creates its **own table** in the test database, `w6_<run>_<id>` (`CREATE TABLE ... AS events_raw`: the same columns, engine, day partition and sort key, but no materialized views hang off it), and drops it at the end. So the parts, merges and query times of a run belong to that run alone.

Two kinds of runs:

```
sink:   paced producer --> topic (3 partitions) --> sink-clickhouse (role raw, CH_TABLE = the run's table) --> w6_<run>_<id>
burst:  CONC concurrent clients, one row per INSERT, as fast as they can ------------------------------> w6_<run>_<id>
```

- The bench is [tests/stream/bench/w6.bench.ts](../../../../tests/stream/bench/w6.bench.ts), run through vitest ([tests/stream/vitest.config.w6.ts](../../../../tests/stream/vitest.config.w6.ts)) only because vitest resolves the stream suite's TypeScript helpers. Each run is one "test", so a failed run is recorded and the next one still starts.
- What must be running: Kafka, the schema registry, ClickHouse and Postgres (`make up`). Prometheus, node_exporter and Grafana only for the dashboard.
- ClickHouse is the running `ep-clickhouse` container (limited by `CH_CPUS` / `CH_MEM`, default 4 CPUs / 6 GB). The thresholds it applies (`parts_to_delay_insert`, `parts_to_throw_insert`, the async insert timeouts) are written to `ch_settings.tsv` at the start.
- The sink listens on `SINK_METRICS_PORT` (default 8032), scraped by Prometheus as `job="eventpulse-sink-clickhouse"`, `instance="host.docker.internal:8032"`. `run.sh` refuses to start if that port is busy.
- Nothing is CPU-pinned.

## 2. Run configuration

**Sink runs.** The producer sends 2,000 events/s (about 667 per partition) for 120 s; the sink gets 30 s more, then it is stopped. A cell is `<rows>@<ms>[a]`: `CH_BATCH_MAX_ROWS=<rows>`, `CH_FLUSH_INTERVAL_MS=<ms>`, `a` = `CH_ASYNC_INSERT=true` (`async_insert=1, wait_for_async_insert=1`). A batch is flushed at whichever limit comes first.

| Cell | What it tests | Expected rows per INSERT |
|---|---|---|
| `1@30000` | one row per insert | 1 |
| `100@30000` | size sweep (the 30 s interval is never reached) | 100 |
| `1k@30000` | | 1,000 |
| `10k@30000` | | 10,000 (15 s to fill) |
| `100k@30000` | size limit too big: the 30 s interval cuts | ~20,000 |
| `100k@100` | interval sweep (the size is never reached) | ~67 |
| `10k@1000` | the production default | ~667 |
| `100k@5000` | | ~3,300 |
| `1@1000a` | one row per insert, async insert | 1 per INSERT, many per part |

**Burst runs.** No sink: `<conc>[a]` clients each insert one row per INSERT in a loop for 60 s, straight into the run's table (`a` = `async_insert=1, wait_for_async_insert=1`): 1, 8, 32 and 32 async. A refused insert waits 100 ms before the next try.

Per repeat: 9 sink + 4 burst = 13 runs, order rotated by one per repeat. 3 repeats = 39 runs, about 96 minutes.

| Env | Default | Meaning |
|---|---|---|
| `RESULTS_NAME` | `w6-<date>` | results go to `results/$RESULTS_NAME/` |
| `REPS` | 3 | repeats |
| `PHASES` | `sink burst` | which kinds of runs |
| `SINK_CELLS` | the 9 cells above | `<rows>@<ms>[a]` |
| `RATE` / `STREAM_S` / `TAIL_S` | 2000 / 120 / 30 | sink runs: events/s, stream length, extra time for the sink |
| `SINK_METRICS_PORT` | 8032 | the sink's HTTP port |
| `BURST_CELLS` | `1 8 32 32a` | burst runs: `<conc>[a]` |
| `BURST_S` | 60 | burst runs: length |
| `PROBE_S` | 5 | seconds between two timed queries on the run's table |
| `GAP_S` / `SEED` | 5 / 6 | pause between runs / seed |
| `SKIP_BUILD` / `SKIP_MIGRATE` | 0 | 1 = skip the build / the test migrations |

The rest of the sink is its default: `CH_MAX_BUFFERED_ROWS` = 4 x `CH_BATCH_MAX_ROWS`, `CONSUMER_PARTITIONS_CONCURRENTLY=6`, `CH_DEDUP_TOKEN=true`.

Every second the bench reads the table's active parts (total, and the largest partition), the running merges, and for sink runs the sink's `/metrics` into `samples.tsv`. Every 5 s it times the dashboard's main query shape (count per minute of the run's tenant) on the table. What each run records (columns of `summary.tsv`):

| Column | How |
|---|---|
| `offered`, `stored_rows`, `stored_pct` | rows produced (sink) or attempted (burst), rows in the table at the end, and their ratio |
| `inserts`, `inserts_per_s`, `rows_per_insert` | INSERT statements (sink batches, or successful burst inserts) |
| `insert_p50_ms`, `insert_p99_ms` | INSERT round trip (sink: its histogram's bucket bound; burst: measured per insert) |
| `errors`, `too_many_parts` | failed inserts (sink retries), and those refused with TOO_MANY_PARTS (error 252) |
| `max_active_parts`, `max_parts_partition`, `end_active_parts` | active parts of the table (sampled), the most in one partition, and at the end |
| `parts_created`, `merges`, `merge_s` | from `system.part_log`: new parts, merges and their total time |
| `max_merges_running` | sampled from `system.merges` |
| `delayed_inserts`, `delayed_ms` | from `system.query_log`: inserts ClickHouse made to sleep, and how long |
| `query_p50_ms`, `query_max_ms` | the timed probe query |
| `sink_rows` | sink runs: rows the sink reports as inserted (to compare with `stored_rows`) |
| `max_lag`, `end_lag` | sink runs: consumer lag, the largest and at the end |
| `fresh_p50_s`, `fresh_p99_s` | sink runs: event received by the API -> row stored (its histogram's bucket bound) |
| `flush_rows`, `flush_time`, `retries` | sink runs: batches cut by size / by time, retried batches |

## 3. Instrumentation needed

No new metric: the sink and ClickHouse already have everything this experiment reads.

Sink metrics (`services/sink-clickhouse/src/metrics.ts`, label `role="raw"`):
- `ep_ch_sink_rows_inserted_total`, `ep_ch_sink_batches_total`, `ep_ch_sink_batch_rows` (histogram)
- `ep_ch_sink_insert_duration_seconds` (histogram), `ep_ch_sink_ingest_to_stored_seconds` (histogram)
- `ep_ch_sink_flush_reason_total{reason}`, `ep_ch_sink_retries_total{error}`
- `ep_ch_sink_consumer_lag`, `ep_ch_sink_buffered_rows`, `ep_ch_sink_paused_partitions`, `ep_ch_sink_clickhouse_up`

ClickHouse (`job="clickhouse"`, its built-in endpoint on :9363): `ClickHouseAsyncMetrics_MaxPartCountForPartition`, `ClickHouseProfileEvents_DelayedInserts`, `ClickHouseProfileEvents_RejectedInserts`, `ClickHouseProfileEvents_InsertQuery`, `ClickHouseProfileEvents_FailedInsertQuery`, `ClickHouseProfileEvents_MergeTreeDataWriterBlocks`, `ClickHouseMetrics_Merge`, `ClickHouseProfileEvents_MergedRows`, `ClickHouseMetrics_PendingAsyncInsert`, `ClickHouseProfileEvents_AsyncInsertQuery`, `ClickHouseProfileEvents_SelectQuery`, `ClickHouseProfileEvents_SelectQueryTimeMicroseconds`, `ClickHouseMetrics_MemoryTracking`, `ClickHouseAsyncMetrics_CGroupMemoryUsed`. Per table: `system.parts`, `system.merges`, `system.part_log`, `system.query_log` (part_log and query_log are on in `infra/compose/clickhouse/config.d/eventpulse.xml`).

node_exporter (`job="node"`): `node_cpu_seconds_total`

## 4. Grafana panels

Every sink query has `job="eventpulse-sink-clickhouse",instance="host.docker.internal:8032"`, every ClickHouse query `job="clickhouse"` (omitted). `[w]` = `$__rate_interval`.

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | Max active parts in one partition | `ClickHouseAsyncMetrics_MaxPartCountForPartition` | how close to the delay / throw thresholds |
| 1.2 | Inserts delayed and refused / s | `rate(ClickHouseProfileEvents_DelayedInserts[w])`, `RejectedInserts` | ClickHouse pushing back |
| 1.3 | Rows stored / s and INSERT queries / s | `sum(rate(ep_ch_sink_rows_inserted_total[w]))`, `rate(ClickHouseProfileEvents_InsertQuery[w])` | whether the sink keeps up, and inserts per row |
| 2.1 | Rows per batch | `rate(…batch_rows_sum[w]) / rate(…batch_rows_count[w])` | which limit cuts the batch |
| 2.2 | Insert duration p50 / p99 | `histogram_quantile(…ep_ch_sink_insert_duration_seconds_bucket…)` | cost of one INSERT |
| 2.3 | Freshness p50 / p99 | `histogram_quantile(…ep_ch_sink_ingest_to_stored_seconds_bucket…)` | the price of big batches |
| 2.4 | Sink consumer lag | `sum(ep_ch_sink_consumer_lag)` | falling behind |
| 2.5 | Batches / s by flush reason | `sum by (reason)(rate(ep_ch_sink_flush_reason_total[w]))` | size vs time |
| 2.6 | Buffered rows and paused partitions | `sum(ep_ch_sink_buffered_rows)`, `sum(ep_ch_sink_paused_partitions)` | backpressure inside the sink |
| 3.1 | New parts written / s | `rate(ClickHouseProfileEvents_MergeTreeDataWriterBlocks[w])` | one part per insert (sync) |
| 3.2 | Merges running and rows merged / s | `ClickHouseMetrics_Merge`, `rate(ClickHouseProfileEvents_MergedRows[w])` | the background cost of small parts |
| 3.3 | Async insert buffer | `ClickHouseMetrics_PendingAsyncInsert`, `rate(…AsyncInsertQuery[w])` | the async cells |
| 3.4 | Average SELECT time | `rate(…SelectQueryTimeMicroseconds[w]) / rate(…SelectQuery[w]) / 1e6` | queries slowing with parts |
| 3.5 | ClickHouse memory | `ClickHouseMetrics_MemoryTracking`, `…CGroupMemoryUsed` | |
| 3.6 | Host CPU by mode | `node_cpu_seconds_total` by mode / CPUs | host headroom |
| 4.1 | Sink retries by error | `sum by (error)(increase(ep_ch_sink_retries_total[1m]))` | should be 0 |
| 4.2 | Failed INSERT queries / s | `rate(ClickHouseProfileEvents_FailedInsertQuery[w])` | TOO_MANY_PARTS in the bursts |
| 4.3 | Sink up | `max(ep_ch_sink_clickhouse_up)` | |

Verify in Grafana Explore during a run:

```promql
ClickHouseAsyncMetrics_MaxPartCountForPartition{job="clickhouse"}
sum(rate(ep_ch_sink_rows_inserted_total{job="eventpulse-sink-clickhouse"}[1m]))
```

## 5. Run it

From the repo root.

```bash
# (a) the plan and the time estimate; builds, starts and measures nothing
make w6-dry

# (b) plumbing trial: two sink cells and one burst, ~8 min. Never quoted as a result
REPS=1 SINK_CELLS="100@30000 10k@1000" BURST_CELLS="8" RESULTS_NAME=w6-trial loadtests/k6/stage-4/W6/run.sh

# (c) the full experiment: 39 runs, ~96 min
make w6-run

# (d) only the bursts
PHASES=burst RESULTS_NAME=w6-burst loadtests/k6/stage-4/W6/run.sh

# charts of a finished run (results/<name>/charts/)
make w6-chart NAME=w6-20261216-1600
```

`run.sh` does, in order: print the plan; check the containers, the port and 3 GB of free memory; build sink-clickhouse and the suite's packages; apply the test migrations (`make migrate-test ch-migrate-test`, idempotent); write `env.txt`; start the bench.

To watch a run from another terminal:

```bash
# active parts per W6 table right now
docker exec ep-clickhouse clickhouse-client -q "SELECT table, count() FROM system.parts WHERE active AND table LIKE 'w6_%' GROUP BY table"
```

Results in `loadtests/k6/stage-4/W6/results/<RESULTS_NAME>/`:
- `plan.tsv`: every run with its phase and cell
- `runs.tsv`: one line per run with `start_epoch`, `stream_epoch`, `stream_end_epoch`, `end_epoch` and the status: the windows to zoom the dashboard to
- `samples.tsv`: one line per second per run (column `run`)
- `summary.tsv`: one line per run (section 2)
- `runs.jsonl`: the same, plus the error and the sink's log tail for a failed run
- `ch_settings.tsv`: ClickHouse's part thresholds and async insert settings
- `env.txt`: date, commit, machine, ClickHouse version and limits, the settings
- `charts/`: from `make w6-chart`

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc.
- Builds `dist/` of sink-clickhouse and some packages.
- Applies pending migrations to the **test** databases.
- Per run: creates a table `w6_<run>_<id>` in ClickHouse `eventpulse_test` and drops it at the end; sink runs also create 2 Kafka topics (deleted at the end) and a consumer group. `system.part_log` and `system.query_log` keep the history (14 days TTL).
- Kills only the processes the bench started (the sink).

## 7. Analyze in Grafana

Dashboard: [infra/observability/dashboards/stage-4/W6 - Tiny inserts and too many parts.json](../../../../infra/observability/dashboards/stage-4/W6%20-%20Tiny%20inserts%20and%20too%20many%20parts.json) (generated from [dashboard.spec.json](dashboard.spec.json)). Import it in Grafana (Dashboards -> New -> Import -> upload the file) and pick the Prometheus datasource for `ds`.

Read it one run at a time (`stream_epoch` .. `end_epoch` of a line of `runs.tsv`):
1. Row 1: the parts in one partition against the thresholds of `ch_settings.tsv`, whether ClickHouse delayed or refused inserts, and whether the sink stored 2,000 rows/s.
2. Row 2 (sink runs): rows per batch, insert time and freshness, and the lag of the cells that fall behind.
3. Row 3: new parts per second against merges, the async buffer for the async cells, SELECT time growing with parts.
4. Row 4: no sink retries outside the cells meant to hit the limits.

`samples.tsv` has the run's own table (parts, merges, the probe) once per second; the Prometheus ClickHouse metrics are server-wide.
