# W5 Cardinality explosion

Why this experiment and what I expect: see [notebook/stage-4/experiments/W5/Explanation.md](../../../../notebook/stage-4/experiments/W5/Explanation.md)

## 1. Run the server

There is no server to start by hand. The experiment has two halves, run one after the other by `run.sh`.

**proc: the processor.** Every run builds its own pipeline on throw-away topics, with a **1-partition** source topic, and stops it again:

```
paced producer --> source topic (1 partition) --> processor --> aggregate topic --> sink agg --> agg_*
                                              \-> sink raw --> events_raw (the SQL reference)
```

- The bench is [tests/stream/bench/w5.bench.ts](../../../../tests/stream/bench/w5.bench.ts), run through vitest ([tests/stream/vitest.config.w5.ts](../../../../tests/stream/vitest.config.w5.ts)) only because vitest resolves the stream suite's TypeScript helpers. Each run is one "test", so a failed run is recorded and the next one still starts.
- It uses the **test** databases of the e2e suite. Every run has its own tenant, topics, groups and processor id.
- The processor listens on `METRICS_PORT` (default 8042), scraped by Prometheus as `job="eventpulse-processor"`, `instance="host.docker.internal:8042"`. `run.sh` refuses to start if that port is busy.

**ch: ClickHouse.** [ch.sh](ch.sh) creates tables in the database `eventpulse_w5` in the running ClickHouse container (`ep-clickhouse`, limited by `CH_CPUS` / `CH_MEM`, default 4 CPUs / 6 GB), one table at a time, measures it and drops it.

What must be running: Kafka, the schema registry, ClickHouse and Postgres (`make up`). Prometheus, node_exporter and Grafana only for the dashboard. Nothing is CPU-pinned.

## 2. Run configuration

**proc.** One tenant sends 5,000 events/s for 120 s (600,000 events). Each event's `type` is drawn uniformly from a pool of `card` types (`t_000000 ..`), so `card` sets how many distinct (tenant, type) keys the processor must keep. Event time runs 6x faster than the wall clock (one event-minute every 10 s), so the run covers 20 event-minutes: the 1m and 5m_s1m windows reach their steady state, the 1h window keeps growing.

| Level | Types in the pool | `PROCESSOR_MAX_KEYS_PER_PARTITION` |
|---|---|---|
| `100` | 100 | 1,000,000 (default) |
| `10k` | 10,000 | 1,000,000 |
| `30k` | 30,000 | 1,000,000 |
| `1M` | 1,000,000 | 1,000,000: the bound is reached during the run |
| `1M/5M` | 1,000,000 | 5,000,000: practically no bound |

5 levels x 3 repeats = 15 runs, order rotated by one per repeat, about 45 minutes plus the drain of the big levels.

**ch.** Tables of 10M rows: one tenant (the biggest tenant's data), 7 days (`2026-11-21 .. 2026-11-28`, one partition per day), `card` distinct types:

| Variant | `type` column | Sort key |
|---|---|---|
| `lc` | `LowCardinality(String)` | `(tenant_id, type, occurred_at, event_id)`, as `events_raw` |
| `str` | `String` | the same |
| `hourkey` | `String` | `(tenant_id, toStartOfHour(occurred_at), type, occurred_at, event_id)` |

at 20, 100,000 and 10,000,000 types (10M rows drawn from 10M types give about 6.3M distinct). 9 tables x 3 repeats, about 40 minutes. Per table: the INSERT, then waiting for the background merges, then sizes, then four queries (2 untimed + 10 timed runs each):

| Query | What | Why |
|---|---|---|
| `q1` | count per minute over the newest hour | the dashboard query: does `occurred_at` still prune with millions of types in front of it? |
| `q2` | top 10 types over the newest day | GROUP BY type: memory grows with distinct types |
| `q3` | one type over 7 days | what the type-in-the-key design is good at (and `hourkey` is not) |
| `q4` | `uniqExact(type)` over 7 days | every distinct value in memory |

| Env | Default | Meaning |
|---|---|---|
| `RESULTS_NAME` | `w5-<date>` | results go to `results/$RESULTS_NAME/` |
| `PHASES` | `proc ch` | which halves |
| `REPS` | 3 | proc: repeats |
| `LEVELS` | `100 10k 30k 1M 1M/5M` | proc: `<card>` or `<card>/<bound>` |
| `RATE` / `DURATION_S` / `SPEED` | 5000 / 120 / 6 | proc: events/s, length, event-time speed |
| `DRAIN_TIMEOUT_S` | 600 | proc: longest wait for the processor, then for the sink, after the stream |
| `METRICS_PORT` | 8042 | proc: the processor's HTTP port |
| `GAP_S` / `SEED` | 5 / 5 | proc: pause between runs / seed |
| `CH_REPS` | 3 | ch: repeats |
| `CH_ROWS` | 10M | ch: rows per table |
| `CH_CARDS` | `20 100k 10M` | ch: types |
| `CH_VARIANTS` | `lc str hourkey` | ch: table variants |
| `CH_TENANTS` | 1 | ch: tenants (uniform) |
| `WARMUP` / `WARM` | 2 / 10 | ch: untimed / timed runs per query |
| `MERGE_WAIT_S` | 600 | ch: longest wait for merges after a load |
| `CH_KEEP` | 0 | ch: 1 = keep the tables (then `make w5-drop`) |
| `MIN_FREE_MEM_GB` | 6 | refuse to start below this much available memory |
| `SKIP_BUILD` / `SKIP_MIGRATE` | 0 | 1 = skip the build / the test migrations |

Processor settings the bench fixes: `EARLY_EMIT=true`, `EARLY_EMIT_INTERVAL_MS=1000`, `CHECKPOINT_INTERVAL_MS=5000` (the production default; the test suite uses 500), `TIMER_TICK_MS=200`, `LAG_POLL_MS=1000`, `PROCESSOR_MAX_KEYS_PER_PARTITION` from the level. Everything else is the default: `OUT_OF_ORDERNESS_MS=10000`, `ALLOWED_LATENESS_MS=120000`, `PROCESSOR_DEDUP=true`, `MAX_PENDING_EMITS=100000`.

What each proc run records (columns of `summary.tsv`):

| Column | How |
|---|---|
| `distinct_types` | types the producer actually used |
| `max_state_entries`, `max_state_mb_est`, `max_open_1m/5m/1h`, `max_dedup_entries`, `max_rss_mb`, `max_heap_mb` | the largest sampled value during the stream (before the final flush) |
| `emits`, `emits_per_event`, `max_emits_per_s` | records published (early + final + late), per event, and the peak rate |
| `max_pending_emits`, `backpressure_pauses` | the outbox and its pauses |
| `max_ckpt_mb`, `ckpt_count`, `ckpt_avg_ms` | the largest checkpoint blob (gzip), checkpoints, their average time |
| `max_loop_lag_ms`, `max_lag`, `drain_s`, `sink_drain_s`, `cpu_pct` | event-loop lag p99, consumer lag, time to catch up after the stream, time for the sink after the flush, CPU (100 = one core) |
| `limit_rej_1m/5m/1h`, `side_state_limit`, `first_reject_s` | key-bound rejections per spec, events sent to the side output with `state_limit`, when the first came |
| `rb_cnt_*`, `rb_pct_*` | SQL reference - Path B, total count per spec, and as % of the reference |

What each ch table records: `ch_tables.tsv` (rows, distinct types, parts, disk, the type column's compressed and uncompressed bytes, primary index in memory, marks, INSERT time and memory, merges: count, time, bytes, peak memory, merge wait) and `ch_summary.tsv` (per query: p50 and p95 server time, rows and bytes read, peak memory, from `system.query_log`).

## 3. Instrumentation needed

No new metric: the processor already has everything this experiment reads.

prom-client defaults (`services/processor/src/metrics.ts`): `process_cpu_seconds_total`, `process_resident_memory_bytes`, `nodejs_heap_size_used_bytes`, `nodejs_eventloop_lag_p99_seconds`

Processor metrics (`services/processor/src/metrics.ts`):
- `ep_processor_state_entries{partition,window}`, `ep_processor_state_bytes_estimate{partition}`, `ep_processor_open_windows{window}`, `ep_processor_dedup_entries{partition}`
- `ep_processor_state_limit_rejections_total{window}`, `ep_processor_side_output_total{reason}`
- `ep_processor_emits_total{kind,window}`, `ep_processor_pending_emits{partition}`, `ep_processor_backpressure_pauses_total`, `ep_processor_emit_errors_total`, `ep_processor_dlq_total{reason}`
- `ep_processor_checkpoint_size_bytes{partition}`, `ep_processor_checkpoint_duration_seconds` (histogram)
- `ep_processor_events_total{partition}`, `ep_processor_consumer_lag{partition}`

ClickHouse (`job="clickhouse"`, its built-in endpoint on :9363, `infra/compose/clickhouse/config.d/eventpulse.xml`): `ClickHouseMetrics_MemoryTracking`, `ClickHouseAsyncMetrics_CGroupMemoryUsed`, `ClickHouseMetrics_Merge`, `ClickHouseProfileEvents_MergedRows`, `ClickHouseProfileEvents_SelectedRows`, `ClickHouseProfileEvents_SelectQuery`. Per query and per merge: `system.query_log` and `system.part_log` (both on in that config).

node_exporter (`job="node"`): `node_cpu_seconds_total`

## 4. Grafana panels

Every processor query has `job="eventpulse-processor",instance="host.docker.internal:8042"`, every ClickHouse query `job="clickhouse"` (omitted). `[w]` = `$__rate_interval`.

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | Window state entries | `sum(ep_processor_state_entries)`, and `by (window)` | the state following cardinality, and stopping at the bound |
| 1.2 | Processor memory | `process_resident_memory_bytes`, `nodejs_heap_size_used_bytes`, `sum(ep_processor_state_bytes_estimate)` | what the state costs in memory |
| 1.3 | Key-bound rejections / s | `sum by (window)(rate(…state_limit_rejections_total[w]))` | when the bound starts refusing |
| 2.1 | Records emitted / s | `sum by (kind)(rate(ep_processor_emits_total[w]))`, events in | output amplification |
| 2.2 | Checkpoint size | `sum(ep_processor_checkpoint_size_bytes)` | the whole state rewritten every 5 s |
| 2.3 | Checkpoint time | `rate(…_sum[w]) / rate(…_count[w])` | time on the event loop per checkpoint |
| 2.4 | Consumer lag | `sum(ep_processor_consumer_lag)` | whether the processor keeps up |
| 2.5 | Pending emits and pauses | `sum(ep_processor_pending_emits)`, `increase(…backpressure_pauses_total[1m])` | Kafka / the outbox keeping up |
| 2.6 | Open windows per spec | `sum by (window)(ep_processor_open_windows)` | windows per key |
| 3.1 | ClickHouse memory | `ClickHouseMetrics_MemoryTracking`, `ClickHouseAsyncMetrics_CGroupMemoryUsed` | inserts, merges and GROUP BY at high cardinality |
| 3.2 | ClickHouse merges | `ClickHouseMetrics_Merge`, `rate(ClickHouseProfileEvents_MergedRows[w])` | merge pressure after each load |
| 3.3 | ClickHouse rows read / s | `rate(ClickHouseProfileEvents_SelectedRows[w])`, selects/s | how much the sort key still prunes |
| 3.4 | Processor CPU | `rate(process_cpu_seconds_total[w])` | how close to one core |
| 3.5 | Host CPU by mode | `node_cpu_seconds_total` by mode / CPUs | host headroom |
| 3.6 | Event loop lag p99 | `nodejs_eventloop_lag_p99_seconds` | checkpoints and flushes blocking the loop |
| 4.1 | Side output by reason | `sum by (reason)(increase(ep_processor_side_output_total[1m]))` | only `state_limit`, only at `1M` |
| 4.2 | Emit errors and dead letters | `increase(…emit_errors_total[1m])`, `increase(…dlq_total[1m])` | must be 0 |
| 4.3 | Events merged / s | `sum(rate(ep_processor_events_total[w]))` | 5,000/s while keeping up |

Verify in Grafana Explore during a proc run:

```promql
sum(ep_processor_state_entries{job="eventpulse-processor"})
ClickHouseMetrics_MemoryTracking{job="clickhouse"}
```

## 5. Run it

From the repo root.

```bash
# (a) the plan and the time estimate; builds, starts and measures nothing
make w5-dry

# (b) plumbing trial: two proc runs (10k, 1M) and four ClickHouse tables, ~15 min. Never quoted as a result
REPS=1 LEVELS="10k 1M" CH_REPS=1 CH_CARDS="20 10M" CH_VARIANTS="lc str" RESULTS_NAME=w5-trial loadtests/k6/stage-4/W5/run.sh

# (c) the full experiment: 15 proc runs + 27 ClickHouse tables, ~1.5 h
make w5-run

# (d) only one half
PHASES=proc RESULTS_NAME=w5-proc loadtests/k6/stage-4/W5/run.sh
PHASES=ch RESULTS_NAME=w5-ch loadtests/k6/stage-4/W5/run.sh

# charts of a finished run (results/<name>/charts/)
make w5-chart NAME=w5-20261216-1500
```

`run.sh` does, in order: print the plan; check the containers, the port and 6 GB of free memory; build the processor, sink-clickhouse and the suite's packages; apply the test migrations (`make migrate-test ch-migrate-test`, idempotent); write `env.txt`; run the proc bench; run `ch.sh`.

To watch a run from another terminal:

```bash
# state entries and checkpoint size of the current proc run
curl -s localhost:8042/metrics | grep -E '^ep_processor_(state_entries|checkpoint_size_bytes)'
```

Results in `loadtests/k6/stage-4/W5/results/<RESULTS_NAME>/`:
- `plan.tsv`: every proc run with its level
- `runs.tsv`: one line per proc run with `start_epoch`, `stream_epoch`, `stream_end_epoch`, `end_epoch` and the status
- `samples.tsv`: one line per second per proc run (column `run`)
- `summary.tsv`: one line per proc run (section 2)
- `runs.jsonl`: the same, plus the error and the processor's log tail for a failed run
- `ch_runs.tsv`: one line per ClickHouse table with `start_epoch`, `loaded_epoch`, `merged_epoch`, `end_epoch`: the windows to zoom the dashboard to
- `ch_tables.tsv`, `ch_summary.tsv`: section 2
- `env.txt`: date, commit, machine, ClickHouse version and limits, the settings
- `charts/`: from `make w5-chart`

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc.
- Builds `dist/` of the processor, sink-clickhouse and some packages.
- Applies pending migrations to the **test** databases.
- proc, per run: creates 4 Kafka topics and deletes them at the end; writes rows for its tenant into ClickHouse `eventpulse_test` (up to ~10M rows in `agg_*` at the 1M levels) and checkpoint rows (up to ~100 MB per checkpoint) into the test Postgres. These rows are not deleted; they are keyed by tenant / processor id.
- ch: creates the ClickHouse database `eventpulse_w5` (kept, empty at the end) and one table at a time of about 0.5 GB, dropped after its measurements (`CH_KEEP=1` keeps them; `make w5-drop` drops the database).
- Kills only the processes the bench started.

## 7. Analyze in Grafana

Dashboard: [infra/observability/dashboards/stage-4/W5 - Cardinality explosion.json](../../../../infra/observability/dashboards/stage-4/W5%20-%20Cardinality%20explosion.json) (generated from [dashboard.spec.json](dashboard.spec.json)). Import it in Grafana (Dashboards -> New -> Import -> upload the file) and pick the Prometheus datasource for `ds`.

Read it one run at a time:
1. proc runs (`stream_epoch` .. `end_epoch` of `runs.tsv`), row 1: the state's plateau per level, memory next to it, and from when the bound refuses at `1M`.
2. Row 2: records per second against events per second, checkpoint size and time, and whether the lag stays at 0.
3. ch tables (`start_epoch` .. `end_epoch` of `ch_runs.tsv`), row 3: ClickHouse memory during the INSERT (`start_epoch` .. `loaded_epoch`), the merges (`loaded_epoch` .. `merged_epoch`) and the queries (`merged_epoch` .. `end_epoch`).
4. Row 4: no side output other than `state_limit`, no emit errors or dead letters.

`summary.tsv`, `ch_tables.tsv` and `ch_summary.tsv` hold the per-run numbers; Prometheus is for the shapes over time.
