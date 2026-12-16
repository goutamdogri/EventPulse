# W4 Idle and skewed partitions

Why this experiment and what I expect: see [notebook/stage-4/experiments/W4/Explanation.md](../../../../notebook/stage-4/experiments/W4/Explanation.md)

## 1. Run the server

There is no server to start by hand. Every run of the bench builds its own pipeline on throw-away topics, with a **3-partition** source topic, and stops it again:

```
paced producer --> source topic (3 partitions) --> processor (one instance, all 3 partitions) --> aggregate topic --> sink agg --> agg_*
                                               \-> sink raw --> events_raw (the SQL reference)
```

- The bench is [tests/stream/bench/w4.bench.ts](../../../../tests/stream/bench/w4.bench.ts), run through vitest ([tests/stream/vitest.config.w4.ts](../../../../tests/stream/vitest.config.w4.ts)) only because vitest resolves the stream suite's TypeScript helpers. Each run is one "test", so a failed run is recorded and the next one still starts.
- What must be running: Kafka, the schema registry, ClickHouse and Postgres (`make up`). Prometheus, node_exporter and Grafana only for the dashboard.
- It uses the **test** databases of the e2e suite. Every run has its own tenant(s), topics, groups and processor id.
- The processor listens on `METRICS_PORT` (default 8042), scraped by Prometheus as `job="eventpulse-processor"`, `instance="host.docker.internal:8042"`. `run.sh` refuses to start if that port is busy.
- Nothing is CPU-pinned. One processor instance owns all three partitions, so they share one Node.js event loop.

## 2. Run configuration

Event time runs 60x faster than the wall clock (`SPEED`): one event-minute per wall second. Events carry 25 types (`TYPES`), so each event-minute opens 25 new 1m windows per tenant. Disorder is up to 2 s of event time (inside the 10 s out-of-orderness).

**Idle runs** (120 s each, 1,500 events/s spread evenly over the 3 partitions, one tenant, explicit partitions):

| Wall time | What happens |
|---|---|
| 0 .. 30 s | all three partitions get 500 events/s |
| 30 .. 100 s | partition 2 gets nothing; 0 and 1 continue |
| 100 s | partition 2 comes back: first a backlog of 3,000 events whose `occurred_at` covers its silent period (event time 00:30 .. 01:40), then live events again |
| 100 .. 120 s | all three partitions live |

| Variant | Processor setting |
|---|---|
| `off` | `WATERMARK_IDLE_DETECTION=false`: a silent partition stays in the watermark minimum |
| `on30` | detection on, `IDLE_TIMEOUT_MS=30000` (the default) |
| `on5` | detection on, `IDLE_TIMEOUT_MS=5000` |

**Skew runs** (60 s each, keyed by tenant like the API does, `KAFKA_KEY_MODE=tenant`, 20 tenants):

| Variant | Traffic |
|---|---|
| `uniform` | each tenant 5 % |
| `hot80` | one tenant 80 %, the other 19 share 20 % |

at 2,000 and 8,000 events/s. Which partition a tenant lands on is decided by Kafka's partitioner from the key, so the real share per partition is measured, not assumed.

Per repeat: 3 idle + 4 skew = 7 runs, order rotated by one per repeat. 3 repeats = 21 runs, about 44 minutes, plus the drain time of any skew run where the processor falls behind.

| Env | Default | Meaning |
|---|---|---|
| `RESULTS_NAME` | `w4-<date>` | results go to `results/$RESULTS_NAME/` |
| `REPS` | 3 | repeats |
| `PHASES` | `idle skew` | which kinds of runs |
| `SPEED` | 60 | event-time seconds per wall second |
| `TYPES` | 25 | event types |
| `IDLE_VARIANTS` | `off on30 on5` | `off` or `on<seconds>` |
| `RATE` | 1500 | idle runs: events/s over the 3 partitions |
| `IDLE_DURATION_S` / `IDLE_AT` / `RESUME_AT` | 120 / 30 / 100 | idle runs: length, when partition 2 stops, when it comes back |
| `BACKLOG_N` | 3000 | events partition 2 sends first when it comes back |
| `SKEW_VARIANTS` | `uniform hot80` | skew distributions |
| `SKEW_RATES` | `2000 8000` | skew rates (events/s) |
| `SKEW_DURATION_S` | 60 | skew runs: length |
| `TENANTS` / `HOT_SHARE` | 20 / 0.8 | skew runs: tenants, the hot tenant's share |
| `DRAIN_TIMEOUT_S` | 300 | longest wait for the processor to merge everything after the stream stops |
| `METRICS_PORT` | 8042 | the processor's HTTP port |
| `GAP_S` / `SEED` | 5 / 4 | pause between runs / seed |
| `SKIP_BUILD` / `SKIP_MIGRATE` | 0 | 1 = skip the build / the test migrations |

Processor settings the bench fixes: `EARLY_EMIT=true`, `EARLY_EMIT_INTERVAL_MS=1000`, `TIMER_TICK_MS=200`, `LAG_POLL_MS=1000`, plus the idle variant's settings. Everything else is the default: `OUT_OF_ORDERNESS_MS=10000`, `ALLOWED_LATENESS_MS=120000`, `IDLE_ADVANCE=off`, `PROCESSOR_MAX_KEYS_PER_PARTITION=1000000`, `CONSUMER_MAX_BATCH_SIZE=1000`.

Every second the bench reads the processor's `/debug/stats` and `/metrics` into `samples.tsv` (watermarks per partition and global, partition 2's idle flag, open windows, state entries, dedup ids, RSS, heap, finals, events, busy time and lag per partition). What each run records (columns of `summary.tsv`):

| Column | How |
|---|---|
| `idle_detected_s` | idle runs: from the silence until partition 2's idle flag is 1 (empty = never) |
| `stuck_s` | idle runs: wall seconds between the silence and the resume in which the global watermark did not move while some partition's did |
| `max_spread_s` | the largest (fastest active partition's watermark - global watermark), in event-time seconds |
| `max_open_1m`, `max_open_5m`, `max_state_entries`, `max_dedup_entries`, `max_rss_mb`, `max_heap_mb` | the largest sampled value |
| `max_finals_per_s` | the largest increase of finals between two samples (about 1 s) |
| `late_after_idle`, `beyond_lateness`, `backlog_accepted` | side output by reason, and `BACKLOG_N` minus both |
| `rb_cnt_1m`, `rb_cnt_5m`, `rb_cnt_1h`, `rb_win_1m` | idle runs: SQL reference - Path B, count difference per window spec (and windows that differ, 1m) |
| `share_p*`, `busy_share_p*`, `max_lag_p*` | skew runs: each partition's share of events and of busy time, and its largest sampled lag |
| `top_share`, `top_busy_share`, `top_max_lag`, `other_max_lag` | the same for the busiest partition (wherever the hot tenant landed), and the largest lag of the other two |
| `drain_s` | from the end of the stream until the processor merged everything |
| `events_per_s`, `cpu_pct` | produced rate, and the processor's CPU over the run (100 = one core) |

## 3. Instrumentation needed

prom-client defaults (`services/processor/src/metrics.ts`): `process_cpu_seconds_total`, `process_resident_memory_bytes`, `nodejs_heap_size_used_bytes`, `nodejs_eventloop_lag_p99_seconds`

Processor metrics (`services/processor/src/metrics.ts`):
- `ep_processor_watermark_ms{scope,partition}`, `ep_processor_partition_idle{partition}`
- `ep_processor_open_windows{window}`, `ep_processor_state_entries{partition,window}`, `ep_processor_dedup_entries{partition}`
- `ep_processor_emits_total{kind,window}`, `ep_processor_events_total{partition}`, `ep_processor_consumer_lag{partition}`
- `ep_processor_side_output_total{reason}`, `ep_processor_state_limit_rejections_total{window}`, `ep_processor_dlq_total{reason}`, `ep_processor_emit_errors_total`, `ep_processor_backpressure_pauses_total`
- **ADDED BY W4** `ep_processor_partition_busy_seconds_total{partition}` (counter): wall time inside the batch handler of each partition (decode, merge, fire, flush). `ep_processor_process_batch_duration_seconds` has no partition label, so a hot partition's share of the processing time was not visible. Defined in `services/processor/src/metrics.ts`, incremented in `services/processor/src/processor.ts` next to the batch histogram.

node_exporter (`job="node"`): `node_cpu_seconds_total`

## 4. Grafana panels

Every processor query has `job="eventpulse-processor",instance="host.docker.internal:8042"` (omitted). `[w]` = `$__rate_interval`.

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | Watermark per partition and global | `max by (partition)(ep_processor_watermark_ms{scope="partition"})`, `max(ep_processor_watermark_ms{scope="global"})` | the minimum held by the slowest or silent partition |
| 1.2 | Watermark spread | `(max(…{scope="partition"}) - max(…{scope="global"})) / 1000` | how far the global watermark lags the fastest partition |
| 1.3 | Partition idle flag | `max by (partition)(ep_processor_partition_idle)` | when partition 2 leaves the minimum |
| 2.1 | Open windows per spec | `sum by (window)(ep_processor_open_windows)` | windows piling up while the watermark is frozen |
| 2.2 | State entries and dedup ids | `sum(ep_processor_state_entries)`, `sum(ep_processor_dedup_entries)` | state that only the watermark frees |
| 2.3 | Finals / s | `sum(rate(ep_processor_emits_total{kind="final"}[w]))` | zero while frozen, a burst when it jumps |
| 2.4 | Events / s per partition | `sum by (partition)(rate(ep_processor_events_total[w]))` | the silence, the backlog spike, the hot partition |
| 2.5 | Busy time per partition | `sum by (partition)(rate(ep_processor_partition_busy_seconds_total[w]))` | who uses the event loop |
| 2.6 | Consumer lag per partition | `sum by (partition)(ep_processor_consumer_lag)` | whether the hot partition falls behind |
| 3.1 | Processor memory | `process_resident_memory_bytes`, `nodejs_heap_size_used_bytes` | the cost of a frozen watermark in memory |
| 3.2 | Processor CPU | `rate(process_cpu_seconds_total[w])` | how close to one core |
| 3.3 | Host CPU by mode | `node_cpu_seconds_total` by mode / CPUs | host headroom |
| 4.1 | Side output by reason | `sum by (reason)(increase(ep_processor_side_output_total[1m]))` | the backlog refused after idleness |
| 4.2 | State limit and dead letters | `sum(increase(…state_limit_rejections_total[1m]))`, `sum(increase(…dlq_total[1m]))` | must be 0 |
| 4.3 | Event loop lag p99 | `nodejs_eventloop_lag_p99_seconds` | timers slipping under saturation |
| 4.4 | Emit errors and pauses | `sum(increase(…emit_errors_total[1m]))`, `sum(increase(…backpressure_pauses_total[1m]))` | Kafka keeping up |

Verify in Grafana Explore during a run:

```promql
ep_processor_watermark_ms{job="eventpulse-processor",scope="partition"}
ep_processor_partition_busy_seconds_total{job="eventpulse-processor"}
```

## 5. Run it

From the repo root.

```bash
# (a) the plan and the time estimate; builds, starts and measures nothing
make w4-dry

# (b) plumbing trial: one idle run (on5) and one skew run (hot80 at 2,000/s), ~5 min. Never quoted as a result
REPS=1 IDLE_VARIANTS=on5 SKEW_RATES=2000 SKEW_VARIANTS=hot80 RESULTS_NAME=w4-trial loadtests/k6/stage-4/W4/run.sh

# (c) the full experiment: 21 runs, ~44 min
make w4-run

# (d) only the idle part, 3 repeats
PHASES=idle RESULTS_NAME=w4-idle loadtests/k6/stage-4/W4/run.sh

# charts of a finished run (results/<name>/charts/)
make w4-chart NAME=w4-20261216-1300
```

`run.sh` does, in order: print the plan; check the containers, the port and 3 GB of free memory; build the processor, sink-clickhouse and the suite's packages; apply the test migrations (`make migrate-test ch-migrate-test`, idempotent); write `env.txt`; start the bench.

To watch a run from another terminal:

```bash
# watermarks and idle flags of the current run
curl -s localhost:8042/debug/stats | jq '.watermark'
```

Results in `loadtests/k6/stage-4/W4/results/<RESULTS_NAME>/`:
- `plan.tsv`: every run with its phase, variant and rate
- `runs.tsv`: one line per run with `start_epoch`, `stream_epoch`, `idle_epoch` and `resume_epoch` (idle runs), `stream_end_epoch`, `end_epoch` and the status. These are the windows to zoom the dashboard to
- `samples.tsv`: one line per second per run (column `run`), the processor's view over time
- `summary.tsv`: one line per run (section 2)
- `runs.jsonl`: the same, plus the error and the processor's log tail for a failed run
- `env.txt`: date, commit, machine, the settings
- `charts/`: from `make w4-chart`

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc.
- Builds `dist/` of the processor, sink-clickhouse and some packages.
- Applies pending migrations to the **test** databases.
- Per run: creates 4 Kafka topics and deletes them at the end; writes rows for its tenants into ClickHouse `eventpulse_test` and checkpoint rows into the test Postgres. These rows are not deleted; they are keyed by tenant / processor id.
- Kills only the processes the bench started (the processor and the sink at the end of each run).

## 7. Analyze in Grafana

Dashboard: [infra/observability/dashboards/stage-4/W4 - Idle and skewed partitions.json](../../../../infra/observability/dashboards/stage-4/W4%20-%20Idle%20and%20skewed%20partitions.json) (generated from [dashboard.spec.json](dashboard.spec.json)). Import it in Grafana (Dashboards -> New -> Import -> upload the file) and pick the Prometheus datasource for `ds`.

Read it one run at a time (`stream_epoch` .. `end_epoch` of a line of `runs.tsv`):
1. Row 1: idle runs, whether and for how long the global watermark stops at `idle_epoch`, and when partition 2 is flagged idle. Skew runs, whether the busiest partition's watermark becomes the minimum.
2. Row 2: idle runs, open windows and state growing during the freeze, then the burst of finals. Skew runs, events, busy time and lag per partition.
3. Row 3: memory during the freeze; CPU of the processor at 8,000/s.
4. Row 4: the backlog's side output at `resume_epoch` (idle, detection on); no state-limit rejections or dead letters.

`samples.tsv` has the same signals once per second without Prometheus; the Path B vs reference counts are only in `summary.tsv`.
