# W3 Late events

Why this experiment and what I expect: see [notebook/stage-4/experiments/W3/Explanation.md](../../../../notebook/stage-4/experiments/W3/Explanation.md)

## 1. Run the server

There is no server to start by hand. Every run of the bench builds its own pipeline on throw-away topics and stops it again:

```
paced producer --> source topic (1 partition) --> processor --> aggregate topic --> sink (role agg)  --> agg_1m / agg_1h / agg_5m_s1m   (Path B)
                                              |               \-> late topic -----> sink (role late) --> late_events                  (side output)
                                              \-> sink (role raw) --> events_raw --> Path A views (agg views over every row)          (Path A)
                                                                                \-> the SQL reference reads events_raw directly
```

- The bench is [tests/stream/bench/w3.bench.ts](../../../../tests/stream/bench/w3.bench.ts). Like W2 it reuses the stream e2e suite's helpers ([tests/stream/src/pipeline.ts](../../../../tests/stream/src/pipeline.ts)) and runs through vitest ([tests/stream/vitest.config.w3.ts](../../../../tests/stream/vitest.config.w3.ts)) only because vitest resolves the suite's TypeScript imports. Each run is one "test", so a failed run is recorded and the next one still starts.
- The pipeline helper starts one sink with the roles `raw,agg`. The bench starts a second sink with the role `late` (its own consumer group `w3-late-<id>`) so the side output reaches `late_events`.
- What must be running: Kafka, the schema registry, ClickHouse and Postgres (`make up`). Prometheus, node_exporter and Grafana only for the dashboard.
- The bench uses the **test** databases of the e2e suite (ClickHouse `eventpulse_test`, Postgres from `services/sink-clickhouse/.env.test`). Every run has its own tenant (`w3_<id>`), topics, groups and processor id.
- The processor listens on `METRICS_PORT` (default 8042), scraped by Prometheus as `job="eventpulse-processor"`, `instance="host.docker.internal:8042"`. `run.sh` refuses to start if that port is busy.
- Nothing is CPU-pinned.

## 2. Run configuration

One variable: the **delay** of the late events, i.e. how far their `occurred_at` is behind the stream's event time at the moment they are produced.

| Level | Meaning |
|---|---|
| `0` | control: no late events at all |
| `5s` | 5 s behind: inside the out-of-orderness (10 s), so not late for the watermark |
| `1m` | 1 min behind: after its window fired, within the allowed lateness (2 min) |
| `5m` | 5 min behind: some of its windows beyond the lateness, some not |
| `1h` | 1 h behind: every window long evicted |

Each run: 120,000 on-time events (1,000/s for 120 s) covering 2 h of event time (00:00 to 02:00, 60x faster than the wall clock), 4 types, one tenant, one source partition. Between 62.5 % and 91.7 % of the stream (wall 75 s .. 110 s, event time about 01:15 .. 01:50) it injects 300 late events evenly, each right after the on-time event at its position. Late events rotate through the 4 types and have value 1. With one partition the watermark is exactly "the max event time seen - 10 s", so the class of each late event depends only on its delay and its phase inside the minute.

5 levels x 3 repeats = 15 runs of about 155 s, about 38 minutes. The order of the levels is rotated by one per repeat.

| Env | Default | Meaning |
|---|---|---|
| `RESULTS_NAME` | `w3-<date>` | results go to `results/$RESULTS_NAME/` |
| `REPS` | 3 | repeats |
| `DELAYS` | `0 5s 1m 5m 1h` | levels (`ms`, `s`, `m`, `h` suffixes; `0` = control) |
| `RATE` | 1000 | on-time events/s |
| `DURATION_S` | 120 | seconds of stream per run |
| `SPAN_S` | 7200 | event time covered by the stream; must be bigger than the largest delay plus the injection start |
| `LATE_N` | 300 | late events per run |
| `LATE_FROM` / `LATE_TO` | 0.625 / 0.917 | the part of the stream where they are injected |
| `METRICS_PORT` | 8042 | the processor's HTTP port |
| `GAP_S` | 5 | pause between runs |
| `SEED` | 3 | the stream and the late events' ids |
| `SKIP_BUILD` / `SKIP_MIGRATE` | 0 | 1 = skip the build / the test migrations |

Processor settings the bench fixes: `EARLY_EMIT=true`, `EARLY_EMIT_INTERVAL_MS=1000`, `TIMER_TICK_MS=200`, `LAG_POLL_MS=1000`. Everything else is the processor's default; the two that decide W3 are `OUT_OF_ORDERNESS_MS=10000` and `ALLOWED_LATENESS_MS=120000`. Window specs: `1m`, `1h`, `5m_s1m` (5 min sliding by 1 min).

What each run measures (columns of `summary.tsv`):

| Column | How |
|---|---|
| `late_sent` | late events produced |
| `late_accepted`, `late_side_output` | `ep_processor_late_events_total{outcome}`: events with a passed window, all of them kept (accepted) or at least one beyond the lateness (side_output) |
| `acc_1m`, `rej_1m`, `acc_1h`, `rej_1h`, `acc_5m`, `rej_5m` | `ep_processor_late_windows_total{window,outcome}`: per window spec, late events accepted into a fired window / rejected |
| `side_output`, `late_rows` | records produced to the late topic, and rows in `late_events FINAL` for the run's tenant |
| `late_update`, `reemit_1m`, `reemit_1h`, `reemit_5m` | `ep_processor_emits_total{kind="late_update"}` and `ep_processor_reemits_total{window}`: the corrections Path B published |
| `early`, `final`, `agg_records` | the other emitted kinds, and every record of the aggregate topic (its end offsets) |
| `ab_win_*`, `ab_cnt_*` | Path A vs Path B per window spec: windows whose count differs, and the total count difference (A - B) |
| `rb_win_*`, `rb_cnt_*` | the SQL reference vs Path B, the same way |
| `ra_win_*` | the SQL reference vs Path A: windows that differ (Path A adds every row, so this should be 0) |
| `fired_1m`, `evicted_1m` | 1m windows fired and evicted in the run |

All three sources are read with the queries of `packages/agg-queries` (Path B collapses versions with `FINAL`/`argMax`, then combines source partitions), over the window range `RANGE` of the suite, after the end of input (`POST /debug/flush?watermark=inf`), so every window is closed when it is compared.

## 3. Instrumentation needed

prom-client defaults (`services/processor/src/metrics.ts`, `collectDefaultMetrics`):
- `process_cpu_seconds_total`

Processor metrics (`services/processor/src/metrics.ts`):
- `ep_processor_late_events_total{bucket,outcome}`, `ep_processor_side_output_total{reason}`
- `ep_processor_emits_total{kind,window}`, `ep_processor_reemits_total{window}`, `ep_processor_emit_errors_total`
- `ep_processor_watermark_ms{scope,partition}`, `ep_processor_open_windows{window}`, `ep_processor_fired_windows_total{window}`, `ep_processor_evicted_windows_total{window}`, `ep_processor_state_entries{partition,window}`
- `ep_processor_consumer_lag{partition}`, `ep_processor_state_limit_rejections_total{window}`, `ep_processor_dlq_total{reason}`, `ep_processor_duplicates_total{partition}`
- **ADDED BY W3** `ep_processor_late_windows_total{window,outcome}` (counter, outcome `accepted` / `rejected`): `late_events_total` counts an event once, but one event can be accepted by its 1h window and rejected by its 1m window, so the decision per window spec needs its own counter. Defined in `services/processor/src/metrics.ts`, incremented in `services/processor/src/processor.ts` next to `late_events_total`.

node_exporter (`job="node"`): `node_cpu_seconds_total`

## 4. Grafana panels

Every processor query has `job="eventpulse-processor",instance="host.docker.internal:8042"` (omitted). `[w]` = `$__rate_interval`.

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | Late events / s by outcome | `sum by (outcome)(rate(ep_processor_late_events_total[w]))` | accepted vs side output, during the injection window |
| 1.2 | Late decisions / s per window spec | `sum by (window, outcome)(rate(ep_processor_late_windows_total[w]))` | which window specs accept or reject the same events |
| 1.3 | Side output / s by reason | `sum by (reason)(rate(ep_processor_side_output_total[w]))` | events diverted, all `beyond_lateness` |
| 2.1 | Aggregate records / s by kind | `sum by (kind)(rate(ep_processor_emits_total[w]))` | late_update = corrections published |
| 2.2 | Re-emissions / s per window spec | `sum by (window)(rate(ep_processor_reemits_total[w]))` | where the corrections land |
| 2.3 | Late events by lateness bucket | `sum by (bucket, outcome)(increase(ep_processor_late_events_total[2m]))` | the delay as the processor saw it |
| 2.4 | Global watermark | `max(ep_processor_watermark_ms{scope="global"})` | event time progressing 60x the wall clock |
| 2.5 | Open windows per spec | `sum by (window)(ep_processor_open_windows)` | late events must not reopen evicted windows |
| 2.6 | 1m windows fired / evicted | `sum(rate(ep_processor_fired_windows_total{window="1m"}[w]))`, same for evicted | the 2 min band where an accepted late event lands |
| 3.1 | Processor CPU | `rate(process_cpu_seconds_total[w])` | no change when late events arrive |
| 3.2 | Window state entries | `sum by (window)(ep_processor_state_entries)` | rejected events must not create state |
| 3.3 | Host CPU by mode | `node_cpu_seconds_total` by mode / CPUs | host headroom |
| 4.1 | Consumer lag | `sum(ep_processor_consumer_lag)` | must stay near 0 |
| 4.2 | State limit and dead letters | `sum(increase(ep_processor_state_limit_rejections_total[1m]))`, `sum(increase(ep_processor_dlq_total[1m]))` | must be 0 |
| 4.3 | Duplicates skipped | `sum(increase(ep_processor_duplicates_total[$__range]))` | must be 0 |
| 4.4 | Emit errors | `sum(increase(ep_processor_emit_errors_total[1m]))` | should be 0 |

Verify in Grafana Explore during a run:

```promql
up{job="eventpulse-processor",instance="host.docker.internal:8042"}
ep_processor_late_windows_total{job="eventpulse-processor"}
```

## 5. Run it

From the repo root.

```bash
# (a) the plan and the time estimate; builds, starts and measures nothing
make w3-dry

# (b) plumbing trial: the control and one 5 min run, ~5 min. Never quoted as a result
REPS=1 DELAYS="0 5m" RESULTS_NAME=w3-trial loadtests/k6/stage-4/W3/run.sh

# (c) the full experiment: 15 runs, ~38 min
make w3-run

# (d) one level by hand, e.g. only 1 min late, 3 repeats
DELAYS=1m RESULTS_NAME=w3-1m loadtests/k6/stage-4/W3/run.sh

# charts of a finished run (results/<name>/charts/)
make w3-chart NAME=w3-20261216-1300
```

`run.sh` does, in order: print the plan; check the containers, the port and 3 GB of free memory; build the processor, sink-clickhouse and the suite's packages; apply the test migrations (`make migrate-test ch-migrate-test`, idempotent); write `env.txt`; start the bench.

To watch a run from another terminal:

```bash
# the watermark and the late counters of the current run
curl -s localhost:8042/debug/stats | jq '{watermark: .watermark.global, partitions: [.partitions[] | {events, position}]}'
curl -s localhost:8042/metrics | grep -E '^ep_processor_(late_events|late_windows|side_output)_total'
```

Results in `loadtests/k6/stage-4/W3/results/<RESULTS_NAME>/`:
- `plan.tsv`: every run with its delay
- `runs.tsv`: one line per run with `start_epoch`, `stream_epoch` (producer start), `late_from_epoch` / `late_to_epoch` (the injection window), `end_epoch` and the status. These are the windows to zoom the dashboard to
- `summary.tsv`: one line per run with every measurement (section 2)
- `runs.jsonl`: the same, plus the error and the processor's log tail for a failed run
- `env.txt`: date, commit, machine, the settings
- `charts/`: from `make w3-chart`

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc.
- Builds `dist/` of the processor, sink-clickhouse and some packages.
- Applies pending migrations to the **test** databases.
- Per run: creates 4 Kafka topics and deletes them at the end; writes rows for one tenant into ClickHouse `eventpulse_test` (`events_raw` and the Path A targets, `agg_*`, `late_events`) and two checkpoint rows into the test Postgres. These rows are not deleted; they are keyed by tenant / processor id, so later runs and the e2e suite do not see them.
- Kills only the processes the bench started (the processor and the two sinks at the end of each run).

## 7. Analyze in Grafana

Dashboard: [infra/observability/dashboards/stage-4/W3 - Late events.json](../../../../infra/observability/dashboards/stage-4/W3%20-%20Late%20events.json) (generated from [dashboard.spec.json](dashboard.spec.json)). Import it in Grafana (Dashboards -> New -> Import -> upload the file) and pick the Prometheus datasource for `ds`.

Read it one run at a time (`stream_epoch` .. `end_epoch` of a line of `runs.tsv`; the injection is `late_from_epoch` .. `late_to_epoch`):
1. Row 1: accepted vs side output, and which window spec decided what.
2. Row 2: the late_update records (corrections) during the injection, the lateness bucket, and that no evicted window comes back.
3. Row 3: the late events should not show in CPU or state.
4. Row 4: lag near 0, no state-limit rejections, dead letters, duplicates or emit errors, or the run does not count.

The Path A / Path B / reference differences and `late_events` rows are only in `summary.tsv`: Prometheus cannot see what is in ClickHouse.
