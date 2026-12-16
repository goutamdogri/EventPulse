# W9 ClickHouse slow or down

Why this experiment and what I expect: see [notebook/stage-4/experiments/W9/Explanation.md](../../../../notebook/stage-4/experiments/W9/Explanation.md)

## 1. Run the server

There is no server to start by hand. [run.sh](run.sh) starts the harness [tests/stream/bench/w9.bench.ts](../../../../tests/stream/bench/w9.bench.ts), which builds a full Stage 4 pipeline per run on throw-away topics. The only difference from the stream tests: the sink reaches ClickHouse **through Toxiproxy**, so the bench can slow it down or cut it.

```
bench producer --acks=all--> Kafka (throw-away topic, 3 partitions)
                               |-> processor (:8042)  -> aggregates topic -> sink agg role -+
                               '-> sink raw role (:8032) ------------------------------------+-> Toxiproxy "ch" :18123 -> ClickHouse :8123
bench probes: sink /metrics + /readyz, processor /metrics, ClickHouse /ping (direct, not through the proxy)
```

- Needs `make up` (ClickHouse, Kafka, Schema Registry, Postgres), `make test-infra-up` and `make toxiproxy` (the proxy `ch`), and `services/sink-clickhouse/.env.test`.
- Ports 8032 (sink) and 8042 (processor) must be free: both are Prometheus targets, so the dashboard sees the bench's processes. Stop a live sink or processor that uses them.
- The `kill` fault kills the **shared** ClickHouse container and starts it again; anything else using ClickHouse (a live pipeline, Grafana panels on ClickHouse) sees the outage too.
- Nothing is CPU-pinned.

## 2. Run configuration

Every run: a fresh pipeline; the producer sends 2,000 events/s (event ids random, key = event id, 10 types, event time = wall time from `2026-11-28 00:00`, so one day partition) for 20 s warm-up + 60 s fault + 60 s after = 280,000 events. The sink uses the production batch settings (10,000 rows / 1 s, retries 500 ms .. 30 s, unhealthy after 30 s, request timeout 30 s). The fault is on from second 20 to second 80:

| Fault | How | What it imitates |
|---|---|---|
| `none` | nothing | the baseline |
| `slow` | Toxiproxy `latency` toxic, 2,000 ms on every response | ClickHouse slow to answer (overloaded, long merges) |
| `bw` | Toxiproxy `bandwidth` toxic, 100 KB/s for the data the sink sends | a slow network or a ClickHouse that reads inserts slowly |
| `cut` | the proxy disabled | ClickHouse down: connection refused |
| `ackloss` | Toxiproxy `timeout` toxic (timeout 0) on responses | ClickHouse writes the insert, the answer is lost: the sink times out and retries the same batch with the same token |
| `cpu` | `docker update --cpus 0.2 ep-clickhouse`, then back to its own limit | ClickHouse starved of CPU |
| `kill` | the bandwidth toxic for 5 s (inserts are mid-transfer), then `docker kill -s KILL ep-clickhouse`; `docker start` when the fault ends | ClickHouse crashing in the middle of an insert, then restarting |

7 faults x 3 repeats = 21 runs, order rotated by one per repeat, about 64 minutes.

| Env | Default | Meaning |
|---|---|---|
| `RESULTS_NAME` | `w9-<date>` | results go to `results/$RESULTS_NAME/` |
| `REPS` | 3 | repeats |
| `FAULTS` | `none slow bw cut ackloss cpu kill` | the faults |
| `RATE` / `PARTITIONS` | 2000 / 3 | events/s, source topic partitions |
| `WARM_S` / `FAULT_S` / `POST_S` | 20 / 60 / 60 | the three parts of the stream |
| `SLOW_MS` / `BW_KBPS` / `CPU_LIMIT` / `KILL_LEAD_S` | 2000 / 100 / 0.2 / 5 | the faults' sizes |
| `DRAIN_TIMEOUT_S` | 600 | longest wait for the sink and Path B to drain after the stream |
| `SINK_METRICS_PORT` / `METRICS_PORT` | 8032 / 8042 | the scraped sink and processor |
| `SKIP_BUILD` / `SKIP_MIGRATE` | 0 / 0 | 1 = skip the pnpm build / the test-database migrations |

What each run records:

| File | Columns |
|---|---|
| `samples.tsv` (every second) | `t_s` from the stream start, producer `sent` and slowest `send_max_ms`; sink `lag`, `buffered`, `paused`, `sink_ch_up`, `rows_inserted`, `retries`, `failed_batches`, `token_hits`, `ready`; `ch_ping` (direct); processor `proc_events`, `proc_lag` |
| `summary.tsv` (per run) | ingest: `produce_rate_warm/fault/post`, `send_p99_ms_warm/fault`, `send_max_ms_fault`; processor: `proc_rate_warm/fault`, `max_proc_lag`; sink: `sink_rate_warm/fault`, `baseline_lag`, `max_lag`, `lag_fault_end`, `first_insert_s` (fault end to the first stored row), `drain_s` (fault end to the lag back to normal: at most twice the warm-up median and at least one second of events), `peak_drain_rows_s`, `sink_drain_after_stream_s`, `not_ready_s`, `ch_down_s`, `ch_restart_s` (kill), `retries`, `failed_batches`, `token_hits`; data: `raw_rows`, `raw_final`, `distinct_offsets`, `missing_offsets`, `dup_rows`, `dup_runs` (contiguous runs of duplicated offsets), `max_dup_run`; totals: `ref_*`, `a_minus_ref_*`, `b_minus_ref_*` per window |
| `runs.tsv` | `start_epoch`, `stream_epoch`, `fault_epoch`, `fault_end_epoch`, `stream_end_epoch`, `end_epoch`, `status` (`OK`, `MISSING` = offsets missing, `ERROR`) |

## 3. Instrumentation needed

No new metric. Sink (`job="eventpulse-sink-clickhouse"`, :8032): `ep_ch_sink_consumer_lag`, `…rows_inserted_total`, `…retries_total`, `…dedup_token_hits_total`, `…paused_partitions`, `…clickhouse_up`, `…buffered_rows`, `…insert_duration_seconds`, `…batches_total`, `…dlq_total`, and `/readyz`. Processor (`job="eventpulse-processor"`, :8042): `ep_processor_events_total`, `ep_processor_consumer_lag`. ClickHouse (`job="clickhouse"`): `ClickHouseProfileEvents_InsertQuery`, `…UserTimeMicroseconds`, `…SystemTimeMicroseconds`, `up`. node_exporter: `node_cpu_seconds_total`.

One harness change: `pipeline()` in `tests/stream/src/pipeline.ts` takes `sinkEnv` (the proxied `CLICKHOUSE_URL`, the batch settings and the metrics port), and `spawnChSink` uses a fixed `METRICS_PORT` as its port.

## 4. Grafana panels

Sink queries have `job="eventpulse-sink-clickhouse",instance=":8032",role="raw"`, processor queries `instance=":8042"` (omitted). `[w]` = `$__rate_interval`.

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | Sink consumer lag | `sum(ep_ch_sink_consumer_lag)` | grows during the fault, falls in the drain |
| 1.2 | Ingest vs storage | `rate(ep_ch_sink_rows_inserted_total[w])`, `rate(ep_processor_events_total[w])` | the processor keeps going, the sink stops |
| 2.1 | Failed attempts and token hits | `rate(…retries_total[w])`, `rate(…dedup_token_hits_total[w])` | the backoff; hits after ackloss |
| 2.2 | Paused, up, buffered | `ep_ch_sink_paused_partitions`, `ep_ch_sink_clickhouse_up`, `sum(…buffered_rows) / 1000` | bounded memory, lag stays in Kafka |
| 2.3 | Insert duration p50 / p99 | `histogram_quantile(…insert_duration_seconds_bucket)` | slow, bw, ackloss, cpu |
| 3.1 | ClickHouse inserts and scrape up | `rate(ClickHouseProfileEvents_InsertQuery[w])`, `up{job="clickhouse"}` | the kill gap |
| 3.2 | ClickHouse CPU used by queries | `(rate(…UserTimeMicroseconds[w]) + rate(…SystemTimeMicroseconds[w])) / 1e6` | capped under cpu |
| 3.3 | Host CPU by mode | `node_cpu_seconds_total` by mode / CPUs | |
| 4.1 | Dead letters, bisected batches | `increase(…dlq_total[1m])`, `increase(…batches_total{outcome="bisected"}[1m])` | must be 0 |
| 4.2 | Processor lag | `sum(ep_processor_consumer_lag)` | must stay small |
| 4.3 | Sink and processor up | `up` of both targets | must stay 1 |

Verify in Grafana Explore during a run:

```promql
sum(ep_ch_sink_consumer_lag{job="eventpulse-sink-clickhouse",instance="host.docker.internal:8032",role="raw"})
```

## 5. Run it

From the repo root.

```bash
# (a) the plan and the time estimate; starts and changes nothing
make w9-dry

# (b) plumbing trial: one repeat, two faults, short fault, ~6 min. Never quoted as a result
REPS=1 FAULTS="none cut" FAULT_S=30 POST_S=30 RESULTS_NAME=w9-trial loadtests/k6/stage-4/W9/run.sh

# (c) the full experiment: 21 runs
make w9-run

# charts of a finished run (results/<name>/charts/)
make w9-chart NAME=w9-20261216-1900
```

`run.sh` does, in order: print the plan; check the containers, the proxy, the free ports and the test env file; read ClickHouse's CPU limit; write `env.txt`; build the services; migrate the test databases; run the bench. On exit (also Ctrl-C) it removes the toxics, enables the proxy, restores the CPU limit and starts ClickHouse if it is stopped.

To see the proxy's state by hand:

```bash
curl -s http://localhost:8474/proxies/ch
```

Results in `loadtests/k6/stage-4/W9/results/<RESULTS_NAME>/`:
- `runs.tsv`: one line per run with its epochs: the windows to zoom the dashboard to
- `summary.tsv`, `samples.tsv`, `runs.jsonl`, `plan.tsv`: section 2
- `env.txt`: date, commit, machine, ClickHouse version and limits, Toxiproxy version, the sink's retry knobs, ClickHouse's dedup and fsync settings
- `charts/`: from `make w9-chart`

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc.
- **Kills and restarts the ClickHouse container** `ep-clickhouse` (`docker kill -s KILL`, `docker start`), once per `kill` run (3 times).
- **Changes ClickHouse's CPU limit** (`docker update --cpus 0.2 ep-clickhouse`) during each `cpu` run and restores the limit it read at the start.
- Adds and removes Toxiproxy toxics on the proxy `ch`, and disables and enables it.
- Builds the services (`pnpm ... build`), migrates the test databases (`make migrate-test ch-migrate-test`), creates and deletes throw-away Kafka topics, starts and stops its own processor and sink; rows go to the test databases only.

## 7. Analyze in Grafana

Dashboard: [infra/observability/dashboards/stage-4/W9 - ClickHouse slow or down.json](../../../../infra/observability/dashboards/stage-4/W9%20-%20ClickHouse%20slow%20or%20down.json) (generated from [dashboard.spec.json](dashboard.spec.json)). Import it in Grafana (Dashboards -> New -> Import -> upload the file) and pick the Prometheus datasource for `ds`.

Read it one run at a time (a line of `runs.tsv`, `stream_epoch` to `end_epoch`):
1. Row 1: the lag rising from `fault_epoch`, falling after `fault_end_epoch`; the processor line flat at about 2,000/s the whole time.
2. Row 2: retries spaced by the backoff during cut and kill, token hits after ackloss, paused partitions and the sink's view of ClickHouse, insert durations under slow, bw, cpu.
3. Row 3: the gap of the kill, ClickHouse's CPU capped under cpu.
4. Row 4: no dead letters, a flat processor lag, both processes up.

The numbers to quote are in `summary.tsv`; `samples.tsv` has each run's timeline.
