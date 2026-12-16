# W12 Backfill and reprocessing

Why this experiment and what I expect: see [notebook/stage-4/experiments/W12/Explanation.md](../../../../notebook/stage-4/experiments/W12/Explanation.md)

## 1. Run the server

There is no server to start by hand. [run.sh](run.sh) starts the harness [tests/stream/bench/w12.bench.ts](../../../../tests/stream/bench/w12.bench.ts), which builds a full Stage 4 pipeline per repeat on throw-away topics and runs the repo's own backfill tool against it:

```
golden producer (day tenant, live tenant) --> Kafka (3 partitions)
   --> live processor (:8042) --> aggregates topic --> sink agg role (:8032) --> agg_1m / agg_1h / agg_5m_s1m (Path B)
   |                                                                        \--> MV --> w12_add_<id> (SummingMergeTree: the "additive" design)
   --> sink raw role (:8032) --> events_raw --> Path A views
backfill:   tools/processor-reset backfill --> temporary processor (:8041, own group) --> aggregates topic (same keys, same versions)
raw replay: second sink, raw role only (:8031, own group, from the beginning, other batch size) --> events_raw
```

- Needs `make up` (ClickHouse, Kafka, Schema Registry, Postgres) and `services/sink-clickhouse/.env.test`.
- Ports 8041, 8042 (processors) and 8031, 8032 (sinks) must be free: all four are Prometheus targets, so the dashboard sees the bench's processes. Stop a live processor or sink that uses them.
- Nothing is CPU-pinned.

## 2. Run configuration

Per repeat (3 repeats, about 12 minutes plus the build):

| Step | What happens |
|---|---|
| 0. additive | a SummingMergeTree `w12_add_<id>` and a materialized view on `agg_1m` that ADDS the `cnt` of every row the agg sink writes for the day tenant: what a consumer that increments a counter per emitted record would do |
| 1. day | 86,400 events over one day of event time (2026-11-28, one per second on average, 4 types) for the day tenant; settled; Path B, Path A, the additive table and the reference (`events_raw FINAL`) for the day; Path B's rows saved |
| 2. live | 200 events/s for a second tenant (event time from 2026-11-29 02:00, past every backfill horizon), until step 5; 30 s of baseline |
| 3. backfill | `tools/processor-reset backfill --from 2026-11-28 --to 2026-11-29`: a temporary processor in its own group reads the day again and re-publishes its windows. Then Path B again, compared row by row (key, version, counts) with the saved rows, and the additive table again |
| 4. raw replay | a second sink, raw role only, its own group, reading the topic from the beginning with batches of 7,000 (so its dedup tokens differ from the live sink's): what an offset reset of the raw sink would do. Then Path A, Path B, `events_raw` with and without FINAL |
| 5. end | live stops, everything settles; reference vs Path B and Path A per window for the day |

The pipeline's processor runs with `EARLY_EMIT=false`, so each (type, window, source partition) is emitted once as a final in step 1: the additive table starts out correct.

| Env | Default | Meaning |
|---|---|---|
| `RESULTS_NAME` | `w12-<date>` | results go to `results/$RESULTS_NAME/` |
| `REPS` | 3 | repeats (each a fresh pipeline) |
| `DAY_EVENTS` | 86400 | events in the replayed day |
| `LIVE_RATE` | 200 | live events/s during the replays |
| `BASE_S` / `TAIL_S` | 30 / 15 | live baseline before the backfill; pause after each replay |
| `REPLAY_BATCH` | 7000 | the raw replay sink's batch size |
| `METRICS_PORT` / `BACKFILL_PORT` | 8042 / 8041 | live and backfill processors |
| `SINK_METRICS_PORT` / `REPLAY_SINK_PORT` | 8032 / 8031 | live and replay sinks |
| `PHASE_TIMEOUT_S` | 900 | longest wait for a settle, the backfill or the replay |
| `SKIP_BUILD` / `SKIP_MIGRATE` | 0 / 0 | 1 = skip the pnpm build / the test-database migrations |

What each run records:

| File | Columns |
|---|---|
| `summary.tsv` (per repeat) | `ref_day`; after the day: `b_day_initial`, `a_day_initial`, `add_day_initial`; after the backfill: `backfill_s`, `backfill_rows_written`, `b_day_after_backfill`, `add_day_after_backfill`, `b_identical_after_backfill` (1 = every Path B row the same key, version and counts), `diffs_ref_b_after_backfill`; after the raw replay: `raw_replay_s`, `raw_rows_day`, `raw_final_day`, `a_day_after_replay`, `b_day_after_replay`, `ref_day_after_replay`; at the end: `diffs_ref_b_end`, `diffs_ref_a_end`; live impact: `live_proc_lag_max_*`, `live_fresh_s_*` (median, and max during the backfill), `live_cores_base/backfill`, `agg_lag_max_backfill`, `raw_lag_max_replay` |
| `samples.tsv` (every second from the live start) | `phase`, `live_sent`, `live_proc_lag`, `live_proc_cpu_s`, `backfill_proc_lag`, `raw_lag`, `agg_lag`, `replay_raw_lag`, `live_fresh_s` (live event-time head minus the end of the live tenant's newest final 1m window in Path B) |
| `backfill-<rep>.log` | the backfill tool's output |

All day totals are counts over 1m windows of 2026-11-28 for the day tenant.

## 3. Instrumentation needed

No new metric. Processors (`job="eventpulse-processor"`, :8042 live, :8041 backfill): `ep_processor_events_total`, `…consumer_lag`, `…late_events_total`, `…side_output_total`, `…dlq_total`, `process_cpu_seconds_total`. Sinks (`job="eventpulse-sink-clickhouse"`, :8032 live, :8031 replay): `ep_ch_sink_rows_inserted_total`, `…consumer_lag`, `…dlq_total`, `…dedup_token_hits_total`. ClickHouse: `ClickHouseProfileEvents_InsertedRows`. node_exporter: `node_cpu_seconds_total`.

One harness change: `pipeline()` takes `sinkEnv` and `spawnChSink` honours a fixed `METRICS_PORT` (both added with W9).

## 4. Grafana panels

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | Events merged / s | `rate(ep_processor_events_total[w])` for :8042 and :8041 | the backfill reads the day fast, the live processor stays at 200/s |
| 1.2 | Rows written by the sink / s | `rate(ep_ch_sink_rows_inserted_total[w])` by role, and the replay sink | the backfill's windows (agg role), the replay's raw rows |
| 2.1 | Live processor lag | `ep_processor_consumer_lag` for :8042 and :8041 | the live one stays flat |
| 2.2 | Sink lags | `ep_ch_sink_consumer_lag` by role, and the replay sink | agg burst during the backfill |
| 2.3 | Processor CPU | `rate(process_cpu_seconds_total[w])` for both processors | competition for the host |
| 3.1 | Host CPU by mode | `node_cpu_seconds_total` by mode / CPUs | |
| 3.2 | ClickHouse inserted rows / s | `rate(ClickHouseProfileEvents_InsertedRows[w])` | including the views |
| 4.1 | Late events and side output | `increase(…late_events_total[1m])`, `increase(…side_output_total[1m])` (live) | must be 0 |
| 4.2 | Dead letters | `increase(ep_processor_dlq_total[1m])`, `increase(ep_ch_sink_dlq_total[1m])` | must be 0 |
| 4.3 | Token hits (replay sink) | `increase(ep_ch_sink_dedup_token_hits_total[1m])` | about 0: new batch boundaries |

Verify in Grafana Explore during a run:

```promql
sum(rate(ep_processor_events_total{job="eventpulse-processor",instance="host.docker.internal:8041"}[1m]))
```

## 5. Run it

From the repo root.

```bash
# (a) the plan; starts and measures nothing
make w12-dry

# (b) plumbing trial: one repeat, a smaller day, ~3 min after the build. Never quoted as a result
REPS=1 DAY_EVENTS=20000 BASE_S=15 RESULTS_NAME=w12-trial loadtests/k6/stage-4/W12/run.sh

# (c) the full experiment: 3 repeats
make w12-run

# charts of a finished run (results/<name>/charts/)
make w12-chart NAME=w12-20261216-2200
```

`run.sh` does, in order: print the plan; check the containers, the four ports and the test env file; write `env.txt`; build; migrate the test databases; run the bench.

Results in `loadtests/k6/stage-4/W12/results/<RESULTS_NAME>/`:
- `runs.tsv`: one line per repeat with `start_epoch`, `day_done_epoch`, `backfill_epoch`, `backfill_end_epoch`, `replay_epoch`, `replay_end_epoch`, `end_epoch` and the status: the windows to zoom the dashboard to
- `summary.tsv`, `samples.tsv`, `backfill-<rep>.log`, `runs.jsonl`: section 2
- `env.txt`: date, commit, machine, ClickHouse version and limits, the run's settings
- `charts/`: from `make w12-chart`

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc.
- Builds the services (`pnpm ... build`), migrates the test databases (`make migrate-test ch-migrate-test`), creates and deletes throw-away Kafka topics and consumer groups (the backfill tool deletes its own group), starts and stops its own processors and sinks.
- Per repeat, creates and drops a table `w12_add_<id>` and its materialized view in the ClickHouse test database; rows go to the test databases only.

## 7. Analyze in Grafana

Dashboard: [infra/observability/dashboards/stage-4/W12 - Backfill and reprocessing.json](../../../../infra/observability/dashboards/stage-4/W12%20-%20Backfill%20and%20reprocessing.json) (generated from [dashboard.spec.json](dashboard.spec.json)). Import it in Grafana (Dashboards -> New -> Import -> upload the file) and pick the Prometheus datasource for `ds`.

Read it one repeat at a time (a line of `runs.tsv`):
1. Row 1, `backfill_epoch` to `backfill_end_epoch`: a burst on the backfill processor (:8041) and on the agg role; `replay_epoch` to `replay_end_epoch`: a burst on the replay sink.
2. Row 2: the live processor's lag and CPU next to the backfill's; the sink lags.
3. Row 4: no late events, no dead letters, about no token hits.

Equality, doubling and the times are in `summary.tsv`; the live freshness over time is in `samples.tsv`.
