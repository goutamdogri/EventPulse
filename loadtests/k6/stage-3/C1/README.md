# C1 Triple replay

Why this experiment and what I expect: see notebook/stage-3/experiments/C1/Explanation.md

## 1. Run the server

`run.sh` starts everything it needs itself. The only things I start by hand are the stack and the builds:

- Docker stack up (`docker compose -f infra/compose/docker-compose.yml -f infra/compose/docker-compose.kafka.yml up -d`): 3 Kafka brokers (`ep-kafka1..3`), Postgres (`ep-postgres`), Redis (`ep-redis`), Prometheus, Grafana, node_exporter, kafka-exporter, postgres-exporter, redis-exporter.
- Migrations applied (the `events` table with primary key `(tenant_id, event_id)` and the `sink_offsets` table). The preflight checks `sink_offsets`.
- Nothing listening on :8000 (ingest-api) or :8001 to :8003 (consumer-sinks). The preflight stops with a message if something is.
- Both services built: `pnpm --filter @eventpulse/ingest-api build` and `pnpm --filter @eventpulse/consumer-sink build`. The preflight checks `dist/` for `IDEM_ENABLED` and `ep_sink_duplicates_total`.
- The ingest-api is started by `run.sh` with `node --env-file=.env dist/main.js` under `taskset`. The settings that matter are written in `run.sh` (acks=all, idempotent producer, key = event_id, `IDEM_TTL_S=3600`, one API key `c1key` for tenant `c1-t1`, and `IDEM_ENABLED` per step). Variables already set win over `--env-file`, so a run does not depend on my shell or on `services/ingest-api/.env`. `run.sh` also unsets every one of these variables from my shell first.
- The 3 consumer-sinks run with `SINK_DEDUP=true`: the real sink, `INSERT ... ON CONFLICT (tenant_id, event_id) DO NOTHING` into `events`. No artificial processing delay.
- Pinning (CPU ids): ingest-api 0,6 | consumer-sinks 1, 7 and 1 (the 3rd shares cpu 1 with the 1st) | Kafka brokers 2,8,3,9 | k6 4,10 | Prometheus, Grafana, exporters, Postgres and Redis 5,11. The container cpusets are moved with `docker update` and put back when the script ends.

## 2. Run configuration

There is no rate sweep. One repeat is a fixed sequence of 7 steps on the same 100,000 events (same `event_id`, same body every time):

| Step | Name | What happens | API idempotency |
|---|---|---|---|
| 1 | `first` | k6 sends the 100,000 events for the first time | on |
| 2, 3 | `api-replay` | k6 sends the same 100,000 events again | on |
| 4, 5 | `offset-reset` | stop the 3 sinks, reset the group to the earliest offset, start them again, wait until lag is 0 (no k6) | on |
| 6, 7 | `api-replay-noidem` | the API is restarted with `IDEM_ENABLED=false`, k6 sends the same events again | off |

- Every repeat has its own topic (`c1-events-r<n>`, 6 partitions, RF 3, min ISR 2, recreated at the start of the repeat and deleted at its end), its own consumer group (`c1-r<n>-<epoch>`), and its own RUN_ID (the first block of every event_id: `c1` + repeat + 5 hex digits of the script's start time). So repeats never share Redis keys, rows or `sink_offsets` entries, and nothing has to be deleted between repeats.
- `occurred_at` of event i is `BASE_MS + i` ms, where `BASE_MS` is fixed at the start of the repeat. So the body of event i is byte-for-byte the same in every pass.
- A k6 pass: `constant-arrival-rate`, 1000 req/s for 102 s (the 2 extra seconds make sure all 100,000 indexes are reached; iterations past 100,000 send nothing).
- After every step: wait until the group's lag is 0 on all 6 partitions, then read the counters of the API, of the 3 sinks, the Kafka end offsets and the rows of the run in Postgres.
- 3 repeats x 7 steps (15 k6 passes, 6 offset resets), about 37 minutes.

| Variable | Default | Meaning |
|---|---|---|
| `N_EVENTS` | `100000` | distinct events of one repeat |
| `RATE` | `1000` | req/s of every pass |
| `DURATION_S` | `N_EVENTS/RATE + 2` | length of a pass |
| `STEPS` | the 7 steps above | must start with `first` |
| `REPEATS` | `3` | repeats |
| `BATCH` | `500` | rows per chunk in the sink |
| `GAP_S` | `10` | quiet seconds between steps |
| `PARTITIONS` | `6` | partitions of the topic |
| `DRAIN_TIMEOUT_S` | `300` | longest wait for lag 0 after a step |
| `RESULTS_NAME` | `c1-triple-replay` | results folder |
| `DRY_RUN` | `0` | `1` prints the plan and runs nothing |

Files written per repeat:

- `steps.tsv`: one line per step (k6 passes and resets). Columns:
  - `sent`: events k6 really sent.
  - `rows`: rows of the run in `events` after the step.
  - `idem_new`, `idem_replayed`, `idem_disabled`: increase of `ep_idem_requests_total` by result.
  - `acked`: increase of `ep_kafka_messages_acked_total`.
  - `kafka_added`: records added to the topic, from the log-end offsets.
  - `inserted`, `attempted`: sink rows.
  - `dup_reprocessed`, `dup_redelivered`, `dup_unknown`: increase of `ep_sink_duplicates_total` by cause.
  - `reprocessed_msgs`, `conflicts`.
  - `drain_s`: seconds from the end of the k6 pass, or from the restart of the sinks, until lag 0.
- `summary.tsv`: one line per k6 pass from the shared `analyze.py`. It has the usual latency and error columns plus `step`, `repeat`, `sent`, `rows`, `idem_replayed`, `kafka_added`, `dup_redelivered`, `conflicts` and `drain_s`.
- `captures/`:
  - `<testid>.txt`: the group description before a reset, the reset output, and Redis `dbsize` and `used_memory` after the step.
  - `redis.txt`: Redis `dbsize` at the start and end of every repeat.
  - `r<n>.server.out` and `r<n>.sink<k>.out`: the stdout of the API and of each sink.

A sink process that was just (re)started counts from 0, so for the reset steps the sink "before" values are 0. The API is restarted at step 6, and its "before" values are read after it is ready and before any traffic.

## 3. Instrumentation needed

No server code was changed for C1. Everything below exists already, except the two k6 counters.

- prom-client defaults used: `nodejs_eventloop_lag_p99_seconds`.
- Custom server metrics used:
  - ingest-api: `ep_idem_requests_total{result}`, `ep_idem_redis_latency_seconds_bucket{op,ok}`, `ep_idem_redis_errors_total`, `ep_kafka_messages_acked_total`.
  - consumer-sink: `ep_sink_rows_inserted_total`, `ep_sink_rows_attempted_total`, `ep_sink_duplicates_total{cause}`, `ep_sink_reprocessed_messages_total{partition}`, `ep_sink_conflicting_duplicates_total`, `ep_consumer_db_write_seconds_bucket`, `ep_consumer_lag`, `ep_consumer_rebalances_total`.
- k6 metrics used:
  - `k6_http_req_duration_seconds` (native histogram), `k6_resp_202_total`, `k6_resp_503_total`, `k6_resp_other_total`, `k6_dropped_iterations_total`.
  - `k6_c1_sent_total`: ADDED BY C1, in `loadtests/k6/stage-3/C1/script.js`.
  - `k6_c1_replayed_total`: ADDED BY C1, same file. It counts responses with `Idempotent-Replayed: true`.
  - The k6 metrics exist in Prometheus only after a k6 run.
- Exporters used: `redis_memory_used_bytes` (job `redis`), `pg_stat_database_xact_commit` (job `postgres`).
- node_exporter metrics used: `node_cpu_seconds_total`.

## 4. Grafana panels

`[w]` = `$__rate_interval`. Job filters are left out.

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | Rows inserted vs attempted | `sum(rate(ep_sink_rows_inserted_total[w]))`, same for `_attempted_` | rows that really went into `events` vs rows the sink tried to insert |
| 1.2 | API idempotency outcome | `sum by (result)(rate(ep_idem_requests_total[w]))` | new / replayed / disabled per step |
| 1.3 | Sink duplicates by cause | `sum by (cause)(rate(ep_sink_duplicates_total[w]))` | reprocessed (resets) vs redelivered (no-idempotency passes) |
| 1.4 | Records reaching Kafka | `sum(rate(ep_kafka_messages_acked_total[w]))` | whether a pass produced anything |
| 2.1 | k6 latency p50/p99 by step | `histogram_quantile(0.5, sum by (step)(rate(k6_http_req_duration_seconds[w])))` and 0.99 | cost of a new request vs a replayed one |
| 2.2 | Redis op latency p99 | `histogram_quantile(0.99, sum by (op,le)(rate(ep_idem_redis_latency_seconds_bucket[w])))` | cost of the idempotency check |
| 2.3 | Sink DB write p99 | `histogram_quantile(0.99, sum by (le)(rate(ep_consumer_db_write_seconds_bucket[w])))` | cost of a chunk insert, new rows vs duplicates |
| 2.4 | Reprocessed messages | `sum(rate(ep_sink_reprocessed_messages_total[w]))` | the re-read after each reset |
| 2.5 | Consumer lag | `sum(ep_consumer_lag)` | the backlog a reset creates and how fast it drains |
| 2.6 | Conflicting duplicates (stat) | `sum(increase(ep_sink_conflicting_duplicates_total[$__range]))` | same key, different content |
| 3.1 | CPU busy per pinned group | `1 - avg(rate(node_cpu_seconds_total{mode="idle",cpu=~"$cpu_<group>"}[w]))` | api, sinks, brokers, infra |
| 3.2 | Redis memory used | `redis_memory_used_bytes` | memory of the dedup keys |
| 3.3 | Postgres commits/s | `sum(rate(pg_stat_database_xact_commit[w]))` | chunk transactions |
| 3.4 | Event-loop lag p99 | `max by (job)(nodejs_eventloop_lag_p99_seconds)` | API and sinks |
| 4.1 | k6 sent vs target | `sum by (step)(rate(k6_c1_sent_total[w]))`, `k6_c1_replayed_total` | every pass sent all events |
| 4.2 | k6 dropped iterations | `sum by (testid)(increase(k6_dropped_iterations_total[w]))` | must be 0 |
| 4.3 | k6 responses by class | `rate(k6_resp_202_total[w])`, `_503_`, `_other_` | all 202 |
| 4.4 | k6 CPU busy | node CPU on `$cpu_k6` | generator headroom, under 70 % |
| 4.5 | Redis idempotency errors | `sum(increase(ep_idem_redis_errors_total[w]))` | must be 0 |
| 4.6 | Consumer rebalances | `sum(increase(ep_consumer_rebalances_total[w]))` | only at repeat start and after resets |

Verify in Grafana Explore after a run:

```promql
count by (step) (k6_c1_sent_total)
sum by (result) (ep_idem_requests_total{job="eventpulse-nodejs"})
```

## 5. Run it

```bash
cd loadtests/k6/stage-3/C1
DRY_RUN=1 ./run.sh                                                         # (a) print the plan, run nothing
N_EVENTS=5000 RATE=500 REPEATS=1 RESULTS_NAME=c1-trial ./run.sh            # (b) small trial, about 3 min (never quote its numbers)
./run.sh                                                                   # (c) the full experiment, about 37 min
STEPS="first api-replay" REPEATS=1 RESULTS_NAME=c1-api-only ./run.sh       # (d) only some steps (must start with first)
```

A single k6 pass by hand through the shared runner, when an ingest-api and sinks are already running on a topic I created (the RUN_ID and BASE_MS must be the same for every pass that should replay):

```bash
cd loadtests/k6
RESULTS_NAME=c1-manual LABEL=c1-manual-p1 SCRIPT=stage-3/C1/script.js RUN_ID=c1f00001 BASE_MS=$(date +%s000) \
  STEP=first N_EVENTS=100000 RATE=1000 DURATION=102s API_KEY=c1key ROUTE=/healthz K6_CPUS=4,10 ./runner.sh
```

To watch during a run, in another terminal:

```bash
watch -n1 'docker exec ep-kafka1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka1:19092 --describe --all-groups | grep c1-'
watch -n2 'curl -s localhost:8000/metrics | grep "^ep_idem_requests_total"'
watch -n2 'for p in 8001 8002 8003; do curl -s localhost:$p/metrics | grep "^ep_sink_duplicates_total"; done'
```

Results: `results/<RESULTS_NAME>/` inside this folder: `steps.tsv`, `summary.tsv`, `runs.tsv` (testid, step, start and end epoch, status), `env.txt`, `captures/`, and the k6 lap JSONs under `<timestamp>/`.

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc.
- Kafka topics: creates `c1-events-r<n>` (deletes it first if it exists) and deletes it at the end of the repeat.
- Consumer groups: resets the offsets of its own groups `c1-r<n>-<epoch>` to the earliest offset (`kafka-consumer-groups.sh --reset-offsets --to-earliest --execute`, inside a broker container). The groups stay registered in Kafka (empty) after the run.
- Postgres: adds up to 100,000 rows per repeat to `events` (tenant `c1-t1`) and rows to `sink_offsets` for its groups. Nothing is deleted.
- Redis: adds one idempotency key per event (100,000 per repeat). They expire after the 1 h TTL.
- Processes: starts the ingest-api and 3 consumer-sinks and stops them (SIGTERM, then SIGKILL after 10 s) at the end of each repeat and on exit.
- Container cpusets: `docker update --cpuset-cpus` on the brokers, Postgres, Redis and the monitoring containers. They are put back in the EXIT trap (also on Ctrl+C). `KEEP_PINNING=1` leaves them pinned.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-3/C1 - Triple replay.json`](../../../../infra/observability/dashboards/stage-3/C1%20-%20Triple%20replay.json) (spec: `dashboard.spec.json` in this folder, built with the skill's `gen_dashboard.py`). Import: Grafana, Dashboards, New, Import, upload the JSON, pick the Prometheus datasource.

Zoom to one repeat with the epochs in `runs.tsv`. Read the rows in order: row 1 (did storage change, and which layer stopped each copy), row 2 (what dedup cost at each layer), row 3 (where the CPU went), row 4 (is the run valid: sent = 100,000 per pass, dropped iterations 0, all 202, Redis errors 0, no rebalance inside a pass).
