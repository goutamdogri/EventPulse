# C4 Dedup window expiry

Why this experiment and what I expect: see notebook/stage-3/experiments/C4/Explanation.md

## 1. Run the server

`run.sh` starts everything it needs itself. The only things I start by hand are the stack and the builds:

- Docker stack up (`docker compose -f infra/compose/docker-compose.yml -f infra/compose/docker-compose.kafka.yml up -d`): 3 Kafka brokers (`ep-kafka1..3`), Postgres (`ep-postgres`), Redis (`ep-redis`, `maxmemory 1gb`, `maxmemory-policy noeviction`), Prometheus, Grafana, node_exporter, kafka-exporter, postgres-exporter, redis-exporter.
- Migrations applied (the `events` table with primary key `(tenant_id, event_id)` and the `sink_offsets` table). The preflight checks `sink_offsets`.
- Nothing listening on :8000 (ingest-api) or :8001 to :8003 (consumer-sinks). The preflight stops with a message if something is.
- Both services built: `pnpm --filter @eventpulse/ingest-api build` and `pnpm --filter @eventpulse/consumer-sink build`. The preflight checks `dist/` for `IDEM_TTL_S` and `ep_sink_duplicates_total`.
- The ingest-api is started by `run.sh` with `node --env-file=.env dist/main.js` under `taskset`, once per repeat. The settings that matter are written in `run.sh`: acks=all, idempotent producer, key = event_id, one API key `c4key` for tenant `c4-t1`, `IDEM_ENABLED=true` and **`IDEM_TTL_S=300`** (the default is 3600). `IDEM_INFLIGHT_TTL_S` stays at its default of 30 s. Variables already set win over `--env-file`, so `run.sh` unsets every one of these variables from my shell first.
- The 3 consumer-sinks run with `SINK_DEDUP=true`: the real sink, `INSERT ... ON CONFLICT (tenant_id, event_id) DO NOTHING` into `events`. No artificial processing delay. They run for the whole repeat (no restart, no offset reset).
- The preflight also checks that Redis uses `noeviction`, so a key can only disappear because its TTL ran out.
- Pinning (CPU ids): ingest-api 0,6 | consumer-sinks 1, 7 and 1 (the 3rd shares cpu 1 with the 1st) | Kafka brokers 2,8,3,9 | k6 4,10 | Prometheus, Grafana, exporters, Postgres and Redis 5,11. The container cpusets are moved with `docker update` and put back when the script ends.

## 2. Run configuration

There is no rate sweep. The variable is the age of the copy compared with the window: one repeat is a fixed sequence of 5 steps on the same 100,000 events (same `event_id`, same body every time):

| Step | Name | When it starts | What happens |
|---|---|---|---|
| 1 | `first` | at the start of the repeat (call this time T) | k6 sends the 100,000 events for the first time |
| 2 | `replay-in-window` | right after step 1, about T + 125 s | k6 sends the same 100,000 events again. Must start before T + `IDEM_TTL_S` - `EXPIRY_MARGIN_S` (T + 270 s), otherwise the step is marked `WINDOW_MISSED` |
| 3 | `wait-expiry` | after step 2 | no traffic. Sleeps until T + `IDEM_TTL_S` + `EXPIRY_MARGIN_S` (T + 330 s), then counts the keys of the run left in Redis |
| 4 | `replay-expired` | at T + 330 s or later | k6 sends the same 100,000 events a third time |
| 5 | `replay-rearmed` | right after step 4 | and a fourth time. Must start before the keys written by step 4 are 270 s old |

- Every event of a pass is sent about i / RATE seconds after the start of the pass, so the time between two passes is (almost) the same for every event. That is why the start times above decide inside or outside the window for all 100,000 events at once.
- The Redis key of event i is `idem:c4-t1:<event_id>`. Its TTL starts when the API marks it done, right after the Kafka ack.
- Every repeat has its own topic (`c4-events-r<n>`, 6 partitions, RF 3, min ISR 2, recreated at the start of the repeat and deleted at its end), its own consumer group (`c4-r<n>-<epoch>`), and its own RUN_ID (the first block of every event_id: `c4` + repeat + 5 hex digits of the script's start time). So repeats never share Redis keys, rows or `sink_offsets` entries.
- `occurred_at` of event i is `BASE_MS + i` ms, where `BASE_MS` is fixed at the start of the repeat. So the body of event i is byte-for-byte the same in every pass.
- A k6 pass: `constant-arrival-rate`, 1000 req/s for 102 s (the 2 extra seconds make sure all 100,000 indexes are reached; iterations past 100,000 send nothing).
- After every step: wait until the group's lag is 0 on all 6 partitions, then read the counters of the API and of the 3 sinks, the Kafka end offsets and bytes, the keys of the run in Redis and the rows of the run in Postgres.
- 3 repeats x 5 steps (12 k6 passes, 3 timed waits), about 31 minutes. A repeat cannot be shorter than `IDEM_TTL_S` + `EXPIRY_MARGIN_S` + the two passes after it.

| Variable | Default | Meaning |
|---|---|---|
| `N_EVENTS` | `100000` | distinct events of one repeat |
| `RATE` | `1000` | req/s of every pass |
| `DURATION_S` | `N_EVENTS/RATE + 2` | length of a pass |
| `IDEM_TTL_S` | `300` | the window under test, passed to the API |
| `EXPIRY_MARGIN_S` | `30` | safety margin before (in-window passes) and after (expired pass) the window edge |
| `STEPS` | the 5 steps above | must start with `first`; `replay-expired` waits for the expiry by itself if `wait-expiry` is left out |
| `REPEATS` | `3` | repeats |
| `BATCH` | `500` | rows per chunk in the sink |
| `GAP_S` | `10` | quiet seconds after each k6 pass |
| `PARTITIONS` | `6` | partitions of the topic |
| `DRAIN_TIMEOUT_S` | `300` | longest wait for lag 0 after a step |
| `RESULTS_NAME` | `c4-window-expiry` | results folder |
| `DRY_RUN` | `0` | `1` prints the plan and runs nothing |

The script refuses an `IDEM_TTL_S` that is too short for an in-window replay to start inside the window (`DURATION_S + 10 + GAP_S + EXPIRY_MARGIN_S` must be below it), and one below 30 (the API rejects a TTL shorter than `IDEM_INFLIGHT_TTL_S`).

Files written:

- `steps.tsv`: one line per step. Columns:
  - `sent`: events k6 really sent.
  - `rows`: rows of the run in `events` after the step.
  - `run_keys`: keys `idem:c4-t1:<RUN_ID>-*` in Redis after the step (SCAN; an expired key is never returned).
  - `redis_used_bytes`: Redis `used_memory` after the step.
  - `idem_new`, `idem_replayed`, `idem_in_progress`, `idem_fail_open`: increase of `ep_idem_requests_total` by result.
  - `acked`: increase of `ep_kafka_messages_acked_total`.
  - `kafka_added`: records added to the topic, from the log-end offsets.
  - `kafka_bytes`: bytes added to the topic on disk, summed over all 3 replicas (`kafka-log-dirs.sh`).
  - `consumed`: increase of `ep_consumer_messages_consumed_total` (records the sinks read, before dedup).
  - `inserted`, `attempted`: sink rows.
  - `dup_reprocessed`, `dup_redelivered`, `dup_unknown`: increase of `ep_sink_duplicates_total` by cause.
  - `conflicts`.
  - `drain_s`: seconds from the end of the k6 pass until lag 0.
  - `waited_s`: seconds the step slept waiting for the keys to expire.
- `summary.tsv`: one line per k6 pass from the shared `analyze.py`. It has the usual latency and error columns plus `step`, `repeat`, `sent`, `rows`, `idem_new`, `idem_replayed`, `kafka_added`, `kafka_bytes`, `consumed`, `dup_redelivered` and `drain_s`.
- `captures/`:
  - `<testid>.txt`: Redis keys of the run, `dbsize`, `used_memory` and `expired_keys` after the step (and at the start of `wait-expiry`).
  - `redis.txt`: Redis `dbsize` and `used_memory` at the start and end of every repeat.
  - `r<n>.server.out` and `r<n>.sink<k>.out`: the stdout of the API and of each sink.

## 3. Instrumentation needed

No server code was changed for C4. Everything below exists already, except the two k6 counters.

- prom-client defaults used: `nodejs_eventloop_lag_p99_seconds`.
- Custom server metrics used:
  - ingest-api: `ep_idem_requests_total{result}`, `ep_idem_redis_latency_seconds_bucket{op,ok}`, `ep_idem_redis_errors_total`, `ep_kafka_messages_acked_total`.
  - consumer-sink: `ep_consumer_messages_consumed_total`, `ep_sink_rows_inserted_total`, `ep_sink_rows_attempted_total`, `ep_sink_duplicates_total{cause}`, `ep_sink_conflicting_duplicates_total`, `ep_consumer_db_write_seconds_bucket`.
- k6 metrics used:
  - `k6_http_req_duration_seconds` (native histogram), `k6_resp_202_total`, `k6_resp_503_total`, `k6_resp_other_total`, `k6_dropped_iterations_total`.
  - `k6_c4_sent_total`: ADDED BY C4, in `loadtests/k6/stage-3/C4/script.js`.
  - `k6_c4_replayed_total`: ADDED BY C4, same file. It counts responses with `Idempotent-Replayed: true`.
  - The k6 metrics exist in Prometheus only after a k6 run.
- Exporters used: `redis_db_keys{db}`, `redis_expired_keys_total`, `redis_evicted_keys_total`, `redis_memory_used_bytes` (job `redis`), `pg_stat_database_xact_commit` (job `postgres`).
- node_exporter metrics used: `node_cpu_seconds_total`.

## 4. Grafana panels

`[w]` = `$__rate_interval`. Job filters are left out.

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | API idempotency outcome | `sum by (result)(rate(ep_idem_requests_total[w]))` | new / replayed per pass: the flip at the window edge |
| 1.2 | Records reaching Kafka | `sum(rate(ep_kafka_messages_acked_total[w]))` | which passes produced copies |
| 1.3 | Read before dedup vs stored | `sum(ep_consumer_messages_consumed_total)`, `sum(ep_sink_rows_inserted_total)` | what a pre-sink counter sees vs what is stored |
| 1.4 | Sink duplicates by cause | `sum by (cause)(rate(ep_sink_duplicates_total[w]))` | late copies absorbed by the sink |
| 2.1 | Redis keys | `sum(redis_db_keys{db="db0"})` | keys appearing and expiring |
| 2.2 | Redis keys expired per second | `sum(rate(redis_expired_keys_total[w]))` | when and how fast Redis removes them |
| 2.3 | k6 latency p50/p99 by step | `histogram_quantile(0.5, sum by (step)(rate(k6_http_req_duration_seconds[w])))` and 0.99 | client cost of a stopped copy vs an accepted one |
| 2.4 | Redis op latency p99 | `histogram_quantile(0.99, sum by (op,le)(rate(ep_idem_redis_latency_seconds_bucket[w])))` | cost of the idempotency check |
| 2.5 | Sink rows inserted vs attempted | `sum(rate(ep_sink_rows_inserted_total[w]))`, same for `_attempted_` | sink work spent on late copies |
| 2.6 | Sink DB write p99 | `histogram_quantile(0.99, sum by (le)(rate(ep_consumer_db_write_seconds_bucket[w])))` | cost of a chunk of duplicates vs new rows |
| 3.1 | CPU busy per pinned group | `1 - avg(rate(node_cpu_seconds_total{mode="idle",cpu=~"$cpu_<group>"}[w]))` | api, sinks, brokers, infra |
| 3.2 | Redis memory used | `redis_memory_used_bytes` | memory of the dedup keys over the window |
| 3.3 | Postgres commits/s | `sum(rate(pg_stat_database_xact_commit[w]))` | chunk transactions |
| 3.4 | Event-loop lag p99 | `max by (job)(nodejs_eventloop_lag_p99_seconds)` | API and sinks |
| 4.1 | k6 sent vs replayed header | `sum by (step)(rate(k6_c4_sent_total[w]))`, `k6_c4_replayed_total` | every pass sent all events; client view of stopped copies |
| 4.2 | k6 dropped iterations | `sum by (testid)(increase(k6_dropped_iterations_total[w]))` | must be 0 |
| 4.3 | k6 responses by class | `rate(k6_resp_202_total[w])`, `_503_`, `_other_` | all 202 |
| 4.4 | k6 CPU busy | node CPU on `$cpu_k6` | generator headroom, under 70 % |
| 4.5 | Redis idempotency errors and evictions | `sum(increase(ep_idem_redis_errors_total[w]))`, `sum(increase(redis_evicted_keys_total[w]))` | must be 0 |
| 4.6 | Conflicting duplicates (stat) | `sum(increase(ep_sink_conflicting_duplicates_total[$__range]))` | must be 0 |

Verify in Grafana Explore after a run:

```promql
count by (step) (k6_c4_sent_total)
sum by (result) (ep_idem_requests_total{job="eventpulse-nodejs"})
```

## 5. Run it

```bash
cd loadtests/k6/stage-3/C4
DRY_RUN=1 ./run.sh                                                                  # (a) print the plan, run nothing
N_EVENTS=5000 RATE=500 IDEM_TTL_S=90 REPEATS=1 RESULTS_NAME=c4-trial ./run.sh       # (b) small trial, about 4 min (never quote its numbers)
./run.sh                                                                            # (c) the full experiment, about 31 min
STEPS="first wait-expiry replay-expired" REPEATS=1 RESULTS_NAME=c4-expired-only ./run.sh   # (d) only some steps (must start with first)
```

A single k6 pass by hand through the shared runner, when an ingest-api (started with `IDEM_TTL_S=300`) and sinks are already running on a topic I created. The RUN_ID and BASE_MS must be the same for every pass that should replay:

```bash
cd loadtests/k6
RESULTS_NAME=c4-manual LABEL=c4-manual-p1 SCRIPT=stage-3/C4/script.js RUN_ID=c4f00001 BASE_MS=$(date +%s000) \
  STEP=first N_EVENTS=100000 RATE=1000 DURATION=102s API_KEY=c4key ROUTE=/healthz K6_CPUS=4,10 ./runner.sh
```

To watch during a run, in another terminal:

```bash
watch -n2 'curl -s localhost:8000/metrics | grep "^ep_idem_requests_total"'
watch -n2 'docker exec ep-redis redis-cli info keyspace; docker exec ep-redis redis-cli info stats | grep expired_keys'
watch -n2 'for p in 8001 8002 8003; do curl -s localhost:$p/metrics | grep "^ep_sink_duplicates_total"; done'
```

Results: `results/<RESULTS_NAME>/` inside this folder: `steps.tsv`, `summary.tsv`, `runs.tsv` (testid, step, start and end epoch, status), `env.txt`, `captures/`, and the k6 lap JSONs under `<timestamp>/`.

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc.
- Kafka topics: creates `c4-events-r<n>` (deletes it first if it exists) and deletes it at the end of the repeat. The consumer groups `c4-r<n>-<epoch>` stay registered in Kafka (empty) after the run.
- Postgres: adds up to 100,000 rows per repeat to `events` (tenant `c4-t1`) and rows to `sink_offsets` for its groups. Nothing is deleted.
- Redis: adds one idempotency key per event and pass that is accepted as new (up to 200,000 per repeat). They expire after 300 s. Reads only otherwise (`SCAN`, `INFO`, `CONFIG GET`); no `FLUSHDB`, no `CONFIG SET`.
- Processes: starts the ingest-api and 3 consumer-sinks and stops them (SIGTERM, then SIGKILL after 10 s for the sinks) at the end of each repeat and on exit.
- Container cpusets: `docker update --cpuset-cpus` on the brokers, Postgres, Redis and the monitoring containers. They are put back in the EXIT trap (also on Ctrl+C). `KEEP_PINNING=1` leaves them pinned.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-3/C4 - Dedup window expiry.json`](../../../../infra/observability/dashboards/stage-3/C4%20-%20Dedup%20window%20expiry.json) (spec: `dashboard.spec.json` in this folder, built with the skill's `gen_dashboard.py`). Import: Grafana, Dashboards, New, Import, upload the JSON, pick the Prometheus datasource.

Zoom to one repeat with the epochs in `runs.tsv`. Read the rows in order: row 1 (which layer stopped each copy, and did storage change), row 2 (the keys running out and what a late copy cost on its way), row 3 (where the CPU and memory went), row 4 (is the run valid: sent = 100,000 per pass, dropped iterations 0, all 202, Redis errors and evictions 0, conflicts 0).
