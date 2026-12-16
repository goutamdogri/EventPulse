# C14 The correctness tax

Why this experiment and what I expect: see notebook/stage-3/experiments/C14/Explanation.md

## 1. Run the server

`run.sh` starts and stops every Node process itself: the ingest-api, the 3 consumer-sinks, the admin-api and the outbox-relay. The only things I do by hand first are the stack, the schemas and the builds:

- Docker stack up (`docker compose -f infra/compose/docker-compose.yml -f infra/compose/docker-compose.kafka.yml up -d`): 3 Kafka brokers, schema registry, Postgres (`ep-postgres`, reached directly on :5434), Redis (`ep-redis`), Prometheus, Grafana and the exporters.
- Schemas registered: `make schemas` (needs `events.raw-value` and `config.changed-value`).
- Migrations applied in the normal `eventpulse` database: `pnpm --filter @eventpulse/consumer-sink migrate:up`. The script copies that schema (no rows) into its own database.
- Built:

```bash
pnpm --filter @eventpulse/ingest-api build
pnpm --filter @eventpulse/consumer-sink build
pnpm --filter @eventpulse/admin-api build
pnpm --filter @eventpulse/outbox-relay build
```

- Nothing listening on :8000 to :8003, :8020, :8021, and Redis database 14 empty. The preflight stops with a message otherwise.

CPU pinning (12 logical CPUs, SMT pairs 0/6 1/7 2/8 3/9 4/10 5/11):

| Part | App | Brokers | k6 | Postgres | Redis + monitoring |
|---|---|---|---|---|---|
| A `api` | ingest-api 0,6 | 1,7,2,8 | 3,9,4,10 | 5,11 | 5,11 |
| B `sink` | sinks 0, 6 and 3 (one each) | 1,7,2,8 | idle while draining (prefill: 3,9) | 4,10 | 5,11 |
| C `outbox` | admin-api 0,6, relay 1,7,2,8 | 1,7,2,8 | 3,9 | 4,10 | 5,11 |

Part A is the same plan as K1, so its `all_off` arm can be read next to K1.

## 2. Run configuration

The variable is which correctness mechanism is switched on. Every mechanism is measured in the process where it runs.

| Part | Arm | What is different |
|---|---|---|
| A: ingest-api step test | `all_on` | `IDEM_ENABLED=true`, `SERIALIZATION=avro` (the normal server) |
| | `no_redis` | `IDEM_ENABLED=false`, `SERIALIZATION=avro` |
| | `no_avro` | `IDEM_ENABLED=true`, `SERIALIZATION=json` |
| | `all_off` | `IDEM_ENABLED=false`, `SERIALIZATION=json` (the K1 setup) |
| B: consumer-sink drain | `avro_key` | Avro topic, `events` with primary key `(tenant_id, event_id)` (the normal sink) |
| | `avro_nokey` | the same topic, `SINK_DEDUP=false` into a copy of `events` with no primary key (same columns, same secondary index) |
| | `json_key` | JSON topic, `events` with the primary key |
| C: admin-api config PUTs | `no_outbox` | `OUTBOX_ENQUEUE_ENABLED=false` |
| | `outbox` | outbox row + NOTIFY in the same transaction, no relay running |
| | `outbox_relay` | the same, with the outbox-relay publishing to Kafka at the same time |

- **Part A**: 7 rates (2000 to 8000 req/s in steps of 1000) x 4 arms x 3 repeats = 84 runs. Each run: fresh topic, fresh API process, Redis database 14 flushed, 15 s warm-up that is not measured, 45 s measured. About 120 min.
- **Part B**: the Avro topic and the JSON topic are filled once with 1,000,000 events each, through the API. The Avro prefill runs with Redis on, and Redis memory is read before and after it. Then 3 arms x 3 repeats = 9 drains, each with empty tables, a `CHECKPOINT` and a new consumer group. About 25 to 35 min.
- **Part C**: 3 arms x 3 repeats x 2 passes (300 PUT/s open model for 60 s, then 50 clients back to back for 60 s) = 18 passes, 1000 tenants. About 25 min.
- Arm order rotates: by repeat and rate in part A, by repeat in B and C. No probe runs. About 3 hours in total.

| Variable | Default | Meaning |
|---|---|---|
| `RESULTS_NAME` | `c14-correctness-tax` | results folder (the script refuses to append to a finished part) |
| `REPEATS` | `3` | repeats of every cell |
| `RATES` | `2000 3000 ... 8000` | part A offered rates |
| `DURATION_S` / `WARMUP_S` | `45` / `15` | part A measured and warm-up seconds |
| `ARMS_API` / `ARMS_SINK` / `ARMS_OUTBOX` | all arms above | arms to run |
| `KNEE_P99_MS` / `KNEE_ERR_PCT` | `500` / `0.1` | limits a run must stay under to count towards the knee |
| `N_DRAIN` | `1000000` | records per prefilled topic |
| `BATCH` | `500` | rows per sink transaction |
| `DRAIN_TIMEOUT_S` / `STALL_S` | `900` / `120` | when a drain is given up |
| `OUTBOX_RATE` / `OUTBOX_VUS` / `OUTBOX_DURATION_S` | `300` / `50` / `60` | part C passes |
| `GAP_S` | `5` | quiet seconds between runs |
| `KEEP_DB` | `0` | `1` keeps the database `eventpulse_c14` after the run |
| `KEEP_PINNING` | `0` | `1` leaves the container cpusets changed |
| `DRY_RUN` | `0` | `1` prints the plan and runs nothing |

Files written in `results/<RESULTS_NAME>/`:

- `summary.tsv`: part A, one row per run from the shared `analyze.py`. `audit` compares the records added to the topic with the 202s. Extra columns: `repeat`, `k6_cpu_pct`, `api_cpu_pct`, `idem_new` (keys the API created, 0 in the no-Redis arms), `registry_reqs` (registry requests of that API process).
- `knee.tsv`: part A, one row per arm. `knee_rps` = highest rate where at least 2 of 3 runs have accepted >= 95 % of offered, p99 < 500 ms and errors < 0.1 %. `plateau_rps` = best accepted req/s of each repeat, median of the repeats. Last column: the lowest rate at which k6's CPUs were over 70 %.
- `drain.tsv`: part B, one row per drain: records, rows stored, seconds, `rows_per_s` (from the first insert seen to the last), duplicates, registry requests of the 3 sinks, `pkey_bytes`, `table_bytes`.
- `redis-memory.tsv`: part B, keys and bytes per key from the Avro prefill.
- `prefill.tsv`: part B, the two prefills (bookkeeping, not a result).
- `outbox.tsv`: part C, one row per pass, with `outbox_rows` and `unpublished_at_end`.
- `runs.tsv` (start and end epoch of every run), `env.txt`, `captures/` (stdout of the services), and the k6 lap JSONs in timestamp folders.

## 3. Instrumentation needed

No metric was added for C14. One switch was added to the code:

- `OUTBOX_ENQUEUE_ENABLED` (default `true`; `false` needs `DEBUG_FAULTS=true`), ADDED BY C14 in `services/admin-api/src/config.ts` and `services/admin-api/src/tenant-config/tenant-config.service.ts`, tested in `outbox-switch.spec.ts`. With `false` a config PUT writes no outbox row and sends no NOTIFY.

Metrics used:

- prom-client defaults: `nodejs_eventloop_lag_p99_seconds`, `nodejs_heap_size_used_bytes`.
- Custom server metrics:
  - ingest-api: `ep_idem_requests_total{result}`, `http_request_duration_seconds_bucket{route}`, `ep_schema_registry_requests_total`.
  - consumer-sink: `ep_sink_rows_inserted_total`, `ep_sink_duplicates_total`, `ep_consumer_db_write_seconds_bucket`, `ep_consumer_lag`, `ep_schema_registry_requests_total`.
  - admin-api: `ep_admin_config_put_seconds_bucket`, `ep_outbox_enqueued_total`.
  - outbox-relay: `ep_outbox_unpublished`.
- k6: `k6_http_req_duration_seconds` (native histogram), `k6_resp_202_total`, `k6_resp_200_total`, `k6_resp_503_total`, `k6_resp_other_total`, `k6_dropped_iterations_total`.
- Exporters: `redis_memory_used_bytes` (job `redis`), `pg_stat_database_xact_commit` (job `postgres`).
- node_exporter: `node_cpu_seconds_total`.

## 4. Grafana panels

`[w]` = `$__rate_interval`. Job filters are left out.

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | Part A accepted req/s by arm | `sum by (variant)(rate(k6_resp_202_total[w]))` | where each arm stops following the offered rate |
| 1.2 | Part A client p99 by arm | `histogram_quantile(0.99, sum by (variant)(rate(k6_http_req_duration_seconds[w])))` | latency against the 500 ms knee limit |
| 1.3 | Part B sink rows/s | `sum(rate(ep_sink_rows_inserted_total[w]))` | drain rate, one hump per drain |
| 1.4 | Part C PUTs/s | `sum by (variant, pass)(rate(k6_resp_200_total[w]))` | PUT rate by arm and pass |
| 2.1 | Idempotency decisions | `sum by (result)(rate(ep_idem_requests_total[w]))` | Redis really on or off |
| 2.2 | Server p99 of POST /v1/events | `histogram_quantile(0.99, sum by (le)(rate(http_request_duration_seconds_bucket{route="/v1/events"}[w])))` | the server's own latency |
| 2.3 | Redis memory | `max(redis_memory_used_bytes)` | growth per million keys |
| 2.4 | Sink chunk write p99 | `histogram_quantile(0.99, sum by (le)(rate(ep_consumer_db_write_seconds_bucket[w])))` | what the key adds to a transaction |
| 2.5 | admin-api PUT p50/p99 | `histogram_quantile(q, sum by (le)(rate(ep_admin_config_put_seconds_bucket[w])))` | what the outbox adds to a PUT |
| 2.6 | Outbox enqueued and backlog | `sum(rate(ep_outbox_enqueued_total[w]))`, `max(ep_outbox_unpublished)` | outbox on or off, relay keeping up |
| 3.1 | CPU busy per pinned group | `1 - avg(rate(node_cpu_seconds_total{mode="idle",cpu=~"$cpu_<group>"}[w]))` | which group is full |
| 3.2 | Event-loop lag p99 | `max by (job)(nodejs_eventloop_lag_p99_seconds)` | main thread saturation |
| 3.3 | Postgres commits/s | `sum(rate(pg_stat_database_xact_commit[w]))` | transactions of parts B and C |
| 3.4 | Heap used | `max by (job)(nodejs_heap_size_used_bytes)` | requests piling up |
| 4.1 | k6 dropped iterations | `sum by (variant)(increase(k6_dropped_iterations_total[w]))` | 0 below the knee |
| 4.2 | k6 CPU busy (part A) | node CPU on `$cpu_k6` | generator headroom, under 70 % |
| 4.3 | Non-success responses | `sum by (variant)(rate(k6_resp_503_total[w]))`, same for `_other_` | shedding, errors, timeouts |
| 4.4 | Schema registry requests | `sum by (job, op)(ep_schema_registry_requests_total)` | per process, not per event |
| 4.5 | Sink lag | `sum(ep_consumer_lag)` | every drain reaches 0 |
| 4.6 | Sink duplicates | `sum(increase(ep_sink_duplicates_total[w]))` | 0 |

Verify in Grafana Explore after a run:

```promql
count by (variant) (k6_resp_202_total{variant=~"all_on|no_redis|no_avro|all_off"})
count by (variant, pass) (k6_resp_200_total)
```

## 5. Run it

```bash
cd loadtests/k6/stage-3/C14
```

(a) print the plan, run nothing:

```bash
DRY_RUN=1 ./run.sh
```

(b) small trial of all three parts (never quote its numbers):

```bash
RATES=2000 REPEATS=1 DURATION_S=15 N_DRAIN=100000 OUTBOX_DURATION_S=15 RESULTS_NAME=c14-trial ./run.sh
```

(c) the full experiment, about 3 hours:

```bash
./run.sh
```

(d) one part at a time, into the same results folder:

```bash
./run.sh api
```

```bash
./run.sh sink
```

```bash
./run.sh outbox
```

(e) a single k6 pass by hand through the shared runner, when an ingest-api with `API_KEYS=c14key:c14-t1` is already running:

```bash
cd loadtests/k6
RESULTS_NAME=c14-manual LABEL=c14-manual SCRIPT=stage-3/C14/script.js VARIANT=manual RATE=3000 DURATION=45s \
  API_KEY=c14key ROUTE=/healthz K6_CPUS=3,9,4,10 ./runner.sh
```

To watch during a run, in another terminal:

```bash
tail -f loadtests/k6/stage-3/C14/results/c14-correctness-tax/runs.tsv
```

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc.
- **Postgres**: drops and creates the database `eventpulse_c14`, copies the schema of `eventpulse` into it, truncates tables and runs `CHECKPOINT` between runs, and drops the database at the end (`KEEP_DB=1` keeps it). It does not write to `eventpulse`.
- **Redis**: runs `FLUSHDB` on database 14 only, between runs and at the end. It refuses to start if database 14 is not empty. Database 0 is not touched.
- **Kafka**: deletes and recreates the topics `c14-api`, `c14-drain-avro`, `c14-drain-json`, `c14-config`, and deletes them at the end. The `c14-drain-*` consumer groups stay registered (empty). The two prefilled topics need about 3 GB of disk with replication while part B runs.
- **Processes**: starts node processes on :8000, :8001 to :8003, :8020 and :8021 and stops those pids (SIGTERM, then SIGKILL after 10 s).
- **Container cpusets**: `docker update --cpuset-cpus` on the brokers, Postgres, Redis and the monitoring containers, put back in the EXIT trap (also on Ctrl+C) unless `KEEP_PINNING=1`.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-3/C14 - The correctness tax.json`](../../../../infra/observability/dashboards/stage-3/C14%20-%20The%20correctness%20tax.json) (spec: `dashboard.spec.json` in this folder). Import: Grafana, Dashboards, New, Import, upload the JSON, pick the Prometheus datasource.

Zoom to one part or one run with the epochs in `runs.tsv`. Read row 4 first for part A (is the step valid: k6 CPU under 70 %, no drops below the knee), then row 1 (the cost), row 2 (where it comes from), row 3 (which CPU filled up). Knee, plateau, index size and bytes per key are not in Grafana: they are in `knee.tsv`, `drain.tsv` and `redis-memory.tsv`.
