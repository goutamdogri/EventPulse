# C12 Poison inside a batch

Why this experiment and what I expect: see notebook/stage-3/experiments/C12/Explanation.md

## 1. Run the server

`run.sh` starts the two processes it needs itself, once per trial and never at the same time (the API while k6 fills the backlog, then the sink to drain it). The only things I start by hand are the stack and the builds:

- Docker stack up (`docker compose -f infra/compose/docker-compose.yml -f infra/compose/docker-compose.kafka.yml up -d`): 3 Kafka brokers (`ep-kafka1..3`), the schema registry on :8081, Postgres (`ep-postgres`), Prometheus, Grafana, node_exporter, kafka-exporter, postgres-exporter. Redis and toxiproxy are not used.
- Migrations applied (`events.stored_at`, `dlq_meta`). The preflight checks both.
- Nothing listening on :8000 (ingest-api) or :8001 (consumer-sink). Both ports are already scraped by Prometheus.
- Built: `pnpm --filter @eventpulse/ingest-api build` and `pnpm --filter @eventpulse/consumer-sink build` (it builds the packages it needs first). The preflight refuses a sink `dist` without `SINK_ISOLATION` and `ep_sink_isolation_seconds` (both added by C12).
- `services/ingest-api/.env` and `services/consumer-sink/.env` exist (`DATABASE_URL` for the sink). `run.sh` passes everything else on the command line and unsets the same names from my shell first, because variables already set win over `--env-file`.
- What `run.sh` starts per trial, each with `node --env-file=.env dist/main.js` under `taskset`:
  - ingest-api (cpus 0,6), only during the produce phase: `KAFKA_TOPIC=<trial topic>`, one API key `c12key` for the trial's tenant `c12-<run id>`, acks=all, idempotent producer, `IDEM_ENABLED=false`.
  - ONE consumer-sink (cpus 1,7, :8001), only during the drain phase: `SINK_ROLE=main`, group `c12-<run id>`, `CONSUMER_MAX_BATCH_SIZE=500`, `SINK_MAX_ROWS=500`, 1 partition at a time, `PG_POOL_MAX=4`, DLQ on (`SINK_DLQ_TOPIC=<T>-dlq`), retry tiers on (so a PERMANENT_DB row goes straight to the DLQ instead of being retried in-process with sleeps), `DEBUG_FAULTS=true`. Per case it also gets `FAULT_ERRORS`, `SINK_ISOLATION` and `SINK_DLQ_ENABLED` (table below).
- Pinning (CPU ids): ingest-api 0,6 | consumer-sink 1,7 | Kafka brokers 2,8,3,9 | k6 4,10 | Prometheus, Grafana, exporters, schema registry and Postgres 5,11. The container cpusets are moved with `docker update` and put back when the script ends.

## 2. Run configuration

Every trial has two phases on a fresh topic with **1 partition** (so a chunk is 500 consecutive offsets and the poison spacing is kept):

1. **produce**: the sink is not running. k6 sends 25,000 events at 500 events/s (55 s with the tail). Event i has `event_id = <RUN_ID>-0000-4000-8000-<i in 12 hex>` and payload `{"n": i, "kind": ...}`. Every M-th event (`i % M = M - 1`) has `kind = "c12poison"`.
2. **drain**: the API stops, the sink starts and reads the 25,000 records as 50 chunks of 500. `FAULT_ERRORS=consumer:before-insert=22P05x*:marker=c12poison` makes every write of a chunk that holds a marked row throw `22P05` (PERMANENT_DB). The drain ends when the sink has consumed every record (read from `/metrics` every 0.2 s), or after `HOLD_S` for naive.

| Case | Sink started with | Marked | What it tests |
|---|---|---|---|
| `clean` | no fault, `SINK_ISOLATION=bisect` | none | the base line: one transaction per chunk |
| `naive-500` | `SINK_DLQ_ENABLED=false` + the fault | 1 in 500 (50) | the Stage 2 behaviour: the chunk throws, the client reads the batch again, forever |
| `bisect-500`, `bisect-50`, `bisect-10` | `SINK_ISOLATION=bisect` + the fault | 1 in 500 / 50 / 10 (50 / 500 / 2,500) | split in halves until the bad rows are alone |
| `per-row-500`, `per-row-50`, `per-row-10` | `SINK_ISOLATION=per-row` + the fault | the same | one transaction per row of a failed chunk |

3 repeats x 8 cases = 24 trials, the case order reversed in even repeats. About 57 min (`DRY_RUN=1` prints it).

| Variable | Default | Meaning |
|---|---|---|
| `CASES` | `clean naive-500 bisect-500 per-row-500 bisect-50 per-row-50 bisect-10 per-row-10` | cases to run (`clean`, `naive-M`, `bisect-M`, `per-row-M`, M >= 2) |
| `REPEATS` | `3` | repeats of every case |
| `N_EVENTS` | `25000` | events per trial (50 chunks of 500) |
| `RATE` | `500` | events/s in the produce phase |
| `CHUNK` | `500` | `CONSUMER_MAX_BATCH_SIZE` and `SINK_MAX_ROWS` |
| `HOLD_S` | `60` | seconds the naive sink is watched before it is stopped |
| `DRAIN_TIMEOUT_S` | `300` | longest wait for the drain |
| `GAP_S` | `10` | quiet seconds after each trial |
| `KEEP_DATA` | `0` | `1` keeps the trial's `events` and `dlq_meta` rows |
| `RESULTS_NAME` | `c12-poison-batch` | results folder |
| `DRY_RUN` | `0` | `1` prints the plan and runs nothing |

Files written:

- `trials.tsv`: one line per trial. Columns: testid, case, strategy, mark_every, repeat, start/end epoch of the drain, status (`ok`, `STUCK` = naive did not get through, the expected naive result, `DRAINED`, `K6_FAILED`, `SHORT_BACKLOG`, `DRAIN_TIMEOUT`, `SQL_FAILED`); `n_events`, `produced` (Kafka end offset), k6 `sent`, `accepted`, `dropped`; the audit (`sql/audit.sql`): `rows`, `healthy_rows`, `marked_rows`, `stored_twice`, `missing_healthy`, `missing_marked`, `extra`; `drain_s` (sink ready -> everything consumed), `watched_s`, `max_lag`, `kafka_dlq`, `dlq_meta_rows`; the sink's counters `tx_ok`, `tx_err` (write transactions), `tx_ok_rows`, `tx_err_rows` (rows inside them), `consumed`, `rows_inserted`, `duplicates`, `dlq_published`, `chunkfail_poison` (naive re-reads), `chunkfail_all`, `isolations`, `isolation_tx`, `isolation_good`, `isolation_bad`; derived: `tx_per_1k_rows`, `wasted_rows_per_row` (`tx_err_rows / rows`), `rows_per_s` (consumed / drain_s), `tx_per_isolation`, `isolation_s_avg`, `tx_per_bad_row`.
- `summary.tsv`: one line per trial from the shared `analyze.py` (the produce phase's API latency and response classes, the row audit `--rows` = rows stored, plus `drain_s`, `tx`, `failed_tx_rows`, `isolations`, `tx_per_isolation`, `dlq`).
- `captures/<testid>.api.out`, `.sink.out` (the sink log, with the `SINK_ISOLATION` and fault warnings), `.k6.out`, `.lag` (every second: epoch, lag, consumed, failed transactions).

## 3. Instrumentation needed

- prom-client defaults used: `nodejs_eventloop_lag_p99_seconds`, `process_start_time_seconds` (ingest-api and consumer-sink).
- Custom server metrics used (consumer-sink, job `eventpulse-consumer-sink`): `ep_sink_rows_inserted_total`, `ep_sink_write_attempts_total{consumer,result}`, `ep_sink_write_attempt_rows_total{consumer,result}`, `ep_consumer_lag`, `ep_dlq_published_total{error_class}`, `ep_consumer_chunk_failures_total{reason}`, `ep_consumer_db_write_seconds_bucket`, `ep_consumer_batch_processing_seconds_bucket`, `ep_consumer_batch_size_messages_bucket{kind}`, `ep_pg_pool_connect_wait_seconds_bucket`, `ep_consumer_messages_consumed_total`. `run.sh` also reads `ep_consumer_rebalances_total` (readiness), `ep_sink_duplicates_total` from `/metrics`.
  - ADDED BY C12: the knob `SINK_ISOLATION=bisect|per-row` (default `bisect`, the old behaviour) in `services/consumer-sink/src/config.ts`, passed as `isolation` to `handleBatch` (`src/consumer/sink-consumer.ts`); `per-row` lives in `split()` in `src/consumer/batch-handler.ts`.
  - ADDED BY C12: `ep_sink_isolation_seconds{strategy}` (histogram, 5 ms .. 30 s: first failed write of a chunk -> every row written or set aside), `ep_sink_isolation_writes{strategy}` (histogram, 1 .. 2048: write transactions one isolation took, the failed whole-chunk write included), `ep_sink_isolation_rows_total{strategy,result}` (counter, result = good | bad). `observeIsolation()` in `src/observability/sink-stats.ts`, called once per isolation from `writeIsolating()` in `src/consumer/batch-handler.ts`. Unit tests in `src/consumer/batch-handler.spec.ts`, `src/observability/metrics.spec.ts`, `src/config.spec.ts`; listed in `services/consumer-sink/README.md` and `.env.example`.
- k6 metrics used (exist in Prometheus only after a k6 run): `k6_dropped_iterations_total`, `k6_resp_503_total`, `k6_resp_other_total`, ADDED BY C12 in `script.js`: `k6_c12_sent_total` (tag `kind` = healthy / marked) and `k6_c12_attempts_total`.
- node_exporter metrics used: `node_cpu_seconds_total`.
- Used and not changed: `FAULT_ERRORS` with `:marker=` (`packages/fault-injector`), `SINK_DLQ_ENABLED=false` (the Stage 2 blocking behaviour).

## 4. Grafana panels

`[w]` = `$__rate_interval`. Job filters are left out (`eventpulse-consumer-sink` on the sink metrics, `node` on CPU).

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | Rows stored per second | `sum(rate(ep_sink_rows_inserted_total[w]))` | drain speed per case |
| 1.2 | Write transactions, ok vs failed | `sum by (result)(rate(ep_sink_write_attempts_total{consumer="main"}[w]))` | database work, failed included |
| 1.3 | Rows inside failed transactions vs rows stored | `sum(rate(ep_sink_write_attempt_rows_total{consumer="main",result="error"}[w]))`, rows stored | work thrown away |
| 1.4 | Consumer lag | `sum(ep_consumer_lag)` | the backlog falling to 0 (flat in naive) |
| 1.5 | Dead letters per second | `sum by (error_class)(rate(ep_dlq_published_total[w]))` | bad rows set aside |
| 1.6 | Chunks that failed and were read again | `sum by (reason)(rate(ep_consumer_chunk_failures_total[w]))` | the naive loop (`poison_blocked`) |
| 2.1 | Time to isolate one chunk p50 / p99 | `histogram_quantile(0.5 / 0.99, sum by (le, strategy)(rate(ep_sink_isolation_seconds_bucket[w])))` | isolation latency per strategy |
| 2.2 | Write transactions per isolation | `sum by (strategy)(rate(ep_sink_isolation_writes_sum[w])) / sum by (strategy)(rate(ep_sink_isolation_writes_count[w]))` | the cost of finding the bad rows |
| 2.3 | Isolations per second | `sum by (strategy)(rate(ep_sink_isolation_seconds_count[w]))` | poisoned chunks handled per second |
| 2.4 | Rows of isolated chunks: good vs bad | `sum by (strategy, result)(rate(ep_sink_isolation_rows_total[w]))` | what isolation saves |
| 2.5 | One write transaction p50 / p99 | `histogram_quantile(..., ep_consumer_db_write_seconds_bucket)` | fixed cost of a transaction |
| 2.6 | Whole chunk processing p50 / p99 | `histogram_quantile(..., ep_consumer_batch_processing_seconds_bucket)` | time per chunk |
| 2.7 | Chunk size p50 | `histogram_quantile(0.5, ... ep_consumer_batch_size_messages_bucket{kind="chunk"})` | chunks really are 500 |
| 2.8 | Pool wait p99 | `histogram_quantile(0.99, ... ep_pg_pool_connect_wait_seconds_bucket)` | pool contention |
| 3.1 | CPU busy per pinned group | `1 - avg(rate(node_cpu_seconds_total{mode="idle",cpu=~"$cpu_<group>"}[w]))` | api, sink, brokers, k6, infra |
| 3.2 | Event-loop lag p99 | `max by (job)(nodejs_eventloop_lag_p99_seconds)` | ingest-api and sink |
| 3.3 | Messages handed to the sink per second | `sum(rate(ep_consumer_messages_consumed_total[w]))` | real progress |
| 4.1 | k6 dropped iterations | `sum by (testid)(increase(k6_dropped_iterations_total[w]))` | must be 0 |
| 4.2 | Events the client gave up on (stat) | `sum(increase(k6_resp_503_total[$__range]))`, `..._other_...` | must be 0 |
| 4.3 | Events sent by kind | `sum by (kind)(rate(k6_c12_sent_total[w]))` | marked = 1, 10 or 50 per second |
| 4.4 | Process uptime | `time() - process_start_time_seconds` | no restart inside a drain |
| 4.5 | k6 CPU busy | node CPU on `$cpu_k6` | under 70 % |

Verify in Grafana Explore after a run:

```promql
sum by (strategy) (ep_sink_isolation_writes_count)
count by (kind) (k6_c12_sent_total)
```

## 5. Run it

```bash
cd loadtests/k6/stage-3/C12
DRY_RUN=1 ./run.sh                                                   # (a) print the plan, run nothing
CASES=bisect-500 REPEATS=1 RESULTS_NAME=c12-trial ./run.sh            # (b) one trial, about 2 min (never quote it)
CASES=naive-500 REPEATS=1 RESULTS_NAME=c12-trial ./run.sh             # (b) the naive loop once, about 3 min (never quote it)
./run.sh                                                             # (c) the full experiment, about 57 min
CASES="bisect-5 per-row-5 bisect-2 per-row-2" RESULTS_NAME=c12-dense ./run.sh   # (e) denser poison, past the crossover
```

(d) One case by hand: create a topic with 1 partition, start an ingest-api on :8000 (`KAFKA_TOPIC=<topic>`, `API_KEYS=c12key:c12-manual`, `IDEM_ENABLED=false`), fill the backlog, stop the API, then start a sink on :8001 with `CONSUMER_TOPIC=<topic>`, `SINK_ISOLATION=per-row`, `DEBUG_FAULTS=true`, `FAULT_ERRORS=consumer:before-insert=22P05x*:marker=c12poison`:

```bash
cd loadtests/k6
RESULTS_NAME=c12-manual LABEL=c12-manual-1 SCRIPT=stage-3/C12/script.js RUN_ID=c1000aaa N_EVENTS=25000 RATE=500 DURATION=55s \
  MARK=c12poison MARK_EVERY=500 CASE=manual STRATEGY=manual API_KEY=c12key BASE_URL=http://localhost:8000 ROUTE=/healthz K6_CPUS=4,10 ./runner.sh
```

To watch during a drain, in another terminal:

```bash
watch -n1 'curl -s localhost:8001/metrics | grep -E "^ep_sink_isolation_(writes|seconds)_(sum|count)|^ep_sink_write_attempts_total"'
```

Results: `results/<RESULTS_NAME>/` inside this folder: `trials.tsv`, `summary.tsv`, `runs.tsv` (testid, phase, start and end epoch, status; a `<testid>-produce` row for the produce phase and a `<testid>` row for the drain), `env.txt`, `captures/`, and the k6 lap JSONs under `<timestamp>/`.

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc, no toxiproxy. No process is killed on purpose (the naive sink is stopped with SIGTERM after `HOLD_S`, like every other sink).
- Processes: per trial one ingest-api and one consumer-sink, one after the other, stopped (SIGTERM, then SIGKILL after 10 s) when their phase ends and in the EXIT trap, which also stops the k6 process it started.
- Postgres: per trial the events of tenant `c12-<run id>` (up to 25,000 rows), their `dlq_meta` rows and the `sink_offsets` row of the trial's group. The `events` and `dlq_meta` rows are deleted at the end of the trial and in the EXIT trap (`KEEP_DATA=1` keeps them); the `sink_offsets` row stays.
- Kafka topics: creates `c12-<run id>`, `c12-<run id>-retry-1..3` and `c12-<run id>-dlq` (1 partition, RF 3; deletes each first if it exists) and deletes them after the trial. The consumer group `c12-<run id>` stays registered (empty).
- Container cpusets: `docker update --cpuset-cpus` on the brokers, Postgres and the monitoring containers; put back in the EXIT trap. `KEEP_PINNING=1` leaves them pinned.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-3/C12 - Poison inside a batch.json`](../../../../infra/observability/dashboards/stage-3/C12%20-%20Poison%20inside%20a%20batch.json) (spec: `dashboard.spec.json` in this folder, built with the skill's `gen_dashboard.py`). Import: Grafana, Dashboards, New, Import, upload the JSON, pick the Prometheus datasource.

Zoom to one drain with the epochs in `runs.tsv` (the `<testid>` rows, not `-produce`). Row 1 first: how fast rows are stored (1.1) and the lag slope (1.4), then how many transactions it took and how many rows were thrown away (1.2, 1.3). Row 2 explains the difference between bisect and per-row: transactions per isolation (2.2) against the fixed cost of one transaction (2.5), and the time to isolate (2.1). Compare the same density across strategies, then the same strategy across densities. Row 3 says where the work landed (sink or Postgres on infra), row 4 whether the trial is valid. The exact counts are in `trials.tsv`, not in Grafana.
