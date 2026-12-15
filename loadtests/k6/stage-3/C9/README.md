# C9 Retry storm and misclassification

Why this experiment and what I expect: see notebook/stage-3/experiments/C9/Explanation.md

## 1. Run the server

`run.sh` starts the two processes it needs itself, once per trial. The only things I start by hand are the stack and the builds:

- Docker stack up (`docker compose -f infra/compose/docker-compose.yml -f infra/compose/docker-compose.kafka.yml up -d`): 3 Kafka brokers (`ep-kafka1..3`), the schema registry on :8081, Postgres (`ep-postgres`), Prometheus, Grafana, node_exporter, kafka-exporter, postgres-exporter. Redis and toxiproxy are not used.
- Migrations applied (`events.stored_at`, `dlq_meta`). The preflight checks both.
- Nothing listening on :8000 (ingest-api) or :8001 (consumer-sink). Both ports are already scraped by Prometheus.
- Built: `pnpm --filter @eventpulse/ingest-api build` and `pnpm --filter @eventpulse/consumer-sink build` (it builds `packages/retry` and `packages/fault-injector` first). The preflight refuses a sink `dist` without `ep_sink_write_attempts_total` (the C9 counter) and a `packages/retry/dist` without `CLASSIFIER_OVERRIDE`.
- `services/ingest-api/.env` and `services/consumer-sink/.env` exist (`DATABASE_URL` for the sink; the replay tool reads the same file). `run.sh` passes everything else on the command line and unsets the same names from my shell first, because variables already set win over `--env-file`.
- What `run.sh` starts per trial, each with `node --env-file=.env dist/main.js` under `taskset`:
  - ingest-api (cpus 0,6): `KAFKA_TOPIC=<trial topic>`, one API key `c9key` for the trial's tenant `c9-<run id>`, acks=all, idempotent producer, key = event_id, `IDEM_ENABLED=false`.
  - ONE consumer-sink (cpus 1,7, :8001) with `SINK_ROLE=both`: the main consumer (group `c9-<run id>`) and the retry-tier consumer (group `c9-<run id>-retry`) in the same process. `RETRY_TOPICS=<T>-retry-1,<T>-retry-2,<T>-retry-3`, `SINK_DLQ_TOPIC=<T>-dlq`, `RETRY_TIER_DELAYS_MS=2000,10000,30000`, the rest of the retry settings at their defaults (written out in `run.sh`), chunks of up to 500 rows, 2 partitions in parallel, `PG_POOL_MAX=6`, `DEBUG_FAULTS=true`. Per variant it also gets `FAULT_ERRORS`, `CLASSIFIER_OVERRIDE` and `RETRY_MAX_RATE_PER_S` (table below).
- Pinning (CPU ids): ingest-api 0,6 | consumer-sink 1,7 | Kafka brokers 2,8,3,9 | k6 4,10 | Prometheus, Grafana, exporters, schema registry, Postgres and the replay tool 5,11. The container cpusets are moved with `docker update` and put back when the script ends.

## 2. Run configuration

Three parts. In every trial k6 sends **500 events/s**; event i has `event_id = <RUN_ID>-0000-4000-8000-<i in 12 hex>` and payload `{"n": i, "kind": ...}`. Every 100th event is "marked" (its `kind` is the marker text) in the poison and flaky parts. The fault injector fails every write of a chunk that contains a marked row (`:marker=`), or every write during the outage.

| Part | Variant | Sink started with | What it tests |
|---|---|---|---|
| poison (60 s, 30,000 events, 300 marked `c9poison`) | clean | no marked events, no faults | the base line |
| | correct | `FAULT_ERRORS=consumer:before-insert=22P05x*:marker=c9poison,retry:before-insert=22P05x*:marker=c9poison` | a permanent error in its real class (PERMANENT_DB) |
| | mis | the same + `CLASSIFIER_OVERRIDE=22P05=TRANSIENT_RECORD` | permanent treated as transient |
| flaky (60 s, 30,000 events, 300 marked `c9flaky`) | correct | `FAULT_ERRORS=consumer:before-insert=40001x*:marker=c9flaky` (the retry-tier write is not armed, so a retry succeeds) | a transient error in its real class (TRANSIENT_RECORD) |
| | mis | the same + `CLASSIFIER_OVERRIDE=40001=PERMANENT_DB` | transient treated as permanent |
| outage (100 s, 50,000 events, nothing marked) | correct | nothing; at 20 s `POST /debug/faults {"errors":"consumer:before-insert=ECONNREFUSEDx*,retry:before-insert=ECONNREFUSEDx*"}`, at 80 s `DELETE /debug/faults` | a simulated database outage in its real class (TRANSIENT_SYSTEMIC, block) |
| | mis-limited | the same + `CLASSIFIER_OVERRIDE=ECONNREFUSED=TRANSIENT_RECORD`, `RETRY_MAX_RATE_PER_S=100` | outage treated as record-level, with the limiter |
| | mis-unlimited | the same with `RETRY_MAX_RATE_PER_S=0` | the same without the limiter |

One trial: 5 fresh topics (`<T>`, `<T>-retry-1..3`, `<T>-dlq`, 6 partitions, RF 3, `min.insync.replicas=2`), the ingest-api and the sink, k6, then the script waits until the main and the retry-tier groups have nothing left to read and audits the trial. In the flaky and outage parts the recovery follows: `DELETE /debug/faults` (the cause is gone), `pnpm dlq-replay replay --tenant <tenant> --dlq-topic <T>-dlq` as a dry run, then with `--execute --yes --rate 1000`, a second audit, and the same replay once more with `--include-replayed` (idempotence check). Then both processes stop, the topics are deleted, and the trial's `events` and `dlq_meta` rows are deleted.

3 repeats x 8 trials = 24 trials, the variant order reversed in even repeats. About 76 min (`DRY_RUN=1` prints it).

| Variable | Default | Meaning |
|---|---|---|
| `PARTS` | `poison flaky outage` | which parts run |
| `POISON_VARIANTS` | `clean correct mis` | variants of part poison |
| `FLAKY_VARIANTS` | `correct mis` | variants of part flaky |
| `OUTAGE_VARIANTS` | `correct mis-limited mis-unlimited` | variants of part outage |
| `REPEATS` | `3` | repeats of every trial |
| `RATE` | `500` | events/s |
| `SEND_S` | `60` | seconds of sending, poison and flaky |
| `OUTAGE_SEND_S` | `100` | seconds of sending, outage |
| `OUTAGE_AT_S` / `OUTAGE_S` | `20` / `60` | when the outage starts and how long it lasts |
| `MARK_EVERY` | `100` | 1 marked event in this many |
| `TIER_DELAYS_MS` | `2000,10000,30000` | `RETRY_TIER_DELAYS_MS` of the sink (default of the service: 5000,60000,600000) |
| `RETRY_RATE` | `100` | `RETRY_MAX_RATE_PER_S` of every variant except mis-unlimited (0) |
| `BATCH` | `500` | `CONSUMER_MAX_BATCH_SIZE` and `SINK_MAX_ROWS` |
| `PARTITIONS` | `6` | partitions of every topic |
| `REPLAY_RATE` | `1000` | `dlq-replay --rate` |
| `DRAIN_TIMEOUT_S` | `300` | longest wait for "nothing left to read" |
| `GAP_S` | `10` | quiet seconds after each trial |
| `KEEP_DATA` | `0` | `1` keeps the trial's `events` and `dlq_meta` rows |
| `RESULTS_NAME` | `c9-retry-storm` | results folder |
| `DRY_RUN` | `0` | `1` prints the plan and runs nothing |

Files written:

- `trials.tsv`: one line per trial. Columns: status (`ok`, `K6_FAILED`, `DRAIN_TIMEOUT`, `ARM_FAILED`, `DISARM_FAILED`, `SQL_FAILED`, `REPLAY_DRAIN_TIMEOUT`); `n_events`, `mark_every`, k6 `sent`, `accepted`, `dropped`; the audit (`sql/audit.sql`): `rows`, `healthy_rows`, `marked_rows`, `stored_twice`, `missing_healthy`, `missing_marked`, `extra`, `healthy_p50_s` / `healthy_p99_s` / `healthy_max_s` (`stored_at - received_at` of the healthy events); `max_lag` (highest `ep_consumer_lag`, sampled every second), `drain_s`; Kafka end offsets `kafka_retry1..3`, `kafka_dlq`; `dlq_meta_rows`, `dlq_classes` (`CLASS:n;...`), `dlq_max_attempts`; the sink's counters `wa_main_ok`, `wa_main_err`, `wa_retry_ok`, `wa_retry_err` (write transactions), `err_rows` (rows in failed transactions), `inproc_retries`, `routed_tier1`, `rate_limited`, `chunkfail_db`, `chunkfail_rl`, `tier_stored`, `tier_next`, `tier_dlq`, `dlq_published`, `rows_inserted`, `duplicates`; `retry_amp` (tier records / tier-1 records), `attempts_per_1k` (write transactions per 1,000 stored rows); recovery: `replay_selected`, `replay_would_fail` (dry run), `replayed`, `replay_failed`, `rows_after_replay`, `missing_healthy_after`, `missing_marked_after`, `replayed_again`, `dups_from_replay_again`, `rows_after_replay_again`. The counters are read before the recovery, except `duplicates` columns of the second replay.
- `summary.tsv`: one line per trial from the shared `analyze.py` (latency and response classes of the API, the row audit `--rows` = rows stored at the end, after the replay where there is one, plus `retry_records`, `dlq`, `retry_amp`, `attempts_per_1k`).
- `captures/<testid>.api.out`, `.sink.out` (the sink log, with the override warning and the joined-group lines), `.k6.out`, `.lag` (epoch and lag every second), `.replay-dry.json`, `.replay-exec.json`, `.replay-again.json`, `.replay.err`.

## 3. Instrumentation needed

- prom-client defaults used: `nodejs_eventloop_lag_p99_seconds`, `process_start_time_seconds` (ingest-api and consumer-sink).
- Custom server metrics used (consumer-sink, job `eventpulse-consumer-sink`): `ep_retry_published_total{tier}`, `ep_retry_processed_total{tier,result}`, `ep_retry_lag_seconds_bucket{tier}`, `ep_retry_rate_limited_total`, `ep_retry_paused_partitions`, `ep_dlq_published_total{error_class}`, `ep_dlq_size`, `ep_dlq_duplicates_total`, `ep_consumer_errors_total{class}`, `ep_consumer_retries_total{class}`, `ep_consumer_chunk_failures_total{reason}`, `ep_consumer_paused`, `ep_consumer_lag`, `ep_sink_rows_inserted_total`, `ep_event_freshness_seconds_bucket`, `ep_consumer_db_write_seconds_bucket`, `ep_pg_pool_connect_wait_seconds_bucket`. `run.sh` also reads `ep_retry_routed_total`, `ep_sink_duplicates_total` and `ep_consumer_rebalances_total` from `/metrics`.
  - ADDED BY C9: `ep_sink_write_attempts_total{consumer,result}` (counter; consumer = main | retry, result = ok | error): every write transaction tried, connect included, failed ones too (bisection steps, in-process retries, tier writes). And `ep_sink_write_attempt_rows_total{consumer,result}` (counter): the rows inside those transactions. New option `onAttempt` in `services/consumer-sink/src/sink/batch-writer.ts` (`BatchWriter.writeChunk`), counters and `countWriteAttempt()` in `src/observability/sink-stats.ts`, wired in `src/consumer/sink-consumer.ts` (main) and `src/retry/retry-consumer.ts` (retry). Unit tests in `src/sink/batch-writer.spec.ts` and `src/observability/metrics.spec.ts`; listed in `services/consumer-sink/README.md`.
- k6 metrics used (exist in Prometheus only after a k6 run): `k6_dropped_iterations_total`, `k6_resp_202_total`, `k6_resp_503_total`, `k6_resp_other_total`, ADDED BY C9 in `script.js`: `k6_c9_sent_total` (tag `kind` = healthy / marked) and `k6_c9_attempts_total` (attempts that did not end the event).
- node_exporter metrics used: `node_cpu_seconds_total`.
- Used and not changed: the debug switches `CLASSIFIER_OVERRIDE` (`packages/retry/src/classifier.ts`) and `FAULT_ERRORS` / `POST /debug/faults` (`packages/fault-injector`, `services/consumer-sink/src/consumer/faults.controller.ts`), and `tools/dlq-replay`.

## 4. Grafana panels

`[w]` = `$__rate_interval`. Job filters are left out (`eventpulse-consumer-sink` on the sink metrics, `node` on CPU).

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | Records written to the retry tiers | `sum by (tier)(rate(ep_retry_published_total[w]))` | retry topic volume |
| 1.2 | Dead letters per second | `sum by (error_class)(rate(ep_dlq_published_total[w]))` | DLQ growth and which path sent them |
| 1.3 | Write transactions | `sum by (consumer, result)(rate(ep_sink_write_attempts_total[w]))` | database work, failed included |
| 1.4 | Stored vs accepted | `sum(rate(ep_sink_rows_inserted_total[w]))`, `sum(rate(k6_resp_202_total[w]))` | throughput, outage gap and catch-up |
| 1.5 | Main consumer lag | `sum(ep_consumer_lag)` | the cost of blocking |
| 1.6 | Dead letters not replayed | `max(ep_dlq_size)` | DLQ size, falls after a replay |
| 2.1 | Retry-tier results | `sum by (tier, result)(rate(ep_retry_processed_total[w]))` | stored / next_tier / dlq per tier |
| 2.2 | How late a retry ran | `histogram_quantile(0.99, sum by (le, tier)(rate(ep_retry_lag_seconds_bucket[w])))` | the retry consumer keeping up |
| 2.3 | Errors by class | `sum by (class)(rate(ep_consumer_errors_total[w]))` | the override at work |
| 2.4 | In-process and backoff retries | `sum by (class)(rate(ep_consumer_retries_total[w]))` | whole-chunk retries |
| 2.5 | Chunks that failed, by reason | `sum by (reason)(rate(ep_consumer_chunk_failures_total[w]))`, `sum(rate(ep_retry_rate_limited_total[w]))` | blocking vs limiter |
| 2.6 | Paused partitions | `sum(ep_consumer_paused)`, `sum(ep_retry_paused_partitions)` | main paused, tiers waiting |
| 2.7 | Rows in failed vs committed writes | `sum by (consumer, result)(rate(ep_sink_write_attempt_rows_total[w]))` | wasted rows |
| 2.8 | Freshness p50 / p99 | `histogram_quantile(0.5 / 0.99, sum by (le)(rate(ep_event_freshness_seconds_bucket[w])))` | effect on healthy traffic |
| 3.1 | CPU busy per pinned group | `1 - avg(rate(node_cpu_seconds_total{mode="idle",cpu=~"$cpu_<group>"}[w]))` | api, sink, brokers, k6, infra |
| 3.2 | Event-loop lag p99 | `max by (job)(nodejs_eventloop_lag_p99_seconds)` | ingest-api and sink |
| 3.3 | Write latency and pool wait p99 | `histogram_quantile(0.99, ... ep_consumer_db_write_seconds_bucket ...)`, `... ep_pg_pool_connect_wait_seconds_bucket ...` | pool crowded by failed writes |
| 4.1 | k6 dropped iterations | `sum by (testid)(increase(k6_dropped_iterations_total[w]))` | must be 0 |
| 4.2 | Events the client gave up on (stat) | `sum(increase(k6_resp_503_total[$__range]))`, `sum(increase(k6_resp_other_total[$__range]))` | must be 0 |
| 4.3 | Events sent by kind | `sum by (kind)(rate(k6_c9_sent_total[w]))` | marked = 5/s or 0 |
| 4.4 | Process uptime | `time() - process_start_time_seconds` | no restart inside a trial |
| 4.5 | k6 CPU busy | node CPU on `$cpu_k6` | under 70 % |
| 4.6 | DLQ duplicates | `sum(increase(ep_dlq_duplicates_total[w]))` | must be 0 |

Verify in Grafana Explore after a run:

```promql
sum by (consumer, result) (ep_sink_write_attempts_total)
count by (kind) (k6_c9_sent_total)
```

## 5. Run it

```bash
cd loadtests/k6/stage-3/C9
DRY_RUN=1 ./run.sh                                                                                # (a) print the plan, run nothing
PARTS=poison POISON_VARIANTS=mis REPEATS=1 RESULTS_NAME=c9-trial ./run.sh                          # (b) one poison trial, about 2.5 min (never quote it)
PARTS=outage OUTAGE_VARIANTS=mis-unlimited REPEATS=1 RESULTS_NAME=c9-trial ./run.sh                # (b) one outage trial with replay, about 5 min (never quote it)
./run.sh                                                                                          # (c) the full experiment, about 76 min
PARTS=outage TIER_DELAYS_MS=5000,60000,600000 DRAIN_TIMEOUT_S=900 RESULTS_NAME=c9-outage-real-delays ./run.sh   # (e) outage with the service's real tier delays (long)
```

(d) The load by hand through the shared runner, with an ingest-api on :8000 (`KAFKA_TOPIC=<a topic I created>`, `API_KEYS=c9key:c9-manual`, `IDEM_ENABLED=false`) and a sink on :8001 started with the variables of one variant from the table above:

```bash
cd loadtests/k6
RESULTS_NAME=c9-manual LABEL=c9-manual-1 SCRIPT=stage-3/C9/script.js RUN_ID=c9000aaa N_EVENTS=30000 RATE=500 DURATION=65s \
  MARK=c9poison MARK_EVERY=100 PART=poison VARIANT=manual API_KEY=c9key BASE_URL=http://localhost:8000 ROUTE=/healthz K6_CPUS=4,10 ./runner.sh
```

The outage by hand, while k6 runs:

```bash
curl -s -X POST localhost:8001/debug/faults -H 'content-type: application/json' \
  -d '{"errors":"consumer:before-insert=ECONNREFUSEDx*,retry:before-insert=ECONNREFUSEDx*"}'
curl -s -X DELETE localhost:8001/debug/faults
```

To watch during a run, in another terminal:

```bash
watch -n1 'curl -s localhost:8001/debug/stats | jq -c ".retry, .dlq_size"'      # tier counts and DLQ size
watch -n2 'curl -s localhost:8001/debug/faults | jq -c .errors'                  # what is armed
```

Results: `results/<RESULTS_NAME>/` inside this folder: `trials.tsv`, `summary.tsv`, `runs.tsv` (testid, phase, start and end epoch, status; plus `-outage-start`, `-outage-end` and `-recovery` rows), `env.txt`, `captures/`, and the k6 lap JSONs under `<timestamp>/`.

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc, no toxiproxy. No process is killed on purpose.
- Processes: per trial one ingest-api and one consumer-sink, stopped (SIGTERM, then SIGKILL after 10 s) at the end of the trial and in the EXIT trap, which also stops the k6 process it started.
- Postgres: per trial the events of tenant `c9-<run id>` (30,000 or 50,000 rows), their `dlq_meta` rows, `sink_offsets` rows of the trial's groups, and one `dlq_replays` row per replay call (the replay tool's audit log). The `events` and `dlq_meta` rows are deleted at the end of the trial and in the EXIT trap (`KEEP_DATA=1` keeps them); `sink_offsets` and `dlq_replays` rows stay.
- Kafka topics: creates `c9-<run id>`, `c9-<run id>-retry-1..3` and `c9-<run id>-dlq` (deletes each first if it exists) and deletes them after the trial. The consumer groups `c9-<run id>` and `c9-<run id>-retry` stay registered (empty).
- The replay tool runs with `DLQ_REPLAY_TEXTFILE=off`, so it writes nothing to node_exporter's textfile directory.
- Container cpusets: `docker update --cpuset-cpus` on the brokers, Postgres and the monitoring containers; put back in the EXIT trap. `KEEP_PINNING=1` leaves them pinned.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-3/C9 - Retry storm and misclassification.json`](../../../../infra/observability/dashboards/stage-3/C9%20-%20Retry%20storm%20and%20misclassification.json) (spec: `dashboard.spec.json` in this folder, built with the skill's `gen_dashboard.py`). Import: Grafana, Dashboards, New, Import, upload the JSON, pick the Prometheus datasource.

Zoom to one trial with the epochs in `runs.tsv` and compare it with its twin (correct vs mis of the same part and repeat). Row 1 first: tier volume (1.1), dead letters (1.2) and database work (1.3), then lag and stored rows (1.4, 1.5). Row 2 explains them: which class the sink used (2.3), what the tiers did with each record (2.1), whether the limiter or blocking stopped the partition (2.5, 2.6), and what it did to healthy rows (2.8). Row 3 says where the extra work landed (sink cpus, Postgres on the infra cpus, the pool), row 4 whether the trial is valid. The exact counts (rows, missing, tier records, dead letters, replays) are in `trials.tsv`, not in Grafana.
