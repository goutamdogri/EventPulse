# C13 Client clock skew

Why this experiment and what I expect: see notebook/stage-3/experiments/C13/Explanation.md

## 1. Run the server

`run.sh` starts everything it needs itself. The only things I start by hand are the stack and the builds:

- Docker stack up (`docker compose -f infra/compose/docker-compose.yml -f infra/compose/docker-compose.kafka.yml up -d`): 3 Kafka brokers (`ep-kafka1..3`), schema registry, Postgres (`ep-postgres`), Redis (`ep-redis`), Prometheus, Grafana, node_exporter, kafka-exporter, postgres-exporter, redis-exporter.
- Migrations applied (`events` with `occurred_at`, `received_at`, `stored_at` and primary key `(tenant_id, event_id)`; `sink_offsets`). The preflight checks `events.stored_at` and `sink_offsets`.
- Nothing listening on :8000 (ingest-api) or :8001 to :8003 (consumer-sinks). The preflight stops with a message if something is.
- Both services built: `pnpm --filter @eventpulse/ingest-api build` and `pnpm --filter @eventpulse/consumer-sink build`. The preflight checks `dist/` for `occurred_at_in_future` (API skew bounds) and `ep_sink_lateness_seconds` (sink), both from S3-F8.
- The ingest-api is started by `run.sh` with `node --env-file=.env dist/main.js` under `taskset`, **once per variant**, because the skew bounds are read at start-up. Settings shared by both variants: acks=all, idempotent producer, key = event_id, `IDEM_ENABLED=true`, `IDEM_TTL_S=3600`, `SERIALIZATION=avro` (so `occurred_at` travels as Avro `timestamp-millis`), one API key `c13key` for tenant `c13-t1`. `run.sh` unsets these variables from my shell first, so a run does not depend on my shell.
- The 3 consumer-sinks run with `SINK_DEDUP=true` (the real sink, `INSERT ... ON CONFLICT (tenant_id, event_id) DO NOTHING`, 500-row chunks) and are started once per repeat. They are the same in both variants: the sink has no skew bounds.
- Pinning (CPU ids): ingest-api 0,6 | consumer-sinks 1, 7 and 1 (the 3rd shares cpu 1 with the 1st) | Kafka brokers 2,8,3,9 | k6 4,10 | Prometheus, Grafana, exporters, Postgres and Redis 5,11. The container cpusets are moved with `docker update` and put back when the script ends.

## 2. Run configuration

The variable is the **skew policy at the API**:

| Variant | `OCCURRED_AT_MAX_FUTURE_S` | `OCCURRED_AT_MAX_PAST_DAYS` | Meaning |
|---|---|---|---|
| `bounded` | 300 | 365 | the defaults (the C13 policy in `services/ingest-api/src/events/event-time.ts`) |
| `unbounded` | 4,000,000,000 (126 years) | 100,000 (273 years) | no policy: wider than any class of the dataset |

Both variants send the same dataset of `N_EVENTS` = 60,000 events. Event i has class `i % 100`:

| `i % 100` | Class | `occurred_at` | bounded |
|---|---|---|---|
| 0 | `epoch0` | 1970-01-01T00:00:00Z (clock never set) | 422 too_old |
| 1 | `y2000` | 2000-01-01T00:00:00Z (clock reset) | 422 too_old |
| 2 | `past_2y` | send time - 730 days | 422 too_old |
| 3 | `past_366d` | send time - 366 days | 422 too_old |
| 4 | `past_364d` | send time - 364 days | 202 |
| 5 | `past_1d` | send time - 1 day | 202 |
| 6 | `fut_30s` | send time + 30 s | 202 (counted as ahead) |
| 7 | `fut_290s` | send time + 290 s | 202 (counted as ahead) |
| 8 | `fut_310s` | send time + 310 s | 422 future |
| 9 | `fut_1d` | send time + 1 day | 422 future |
| 10 | `fut_1y` | send time + 365 days | 422 future |
| 11 | `y2099` | 2099-01-01T00:00:00Z (typo year) | 422 future |
| 12..99 | `on_time` | send time - (i % 2000) ms | 202 |

- Each skew class has N/100 = 600 events, `on_time` has 52,800. In `unbounded` every class is 202.
- "Send time" is `Date.now()` in k6 right before the request. k6 and the API are on the same machine, so the classes near a bound keep a margin (10 s around 300 s, 1 day around 365 days). The exact edges are covered by the unit tests of `event-time.ts`.
- Payload `{n: i, class, sent}`: `sent` is the exact `occurred_at` string sent, so SQL can check the stored value against it.
- `event_id` = `<RUN_ID>-0000-4000-8000-<i in 12 hex digits>`. Every variant of every repeat has its own RUN_ID (`c13` + repeat + variant number + 3 hex digits of the start time).
- k6 `constant-arrival-rate`, 1000 req/s, 62 s per pass (60 s needed, the extra slots send nothing). The classes are interleaved (by `i % 100`), so every second of the pass has every class.
- Variant order alternates: r1 bounded, unbounded; r2 unbounded, bounded; r3 bounded, unbounded.
- Each repeat has its own topic (`c13-events-r<n>`, 6 partitions, RF 3, min ISR 2) and consumer group. The API is restarted per variant, the 3 sinks once per repeat.
- After each variant: wait until the lag is 0, then run `sql/classes.sql` and `sql/queries.sql` over the rows of its RUN_ID, and read the counter deltas.
- 3 repeats x 2 variants = 6 measured passes. No probe runs. About 11 minutes.

| Variable | Default | Meaning |
|---|---|---|
| `N_EVENTS` | `60000` | dataset size (a multiple of 100) |
| `RATE` | `1000` | req/s of every pass |
| `VARIANTS` | `bounded unbounded` | variants of one repeat (rotated per repeat) |
| `REPEATS` | `3` | repeats |
| `TTL_DAYS` | `90` | retention assumed by the `ttl_dropped` query |
| `BATCH` | `500` | rows per chunk in the sink |
| `GAP_S` | `10` | quiet seconds between variants |
| `PARTITIONS` | `6` | partitions of the topic |
| `DRAIN_TIMEOUT_S` | `300` | longest wait for lag 0 |
| `RESULTS_NAME` | `c13-clock-skew` | results folder |
| `DRY_RUN` | `0` | `1` prints the plan and runs nothing |

Files written:

- `classes.tsv`: one line per class per variant per repeat (13 lines per variant), from `sql/classes.sql`.
  - `expected`: rows the policy should let through (600, 0 or 52,800). `stored`: rows found. `ok` = `yes` when they are equal.
  - `bad_occurred_at`: stored `occurred_at` differs from `payload.sent`. Must be 0.
  - `lateness_min_s`, `lateness_max_s`: `received_at - occurred_at` in seconds (negative = client clock ahead).
  - `month_min`, `month_max`: `YYYYMM` of `occurred_at`, the monthly partition a ClickHouse table with `PARTITION BY toYYYYMM(occurred_at)` would use.
- `verdict.tsv`: one line per variant per repeat.
  - `sent`, `unexpected` (k6: responses not as the policy says, must be 0), `expected_rows` (55,200 bounded, 60,000 unbounded), `bad_classes` (classes whose line in `classes.tsv` is not ok, `none` when all are).
  - From `sql/queries.sql` (the time-based queries): `rows`, `min_occ`, `max_occ`, `span_days`, `hour_recv` (received in the last hour), `hour_occ_naive` (`occurred_at >= now() - 1 h`, no upper bound), `hour_occ_capped` (also `<= now()`), `future_now` (`occurred_at > now()`), `days_occ` and `months_occ` (distinct days and months of `occurred_at` = daily / monthly partitions touched), `months_recv` (the same by `received_at`), `ttl_dropped` (`occurred_at` older than `TTL_DAYS`).
  - Counter deltas: `idem_new`, `acked`, `kafka_added` (log-end offsets), `inserted`, `dups`, `rej_future`, `rej_too_old`, `ahead`, `late_over_30d` (API lateness histogram, `+Inf` minus `le="2592000"`), and `drain_s`.
- `summary.tsv`: one line per k6 pass from the shared `analyze.py` (latency, errors, dropped iterations) plus `variant`, `repeat`, `sent`, `unexpected`. In `bounded` 8 % of the responses are 422 on purpose, so `run.sh` passes `--err-limit-pct 100` and the verdict column only flags latency and dropped iterations. The policy check is `unexpected` and `classes.tsv`.
- `runs.tsv`: testid, phase (= variant), start and end epoch, status.
- `captures/`: `r<n>.server.out` (API stdout, one block per variant with its bounds), `r<n>.sink<k>.out`, `redis.txt` (Redis `dbsize` after each variant).
- `env.txt`: git commit, versions, settings, both sets of bounds, pinning, Postgres version and timezone, host clock and NTP sync state.

## 3. Instrumentation needed

No server code was changed for C13. The bounds are env settings that already exist (S3-F8), and the `unbounded` variant only sets them very large. Everything below exists already, except the k6 counters.

- prom-client defaults used: `nodejs_eventloop_lag_p99_seconds`.
- Custom server metrics used:
  - ingest-api: `ep_event_rejected_total{reason="future|too_old"}`, `ep_event_ahead_total`, `ep_event_lateness_seconds_bucket` / `_count` (buckets 1 s to 30 days, future events counted as 0), `ep_idem_requests_total{result}`, `ep_kafka_messages_acked_total`.
  - consumer-sink: `ep_sink_lateness_seconds_bucket`, `ep_sink_rows_inserted_total`, `ep_sink_rows_attempted_total`, `ep_sink_duplicates_total`, `ep_consumer_db_write_seconds_bucket`, `ep_consumer_lag`, `ep_consumer_rebalances_total`.
- k6 metrics used:
  - `k6_http_req_duration_seconds` (native histogram), `k6_resp_202_total`, `k6_resp_503_total`, `k6_resp_other_total` (the 422s land here), `k6_dropped_iterations_total`.
  - `k6_c13_sent_total{skew_class}`: ADDED BY C13, in `loadtests/k6/stage-3/C13/script.js`.
  - `k6_c13_unexpected_total{skew_class, code}`: ADDED BY C13, same file. Both exist in Prometheus only after a k6 run.
- Exporters used: `pg_stat_database_xact_commit` (job `postgres`).
- node_exporter metrics used: `node_cpu_seconds_total`.
- SQL (not Prometheus): `sql/classes.sql` and `sql/queries.sql` read `events` for one RUN_ID. They are read-only.

ClickHouse is not part of the stack yet. The partition columns (`month_min`, `month_max`, `days_occ`, `months_occ`, `months_recv`, `ttl_dropped`) are computed in Postgres with the same rule a ClickHouse table would use (`toYYYYMM(occurred_at)`, `TTL occurred_at + INTERVAL 90 DAY`). They are a model of the placement, not a measurement of ClickHouse.

## 4. Grafana panels

`[w]` = `$__rate_interval`. Job filters are left out.

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | API accepted vs rejected | `sum(rate(ep_idem_requests_total{result="new"}[w]))`, `sum by (reason)(rate(ep_event_rejected_total[w]))` | the policy at work: 40/s future + 40/s too_old in bounded, 0 in unbounded |
| 1.2 | k6 responses not as the policy says | `sum by (variant, skew_class, code)(increase(k6_c13_unexpected_total[w]))` | 0 for every class |
| 1.3 | Rows inserted vs attempted | `sum(rate(ep_sink_rows_inserted_total[w]))`, same for `_attempted_` | what reaches storage |
| 1.4 | k6 sent by variant and class | `sum by (variant, skew_class)(rate(k6_c13_sent_total[w]))` | the same dataset in both variants |
| 2.1 | Lateness at the API p50/p99 | `histogram_quantile(q, sum by (le)(rate(ep_event_lateness_seconds_bucket[w])))` | p99 stuck at the 30-day top edge |
| 2.2 | Share older than 1 day / 30 days | `1 - sum(rate(..._bucket{le="86400"}[w])) / sum(rate(..._count[w]))` (and le 2592000) | how much lands in the `+Inf` bucket |
| 2.3 | Client clock ahead | `sum(rate(ep_event_ahead_total[w]))` | the only Prometheus signal of future timestamps |
| 2.4 | Share rejected | `rejected / (rejected + accepted)` | 8 % bounded, 0 unbounded |
| 2.5 | Lateness as stored (sink) | `histogram_quantile(q, sum by (le)(rate(ep_sink_lateness_seconds_bucket[w])))` | the same distribution, from stored rows |
| 2.6 | Consumer lag | `sum(ep_consumer_lag)` | 0 before the SQL queries |
| 3.1 | CPU busy per pinned group | `1 - avg(rate(node_cpu_seconds_total{mode="idle",cpu=~"$cpu_<group>"}[w]))` | api, sinks, brokers, k6, infra |
| 3.2 | Sink DB write p99 | `histogram_quantile(0.99, sum by (le)(rate(ep_consumer_db_write_seconds_bucket[w])))` | chunk insert cost |
| 3.3 | Postgres commits/s | `sum(rate(pg_stat_database_xact_commit[w]))` | chunk transactions |
| 3.4 | Event-loop lag p99 | `max by (job)(nodejs_eventloop_lag_p99_seconds)` | API and sinks |
| 4.1 | k6 latency p50/p99 by variant | `histogram_quantile(q, sum by (variant)(rate(k6_http_req_duration_seconds[w])))` | 422 is cheaper than 202 |
| 4.2 | k6 dropped iterations | `sum by (testid)(increase(k6_dropped_iterations_total[w]))` | must be 0 |
| 4.3 | k6 responses by class | `rate(k6_resp_202_total[w])`, `_503_`, `_other_` | 422 share in bounded, no 503 |
| 4.4 | k6 CPU busy | node CPU on `$cpu_k6` | generator headroom, under 70 % |
| 4.5 | Consumer rebalances | `sum(increase(ep_consumer_rebalances_total[w]))` | only at repeat start |
| 4.6 | Records reaching Kafka | `sum(rate(ep_kafka_messages_acked_total[w]))` | acked = accepted |

Verify in Grafana Explore after a run:

```promql
sum by (variant, skew_class) (k6_c13_sent_total)
sum by (variant, skew_class, code) (k6_c13_unexpected_total)
sum by (reason) (ep_event_rejected_total{job="eventpulse-nodejs"})
```

## 5. Run it

```bash
cd loadtests/k6/stage-3/C13
DRY_RUN=1 ./run.sh                                                       # (a) print the plan, run nothing
N_EVENTS=6000 RATE=500 REPEATS=1 RESULTS_NAME=c13-trial ./run.sh         # (b) small trial, about 2 min (never quote its numbers)
./run.sh                                                                 # (c) the full experiment, about 11 min
VARIANTS=unbounded REPEATS=1 RESULTS_NAME=c13-unbounded-only ./run.sh    # (d) one variant
TTL_DAYS=30 RESULTS_NAME=c13-ttl30 ./run.sh                              # (e) another retention for ttl_dropped
```

A single k6 pass by hand through the shared runner, when an ingest-api and sinks are already running on a topic I created:

```bash
cd loadtests/k6
RESULTS_NAME=c13-manual LABEL=c13-manual-bounded SCRIPT=stage-3/C13/script.js RUN_ID=c13f1001 VARIANT=bounded BOUNDED=1 \
  N_EVENTS=60000 RATE=1000 DURATION=62s API_KEY=c13key ROUTE=/healthz K6_CPUS=4,10 ./runner.sh
```

and then the two queries for it (same RUN_ID):

```bash
docker exec -i ep-postgres psql -U eventpulse -d eventpulse -X -q -tA -F $'\t' -v ON_ERROR_STOP=1 \
  -v tenant=c13-t1 -v lo=c13f1001-0000-0000-0000-000000000000 -v hi=c13f1001-ffff-ffff-ffff-ffffffffffff \
  -v n=60000 -v bounded=1 -f - < stage-3/C13/sql/classes.sql
docker exec -i ep-postgres psql -U eventpulse -d eventpulse -X -q -tA -F $'\t' -v ON_ERROR_STOP=1 \
  -v tenant=c13-t1 -v lo=c13f1001-0000-0000-0000-000000000000 -v hi=c13f1001-ffff-ffff-ffff-ffffffffffff \
  -v ttl_days=90 -f - < stage-3/C13/sql/queries.sql
```

To watch during a run, in another terminal:

```bash
watch -n2 'curl -s localhost:8000/metrics | grep -E "^ep_event_(rejected|ahead)_total"'
```

Results: `results/<RESULTS_NAME>/` inside this folder: `classes.tsv`, `verdict.tsv`, `summary.tsv`, `runs.tsv`, `env.txt`, `captures/`, and the k6 lap JSONs under `<timestamp>/`.

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc.
- Kafka topics: creates `c13-events-r<n>` (deletes it first if it exists) and deletes it at the end of the repeat. The consumer groups `c13-r<n>-<epoch>` stay registered in Kafka (empty) after the run.
- Postgres: adds 55,200 rows per `bounded` variant and 60,000 per `unbounded` variant to `events` (tenant `c13-t1`, 345,600 rows for the full run), and rows to `sink_offsets` for its groups. Nothing is deleted. **Some of these rows have `occurred_at` in 1970, 2000 and 2099**: a later query over `events` without a tenant filter (for example "newest event" over all tenants) will see them. They can be removed with `DELETE FROM events WHERE tenant_id = 'c13-t1'`.
- Redis: adds one idempotency key per accepted event. They expire after the 1 h TTL. A rejected event adds no key.
- Processes: starts the ingest-api (once per variant) and 3 consumer-sinks (once per repeat) and stops them (SIGTERM, then SIGKILL after 10 s for the sinks) at the end and on exit.
- Container cpusets: `docker update --cpuset-cpus` on the brokers, Postgres, Redis and the monitoring containers. They are put back in the EXIT trap (also on Ctrl+C). `KEEP_PINNING=1` leaves them pinned.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-3/C13 - Client clock skew.json`](../../../../infra/observability/dashboards/stage-3/C13%20-%20Client%20clock%20skew.json) (spec: `dashboard.spec.json` in this folder, built with the skill's `gen_dashboard.py`). Import: Grafana, Dashboards, New, Import, upload the JSON, pick the Prometheus datasource.

Zoom to one variant with its epochs in `runs.tsv`. Read the rows in order: row 1 (did the policy decide what got stored, and nothing unexpected), row 2 (what the skewed timestamps do to the lateness histogram and the ahead counter), row 3 (did a variant cost more), row 4 (is the run valid: dropped iterations 0, no 503, no rebalance inside a pass, k6 CPU under 70 %). The stored values, the time-based queries and the partition model are not in Grafana: they are in `classes.tsv` and `verdict.tsv`.
