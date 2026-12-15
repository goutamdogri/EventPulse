# C2 Out-of-order and late events

Why this experiment and what I expect: see notebook/stage-3/experiments/C2/Explanation.md

## 1. Run the server

`run.sh` starts everything it needs itself. The only things I start by hand are the stack and the builds:

- Docker stack up (`docker compose -f infra/compose/docker-compose.yml -f infra/compose/docker-compose.kafka.yml up -d`): 3 Kafka brokers (`ep-kafka1..3`), schema registry, Postgres (`ep-postgres`), Redis (`ep-redis`), Prometheus, Grafana, node_exporter, kafka-exporter, postgres-exporter, redis-exporter.
- Migrations applied (`events` with `occurred_at`, `received_at`, `stored_at` and primary key `(tenant_id, event_id)`; `sink_offsets`). The preflight checks `events.stored_at` and `sink_offsets`.
- Nothing listening on :8000 (ingest-api) or :8001 to :8003 (consumer-sinks). The preflight stops with a message if something is.
- Both services built: `pnpm --filter @eventpulse/ingest-api build` and `pnpm --filter @eventpulse/consumer-sink build`. The preflight checks `dist/` for `ep_event_lateness_seconds` (API) and `ep_sink_lateness_seconds` (sink), the S3-F8 metrics.
- The ingest-api is started by `run.sh` with `node --env-file=.env dist/main.js` under `taskset`. The settings that matter are written in `run.sh` and are the same in every variant: acks=all, idempotent producer, key = event_id, `IDEM_ENABLED=true`, `IDEM_TTL_S=3600`, skew bounds `OCCURRED_AT_MAX_FUTURE_S=300` and `OCCURRED_AT_MAX_PAST_DAYS=365` (the defaults, written out), one API key `c2key` for tenant `c2-t1`. `run.sh` unsets these variables from my shell first, so a run does not depend on my shell.
- The 3 consumer-sinks run with `SINK_DEDUP=true`: the real sink, `INSERT ... ON CONFLICT (tenant_id, event_id) DO NOTHING` into `events`, 500-row chunks, no artificial delay.
- Pinning (CPU ids): ingest-api 0,6 | consumer-sinks 1, 7 and 1 (the 3rd shares cpu 1 with the 1st) | Kafka brokers 2,8,3,9 | k6 4,10 | Prometheus, Grafana, exporters, Postgres and Redis 5,11. The container cpusets are moved with `docker update` and put back when the script ends.

## 2. Run configuration

The variable is the **arrival** of one fixed dataset D. D has 100,000 events (tenant `c2-t1`):

- Event i has `occurred_at` = BASE_MS - WINDOW_MS + floor(i x WINDOW_MS / N), so the on-time events cover the 100 s before the pass starts.
- 10 % of D is late: every i with i % 10 = 0. Of those, (i / 10) % 3 picks how late: 1 min (3,334 events), 1 h (3,333) or 24 h (3,333). The lateness is taken off `occurred_at`.
- Payload `{n: i, key: i % 997, v: (i x 7919) % 10007}`: `key` is a "device" and `v` its reading. 997 is a prime, so every key gets late and on-time events.
- `event_id` = `<RUN_ID>-0000-4000-8000-<i in 12 hex digits>`. The index i can be read back from the id in SQL.

| Variant | Arrival |
|---|---|
| `ordered` | D sorted by `occurred_at`, oldest first (the 24 h class, then 1 h, then 1 min mixed with on-time). Arrival order = event-time order. One pass of 100,000 events. |
| `shuffled` | D in a random order (seeded Fisher-Yates, seed = repeat number). One pass of 100,000 events. |
| `held` | Pass a: the 90,000 on-time events, shuffled. Wait until the lag is 0 (they are stored), then wait `HOLD_S` = 60 s more. Pass b: the 10,000 late events, shuffled. |

- Every variant of every repeat has its own RUN_ID (`c2` + repeat + variant number + 4 hex digits of the start time), so they never share rows or Redis keys.
- BASE_MS is "now" right before the variant starts, and is the same for both passes of `held`.
- k6 `constant-arrival-rate`, 1000 req/s. A pass lasts M / 1000 + 2 s for M events (102 s, or 92 s and 12 s for `held`). The extra slots send nothing.
- The variant order rotates per repeat: r1 ordered, shuffled, held; r2 shuffled, held, ordered; r3 held, ordered, shuffled.
- Each repeat has its own topic (`c2-events-r<n>`, 6 partitions, RF 3, min ISR 2) and consumer group, and the API and the 3 sinks are started once per repeat.
- After each variant: wait until lag is 0, then run `sql/verdict.sql` and `sql/lateness.sql` against the rows of its RUN_ID, and read the counter deltas.
- 3 repeats x 3 variants = 9 measured variants (12 k6 passes, because `held` has two). No probe runs. About 23 minutes.

| Variable | Default | Meaning |
|---|---|---|
| `N_EVENTS` | `100000` | size of D (a multiple of 10) |
| `RATE` | `1000` | req/s of every pass |
| `WINDOW_MS` | `N_EVENTS x 1000 / RATE` | event-time span of the on-time events |
| `KEYS` | `997` | distinct keys in the payload |
| `VARIANTS` | `ordered shuffled held` | variants of one repeat (rotated per repeat) |
| `REPEATS` | `3` | repeats |
| `HOLD_S` | `60` | real wait before the late pass of `held` |
| `BATCH` | `500` | rows per chunk in the sink |
| `GAP_S` | `10` | quiet seconds between variants |
| `PARTITIONS` | `6` | partitions of the topic |
| `DRAIN_TIMEOUT_S` | `300` | longest wait for lag 0 |
| `RESULTS_NAME` | `c2-out-of-order` | results folder |
| `DRY_RUN` | `0` | `1` prints the plan and runs nothing |

Files written:

- `verdict.tsv`: one line per variant per repeat.
  - `sent`: events k6 really sent (both passes for `held`).
  - `rows`, `missing`, `extra`, `bad_occurred_at`, `bad_payload`: the stored rows compared with D rebuilt in SQL, row by row (`sql/verdict.sql`, part 1).
  - `equal`: `yes` when the fingerprint of the stored rows equals the fingerprint of D and nothing is missing or extra. `fp`: that fingerprint (index, `occurred_at` relative to BASE_MS, payload), so it can be compared across variants and repeats.
  - `misbucketed`: events whose minute by `received_at` differs from their minute by `occurred_at` (naive query 1).
  - `wm_drop_0s`, `wm_drop_1s`, `wm_drop_1m`, `wm_drop_1h`: events a watermark (newest `occurred_at` seen so far, in arrival order) would drop with an allowed lateness of 0 s, 1 s, 1 min and 1 h (naive query 2).
  - `keys_wrong` of `keys_total`: keys where "last arrival wins" picks a different event than "newest `occurred_at` wins" (naive query 3).
  - Counter deltas: `idem_new`, `acked`, `kafka_added` (log-end offsets), `inserted`, `dups`, `conflicts`, `rejected` (skew bounds), `ahead` (client clock ahead), and `drain_s`.
- `lateness.tsv`: per variant and late class (`on_time`, `1m`, `1h`, `24h`): count, `received_at - occurred_at` p50/p99/max and `stored_at - received_at` p50/p99, in seconds, from the stored rows.
- `summary.tsv`: one line per k6 pass from the shared `analyze.py` (latency, errors, dropped iterations) plus `variant`, `subset`, `repeat`, `sent`.
- `runs.tsv`: testid, phase, start and end epoch, status. Each pass has a line (phase = variant), and each variant has one more line for its whole span (phase = `<variant>-all`).
- `captures/`: `r<n>.server.out`, `r<n>.sink<k>.out` (stdout of the API and the sinks), `redis.txt` (Redis `dbsize` after each variant).
- `env.txt`: git commit, versions, settings, pinning, Postgres version and timezone.

## 3. Instrumentation needed

No server code was changed for C2. Everything below exists already (S3-F8 added the lateness metrics), except the k6 counter.

- prom-client defaults used: `nodejs_eventloop_lag_p99_seconds`.
- Custom server metrics used:
  - ingest-api: `ep_event_lateness_seconds_bucket` / `_count` (buckets 1 s to 30 days), `ep_event_rejected_total{reason}`, `ep_event_ahead_total`, `ep_idem_requests_total{result}`, `ep_kafka_messages_acked_total`.
  - consumer-sink: `ep_sink_lateness_seconds_bucket`, `ep_event_freshness_seconds_bucket`, `ep_sink_rows_inserted_total`, `ep_sink_rows_attempted_total`, `ep_sink_duplicates_total`, `ep_sink_conflicting_duplicates_total`, `ep_consumer_db_write_seconds_bucket`, `ep_consumer_lag`, `ep_consumer_rebalances_total`.
- k6 metrics used:
  - `k6_http_req_duration_seconds` (native histogram), `k6_resp_202_total`, `k6_resp_503_total`, `k6_resp_other_total`, `k6_dropped_iterations_total`.
  - `k6_c2_sent_total{late_class}`: ADDED BY C2, in `loadtests/k6/stage-3/C2/script.js`. It exists in Prometheus only after a k6 run.
- Exporters used: `pg_stat_database_xact_commit` (job `postgres`).
- node_exporter metrics used: `node_cpu_seconds_total`.
- SQL (not Prometheus): `sql/verdict.sql` and `sql/lateness.sql` read `events` for one RUN_ID.

## 4. Grafana panels

`[w]` = `$__rate_interval`. Job filters are left out.

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | Rows inserted vs attempted | `sum(rate(ep_sink_rows_inserted_total[w]))`, same for `_attempted_` | every attempted row is new and stored |
| 1.2 | API accepted vs rejected | `sum(rate(ep_idem_requests_total{result="new"}[w]))`, `sum by (reason)(rate(ep_event_rejected_total[w]))` | no event of D is rejected by the skew bounds |
| 1.3 | k6 sent by variant and late class | `sum by (variant, late_class)(rate(k6_c2_sent_total[w]))` | the arrival pattern of each variant |
| 1.4 | Sink duplicates and conflicts | `sum(increase(ep_sink_duplicates_total[w]))`, `..._conflicting_duplicates_total` | 0 |
| 2.1 | Lateness at the API p50/p90/p99 | `histogram_quantile(q, sum by (le)(rate(ep_event_lateness_seconds_bucket[w])))` | the `received_at - occurred_at` distribution |
| 2.2 | Share later than 1 min / 1 h / 1 day | `1 - sum(rate(..._bucket{le="3600"}[w])) / sum(rate(..._count[w]))` (and le 60, 86400) | the late classes as fractions |
| 2.3 | Lateness as stored (sink) | `histogram_quantile(q, sum by (le)(rate(ep_sink_lateness_seconds_bucket[w])))` | the same distribution, from stored rows |
| 2.4 | Pipeline delay p99 | `histogram_quantile(0.99, sum by (le)(rate(ep_event_freshness_seconds_bucket[w])))` | API to committed row |
| 2.5 | Client clock ahead | `sum(increase(ep_event_ahead_total[w]))` | 0 |
| 2.6 | Consumer lag | `sum(ep_consumer_lag)` | the sink keeps up; lag 0 before the verdict and before the hold |
| 3.1 | CPU busy per pinned group | `1 - avg(rate(node_cpu_seconds_total{mode="idle",cpu=~"$cpu_<group>"}[w]))` | api, sinks, brokers, infra |
| 3.2 | Sink DB write p99 | `histogram_quantile(0.99, sum by (le)(rate(ep_consumer_db_write_seconds_bucket[w])))` | chunk insert cost, ordered vs shuffled |
| 3.3 | Postgres commits/s | `sum(rate(pg_stat_database_xact_commit[w]))` | chunk transactions |
| 3.4 | Event-loop lag p99 | `max by (job)(nodejs_eventloop_lag_p99_seconds)` | API and sinks |
| 4.1 | k6 latency p50/p99 by variant | `histogram_quantile(q, sum by (variant)(rate(k6_http_req_duration_seconds[w])))` | API cost per variant |
| 4.2 | k6 dropped iterations | `sum by (testid)(increase(k6_dropped_iterations_total[w]))` | must be 0 |
| 4.3 | k6 responses by class | `rate(k6_resp_202_total[w])`, `_503_`, `_other_` | all 202 |
| 4.4 | k6 CPU busy | node CPU on `$cpu_k6` | generator headroom, under 70 % |
| 4.5 | Consumer rebalances | `sum(increase(ep_consumer_rebalances_total[w]))` | only at repeat start |
| 4.6 | Records reaching Kafka | `sum(rate(ep_kafka_messages_acked_total[w]))` | acked = accepted |

Verify in Grafana Explore after a run:

```promql
sum by (variant, late_class) (k6_c2_sent_total)
sum by (le) (ep_event_lateness_seconds_bucket{job="eventpulse-nodejs"})
```

## 5. Run it

```bash
cd loadtests/k6/stage-3/C2
DRY_RUN=1 ./run.sh                                                         # (a) print the plan, run nothing
N_EVENTS=5000 RATE=500 REPEATS=1 RESULTS_NAME=c2-trial ./run.sh            # (b) small trial, about 3 min (never quote its numbers)
./run.sh                                                                   # (c) the full experiment, about 23 min
VARIANTS="ordered shuffled" REPEATS=1 RESULTS_NAME=c2-no-hold ./run.sh     # (d) only some variants
HOLD_S=300 VARIANTS=held RESULTS_NAME=c2-hold-5min ./run.sh                # (e) a longer real hold
```

A single k6 pass by hand through the shared runner, when an ingest-api and sinks are already running on a topic I created:

```bash
cd loadtests/k6
RESULTS_NAME=c2-manual LABEL=c2-manual-shuffled SCRIPT=stage-3/C2/script.js RUN_ID=c2f20001 BASE_MS=$(date +%s000) \
  VARIANT=shuffled ORDER=shuffled SUBSET=all SEED=1 N_EVENTS=100000 WINDOW_MS=100000 KEYS=997 \
  RATE=1000 DURATION=102s API_KEY=c2key ROUTE=/healthz K6_CPUS=4,10 ./runner.sh
```

and then the verdict for it (same RUN_ID and BASE_MS):

```bash
docker exec -i ep-postgres psql -U eventpulse -d eventpulse -X -q -tA -F $'\t' -v ON_ERROR_STOP=1 \
  -v tenant=c2-t1 -v lo=c2f20001-0000-0000-0000-000000000000 -v hi=c2f20001-ffff-ffff-ffff-ffffffffffff \
  -v base=<BASE_MS> -v w=100000 -v n=100000 -v keys=997 -f - < stage-3/C2/sql/verdict.sql
```

To watch during a run, in another terminal:

```bash
watch -n1 'docker exec ep-kafka1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka1:19092 --describe --all-groups | grep c2-'
watch -n2 'curl -s localhost:8000/metrics | grep -E "^ep_event_(rejected|ahead)_total"'
```

Results: `results/<RESULTS_NAME>/` inside this folder: `verdict.tsv`, `lateness.tsv`, `summary.tsv`, `runs.tsv`, `env.txt`, `captures/`, and the k6 lap JSONs under `<timestamp>/`.

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc.
- Kafka topics: creates `c2-events-r<n>` (deletes it first if it exists) and deletes it at the end of the repeat. The consumer groups `c2-r<n>-<epoch>` stay registered in Kafka (empty) after the run.
- Postgres: adds 100,000 rows per variant per repeat to `events` (tenant `c2-t1`, 900,000 rows for the full run) and rows to `sink_offsets` for its groups. Nothing is deleted. The verdict queries are read-only.
- Redis: adds one idempotency key per event. They expire after the 1 h TTL.
- Processes: starts the ingest-api and 3 consumer-sinks and stops them (SIGTERM, then SIGKILL after 10 s) at the end of each repeat and on exit.
- Container cpusets: `docker update --cpuset-cpus` on the brokers, Postgres, Redis and the monitoring containers. They are put back in the EXIT trap (also on Ctrl+C). `KEEP_PINNING=1` leaves them pinned.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-3/C2 - Out-of-order and late events.json`](../../../../infra/observability/dashboards/stage-3/C2%20-%20Out-of-order%20and%20late%20events.json) (spec: `dashboard.spec.json` in this folder, built with the skill's `gen_dashboard.py`). Import: Grafana, Dashboards, New, Import, upload the JSON, pick the Prometheus datasource.

Zoom to one variant with the `<variant>-all` epochs in `runs.tsv`. Read the rows in order: row 1 (was every event of D accepted and stored once), row 2 (the lateness distribution and the arrival pattern, the part that differs between variants), row 3 (did any variant cost more), row 4 (is the run valid: dropped iterations 0, all 202, no rebalance inside a pass, k6 CPU under 70 %). The storage equality and the naive-query numbers are not in Grafana: they are in `verdict.tsv` and `lateness.tsv`.
