# C3 Crash at every step

Why this experiment and what I expect: see notebook/stage-3/experiments/C3/Explanation.md

## 1. Run the server

`run.sh` starts everything it needs itself, and restarts the process it crashes. The only things I start by hand are the stack and the builds:

- Docker stack up (`docker compose -f infra/compose/docker-compose.yml -f infra/compose/docker-compose.kafka.yml up -d`): 3 Kafka brokers (`ep-kafka1..3`), schema registry (:8081), Postgres (`ep-postgres`), Redis (`ep-redis`), Prometheus, Grafana, node_exporter, kafka-exporter, postgres-exporter, redis-exporter.
- Migrations applied: `events` with `stored_at`, and the S3-F4 tables `tenants`, `tenant_config`, `outbox` (with `attempts`). The preflight checks `events.stored_at` and `outbox.attempts`.
- Nothing listening on :8000 (ingest-api), :8001 to :8003 (consumer-sinks), :8020 (admin-api) or :8021 (outbox-relay). The preflight stops with a message if something is. Prometheus already scrapes all of these ports.
- All four services and the fault injector built: `pnpm --filter @eventpulse/ingest-api build`, `pnpm --filter @eventpulse/consumer-sink build`, `pnpm --filter @eventpulse/admin-api build`, `pnpm --filter @eventpulse/outbox-relay build`. The preflight also checks that `packages/fault-injector/dist` has the Stage 3 crash points. Each service needs its `.env` (`DATABASE_URL` for the sink, admin-api and relay).
- What `run.sh` starts per repeat, every one with `node --env-file=.env dist/main.js` under `taskset`:
  - ingest-api (cpus 0,6): acks=all, idempotent producer, key = event_id, `IDEM_ENABLED=true`, `IDEM_TTL_S=3600`, `IDEM_INFLIGHT_TTL_S=30` (the default, written out), one API key `c3key` for tenant `c3-t1`. Before every api cell it is restarted with `DEBUG_FAULTS=true FAULTS=<point>@<RATE x CRASH_AT_S>`.
  - 3 consumer-sinks (cpus 1, 7 and 1): the real sink (`SINK_DEDUP=true`, `INSERT ... ON CONFLICT (tenant_id, event_id) DO NOTHING`), 500-row chunks, 2 partitions in parallel per sink, session timeout 6 s, heartbeat 1 s, rebalance timeout 8 s, `DEBUG_FAULTS=true` (it only opens `POST /debug/faults`; nothing is armed until `run.sh` arms it).
  - admin-api (:8020, cpus 5,11): `ADMIN_API_KEY=c3admin`, `CONFIG_TOPIC=c3-config-r<n>`, `OUTBOX_NOTIFY=true`.
  - outbox-relay (:8021, cpus 5,11): `RELAY_MODE=single` (one active relay, advisory lock), `RELAY_BATCH_SIZE=100`, `RELAY_POLL_MS=200`, LISTEN on, `RELAY_TOPICS=c3-config-r<n>` (it publishes nothing else), `DEBUG_FAULTS=true`.
- `run.sh` unsets all these variables from my shell first, so a run does not depend on my shell.
- Pinning (CPU ids): ingest-api 0,6 | consumer-sinks 1, 7, 1 | Kafka brokers 2,8,3,9 | k6 4,10 | Prometheus, Grafana, exporters, schema registry, Postgres, Redis, admin-api and outbox-relay 5,11. The container cpusets are moved with `docker update` and put back when the script ends.

## 2. Run configuration

The variable is the **crash point**. A cell = one crash point. The load is the same in every cell:

- **Events lane:** k6 `constant-arrival-rate`, 500 events/s for 60 s = 30,000 events (event i = 0 .. 29,999), 5 s of spare arrival slots that send nothing. The client retries the same event (same `event_id`, which is the idempotency key) on a network error, 409 or 503, every 0.25 s (1 s after a 409), for up to 120 s. Final outcome per event in `resp_202` / `resp_503` / `resp_other`.
- **Config lane:** 20 `PUT /v1/admin/tenants/<t>/config` per second, round-robin over tenants `c3-cfg-1` .. `c3-cfg-10` (created by `run.sh` if missing).
- `event_id` = `<RUN_ID>-0000-4000-8000-<i in 12 hex digits>`; RUN_ID = `c3` + repeat + point number + 4 hex digits of the start time. Every cell has its own RUN_ID.

| Crash point | Process killed | How it is armed | What has happened at the crash |
|---|---|---|---|
| `api:before-produce` | ingest-api | at start, `FAULTS=...@10000` (the 10,000th request reaching it, about 20 s in) | key in progress, event not produced |
| `api:after-produce-before-complete` | ingest-api | same | event acked by Kafka, key still in progress |
| `api:after-complete-before-response` | ingest-api | same | key done, no 202 sent |
| `consumer:before-parse` | consumer-sink 1 | `POST :8001/debug/faults` at 20 s, fires on its next chunk | chunk fetched, nothing parsed |
| `consumer:before-insert` | consumer-sink 1 | same | BEGIN sent, INSERT not sent |
| `consumer:after-insert-before-commit` | consumer-sink 1 | same | INSERT done, COMMIT not sent |
| `consumer:after-db-commit` | consumer-sink 1 | same | rows committed, Kafka offset not committed |
| `consumer:after-offset-commit` | consumer-sink 1 | same | rows and offset committed (control) |
| `relay:after-publish-before-mark` | outbox-relay | `POST :8021/debug/faults` at 20 s, fires on its next batch | batch acked by Kafka, `published_at` not set |

- The killed process is restarted at once, without the fault. `run.sh` measures `down_s` (kill to: API `/readyz` 200, sink assigned partitions, relay holds the lock) and `caught_s` (kill to: events lag <= 250, or the outbox <= 20 unpublished rows; for the API it is the client's slowest time to 202).
- Each repeat has its own topics (`c3-events-r<n>` and `c3-config-r<n>`, 6 partitions, RF 3, min ISR 2) and consumer group, and starts the 6 processes once. The point order rotates per repeat.
- After each cell: wait until the events lag is 0 and the config outbox has no unpublished row, then audit both lanes and write one line to `crash.tsv`.
- 9 points x 3 repeats = 27 cells, no probe runs. About 48 minutes.

| Variable | Default | Meaning |
|---|---|---|
| `POINTS` | the 9 points above | crash points to run (any of `api:*`, `consumer:*`, `relay:*` in `packages/fault-injector/src/points.ts`) |
| `REPEATS` | 3 | repeats of every point |
| `RATE` | 500 | events/s |
| `SEND_S` | 60 | seconds of sending (N_EVENTS = RATE x SEND_S) |
| `CRASH_AT_S` | 20 | when the crash is armed |
| `CONFIG_RATE` | 20 | config PUTs/s (0 = no config lane) |
| `CONFIG_TENANTS_N` | 10 | tenants of the config lane |
| `IDEM_INFLIGHT_TTL_S` | 30 | API inflight TTL |
| `RETRY_MAX_S` | 120 | client gives up on an event after this |
| `BATCH` | 500 | sink chunk size |
| `PARTITIONS` | 6 | partitions of both topics |
| `CRASH_WAIT_S` | 30 | no crash within this after arming = NO_CRASH |
| `RECOVER_TIMEOUT_S` | 120 | max wait for "caught up" |
| `LAG_OK` | RATE / 2 | lag that counts as caught up |
| `DRAIN_TIMEOUT_S` | 300 | max wait for lag 0 after a cell |
| `GAP_S` | 10 | quiet seconds between cells |
| `RESULTS_NAME` | c3-crash-matrix | results folder |
| `DRY_RUN` | 0 | 1 = print the plan only |

What lands in `results/<RESULTS_NAME>/`:

- `crash.tsv`: one line per cell, the crash matrix of this experiment:
  - `status` (ok, NO_CRASH, K6_FAILED, DRAIN_TIMEOUT, SQL_FAILED), `crashed` (the fault line `[fault] CRASH_AT=<point>` was in the process log), `crash_rows` (rows of the chunk or batch at the crash, from that line).
  - client (k6 lap JSON): `sent`, `accepted` (final 202s), `replayed` (202 with `Idempotent-Replayed: true`), `retried` (events that needed more than one attempt), `gave_up`, `dropped` (k6 dropped iterations), `client_recover_p95_ms` / `client_recover_max_ms` (time to 202 of the retried events).
  - Kafka: `kafka_added` (log-end offsets of the events topic, after - before), `dup_produced` = kafka_added - sent.
  - sink counters (after - before, a restarted sink counted from 0): `sink_dup_redelivered`, `sink_dup_reprocessed` (`ep_sink_duplicates_total` by cause), `reprocessed_msgs`, `conflicts`.
  - storage (`sql/audit.sql`): `rows`, `distinct_n`, `stored_twice`, `missing`, `extra`, `pipe_p99_s`, `pipe_max_s` (stored_at - received_at).
  - config lane: `cfg_rows` (outbox rows of the cell), `cfg_unpublished`, `cfg_attempts_gt1`, `cfg_on_topic` (cell rows whose event_id is on the topic), `cfg_dups` (extra copies on the topic), `cfg_lost` (cell rows not on the topic), `cfg_puts` (k6 PUTs), `relay_republished` (`ep_outbox_republished_total` delta).
  - recovery: `down_s`, `caught_s`, `max_lag` (consumer cells), `drain_s`.
- `summary.tsv`: one line per cell from the shared `analyze.py` (latency of attempts, final outcomes, dropped iterations, row audit) plus `point`, `repeat`, `crashed`.
- `runs.tsv`: testid, phase (= point), start and end epoch, status; plus one `<testid>-kill` line per cell at the kill instant.
- `captures/`: `r<n>.server.out`, `r<n>.sink<k>.out`, `r<n>.admin.out`, `r<n>.relay.out` (stdout and stderr of every process, fault lines included), `<testid>.k6.out` (runner output), `r<n>.cfg-ids.txt` and `r<n>.cfg-topic.txt` (the last config audit's inputs), `redis.txt`.
- `env.txt`: git commit, versions, settings, pinning, env of every service.

## 3. Instrumentation needed

No server code was changed for C3. The fault injector, the crash points, `POST /debug/faults` (sink, relay) and every server metric below exist already (S3-F1 to S3-F4). The k6 metrics marked below are new.

- prom-client defaults used: `process_start_time_seconds` (restarts), `nodejs_eventloop_lag_p99_seconds`.
- Custom server metrics used:
  - ingest-api: `ep_idem_requests_total{result}`, `ep_kafka_messages_acked_total`.
  - consumer-sink: `ep_sink_duplicates_total{cause}` (`reprocessed`, `redelivered`), `ep_sink_reprocessed_messages_total{partition}`, `ep_sink_conflicting_duplicates_total`, `ep_sink_rows_inserted_total`, `ep_sink_rows_attempted_total`, `ep_consumer_lag{partition}`, `ep_consumer_rebalances_total`, `ep_consumer_partitions_revoked_total`, `ep_consumer_db_write_seconds_bucket`.
  - outbox-relay: `ep_outbox_published_total`, `ep_outbox_republished_total`, `ep_outbox_unpublished`, `ep_outbox_oldest_unpublished_age_seconds`, `ep_outbox_relay_is_leader` (read by `run.sh`, not on the dashboard).
- k6 metrics used:
  - `k6_http_req_duration_seconds` (native histogram), `k6_resp_202_total`, `k6_resp_503_total`, `k6_resp_other_total`, `k6_dropped_iterations_total`, `k6_vus`, `k6_vus_max`.
  - ADDED BY C3, in `loadtests/k6/stage-3/C3/script.js` (they exist in Prometheus only after a k6 run): `k6_c3_attempts_total{kind}`, `k6_c3_replayed_total`, `k6_c3_retried_total`, `k6_c3_recover_ms` (trend), `k6_c3_gave_up_total`, `k6_c3_sent_total`, `k6_c3_config_put_total{status}`.
- Exporters used: `pg_stat_database_xact_commit` (job `postgres`).
- node_exporter metrics used: `node_cpu_seconds_total`.
- Not Prometheus: `sql/audit.sql` (events of one RUN_ID), the `outbox` table, topic log-end offsets (`kafka-get-offsets.sh`), the config topic's `event_id` headers (`kafka-console-consumer.sh`), and the fault lines in the process logs.

## 4. Grafana panels

`[w]` = `$__rate_interval`. Job filters are left out.

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | Sink duplicates by cause | `sum by (cause)(increase(ep_sink_duplicates_total[w]))` | reprocessed (consumer crashes) vs redelivered (API produced twice) |
| 1.2 | Rows inserted vs attempted | `sum(rate(ep_sink_rows_inserted_total[w]))`, same for `_attempted_` | the dip and catch-up; attempted > inserted = duplicates |
| 1.3 | Client accepted and given up | `sum(rate(k6_resp_202_total[w]))`, `sum(increase(k6_c3_gave_up_total[w]))` | gave up must be 0 |
| 1.4 | Outbox published vs republished | `sum(increase(ep_outbox_published_total[w]))`, `..._republished_total` | republished only after a relay crash |
| 2.1 | Process uptime | `time() - process_start_time_seconds{job=~"eventpulse-nodejs\|eventpulse-consumer-sink\|eventpulse-outbox-relay"}` | which process restarted, and when |
| 2.2 | Client failed attempts by kind | `sum by (kind)(increase(k6_c3_attempts_total[w]))` | network (API down), 409 (stranded keys), 503 |
| 2.3 | API idempotency results | `sum by (result)(rate(ep_idem_requests_total[w]))` | new, replayed, in_progress |
| 2.4 | Client recovery p50/p99/max | `histogram_quantile(q, sum(rate(k6_c3_recover_ms[w])))` | restart time vs inflight TTL |
| 2.5 | Replayed 202s | `sum(increase(k6_c3_replayed_total[w]))` | answers lost, work not redone |
| 2.6 | Consumer lag per sink | `sum by (instance)(ep_consumer_lag)` | the partitions without an owner |
| 2.7 | Messages processed again | `sum by (partition)(increase(ep_sink_reprocessed_messages_total[w]))` | which partitions were reprocessed |
| 2.8 | Rebalances and revoked partitions | `sum(increase(ep_consumer_rebalances_total[w]))`, `..._partitions_revoked_total` | the group reacting to a crash |
| 2.9 | Outbox backlog | `max(ep_outbox_unpublished)`, `max(ep_outbox_oldest_unpublished_age_seconds)` | the config lane while the relay is down |
| 2.10 | Records into Kafka vs accepted | `sum(rate(ep_kafka_messages_acked_total[w]))`, `sum(rate(k6_resp_202_total[w]))` | acks above accepted = produced twice |
| 3.1 | CPU busy per pinned group | `1 - avg(rate(node_cpu_seconds_total{mode="idle",cpu=~"$cpu_<group>"}[w]))` | api, sinks, brokers, infra, k6 |
| 3.2 | Sink DB write p99 | `histogram_quantile(0.99, sum by (le)(rate(ep_consumer_db_write_seconds_bucket[w])))` | catch-up chunks |
| 3.3 | Postgres commits/s | `sum(rate(pg_stat_database_xact_commit[w]))` | chunk and outbox transactions |
| 3.4 | Event-loop lag p99 | `max by (job)(nodejs_eventloop_lag_p99_seconds)` | API and sinks |
| 4.1 | k6 attempt latency by point | `histogram_quantile(q, sum by (point)(rate(k6_http_req_duration_seconds[w])))` | API cost per cell |
| 4.2 | k6 dropped iterations | `sum by (testid)(increase(k6_dropped_iterations_total[w]))` | must be 0 |
| 4.3 | k6 VUs in use | `max(k6_vus)`, `max(k6_vus_max)` | headroom during an API restart (max 2500) |
| 4.4 | k6 CPU busy | node CPU on `$cpu_k6` | under 70 % |
| 4.5 | Config PUTs by status | `sum by (status)(rate(k6_c3_config_put_total[w]))` | all 200 |
| 4.6 | k6 final outcomes | `rate(k6_resp_202_total[w])`, `_503_`, `_other_` | all 202 |

Verify in Grafana Explore after a run:

```promql
sum by (point, kind) (k6_c3_attempts_total)
sum by (instance, cause) (ep_sink_duplicates_total{job="eventpulse-consumer-sink"})
changes(process_start_time_seconds{job=~"eventpulse-nodejs|eventpulse-consumer-sink|eventpulse-outbox-relay"}[1h])
```

## 5. Run it

```bash
cd loadtests/k6/stage-3/C3
DRY_RUN=1 ./run.sh                                                                          # (a) print the plan, run nothing
POINTS="consumer:after-db-commit api:after-produce-before-complete" REPEATS=1 \
  RESULTS_NAME=c3-trial ./run.sh                                                            # (b) trial, about 5 min (never quote its numbers)
./run.sh                                                                                    # (c) the full experiment, about 48 min
POINTS="relay:after-publish-before-mark relay:before-publish relay:after-mark-before-commit" \
  RESULTS_NAME=c3-relay ./run.sh                                                            # (d) only some points (here all relay points)
RATE=1000 RESULTS_NAME=c3-rate1000 ./run.sh                                                 # (e) the same matrix at a higher rate
```

A single cell by hand, when the API, the sinks, admin-api and the relay are already running on topics I created (the sinks and the relay with `DEBUG_FAULTS=true`):

```bash
cd loadtests/k6
RESULTS_NAME=c3-manual LABEL=c3-manual SCRIPT=stage-3/C3/script.js RUN_ID=c3f00001 POINT=consumer:after-db-commit \
  N_EVENTS=30000 RATE=500 DURATION=65s RETRY_MAX_S=120 CONFIG_RATE=20 CONFIG_TENANTS=c3-cfg-1,c3-cfg-2 \
  ADMIN_URL=http://localhost:8020 ADMIN_KEY=c3admin API_KEY=c3key ROUTE=/healthz K6_CPUS=4,10 ./runner.sh &
sleep 20; curl -X POST -H 'content-type: application/json' -d '{"faults":"consumer:after-db-commit"}' localhost:8001/debug/faults
```

then restart the killed sink by hand, wait for lag 0, and audit:

```bash
docker exec -i ep-postgres psql -U eventpulse -d eventpulse -X -q -tA -F $'\t' -v ON_ERROR_STOP=1 \
  -v tenant=c3-t1 -v lo=c3f00001-0000-0000-0000-000000000000 -v hi=c3f00001-ffff-ffff-ffff-ffffffffffff \
  -v n=30000 -f - < stage-3/C3/sql/audit.sql
```

To watch during a run, in other terminals:

```bash
watch -n1 'docker exec ep-kafka1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka1:19092 --describe --all-groups | grep c3-'
tail -F loadtests/k6/stage-3/C3/results/c3-crash-matrix/captures/r1.*.out | grep --line-buffered '\[fault\]'
watch -n2 'for p in 8001 8002 8003; do curl -s localhost:$p/metrics | grep ^ep_sink_duplicates_total; done'
```

Results: `results/<RESULTS_NAME>/` inside this folder: `crash.tsv`, `summary.tsv`, `runs.tsv`, `env.txt`, `captures/`, and the k6 lap JSONs under `<timestamp>/`.

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc.
- Processes: starts the ingest-api, 3 consumer-sinks, admin-api and outbox-relay; **SIGKILLs one of them per cell on purpose** (through the fault injector inside that process) and restarts it; stops all of them (SIGTERM, then SIGKILL after 5 to 10 s) at the end of each repeat and on exit.
- Kafka topics: creates `c3-events-r<n>` and `c3-config-r<n>` (deleting them first if they exist) and deletes them at the end of the repeat. The consumer groups `c3-r<n>-<epoch>` and the console consumer's `console-consumer-*` groups stay registered in Kafka (empty).
- Postgres: inserts tenants `c3-cfg-1` .. `c3-cfg-10` if missing; adds 30,000 rows per cell to `events` (tenant `c3-t1`, 810,000 rows for the full run), about 1,300 versions per cell to `tenant_config` and the same number of rows to `outbox` (the relay's retention deletes published rows after 7 days), and rows to `sink_offsets`. Nothing is deleted by the script. The audit queries are read-only.
- Redis: one idempotency key per event, expiring after the 1 h TTL.
- Container cpusets: `docker update --cpuset-cpus` on the brokers, Postgres, Redis, schema registry and the monitoring containers. They are put back in the EXIT trap (also on Ctrl+C). `KEEP_PINNING=1` leaves them pinned.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-3/C3 - Crash at every step.json`](../../../../infra/observability/dashboards/stage-3/C3%20-%20Crash%20at%20every%20step.json) (spec: `dashboard.spec.json` in this folder, built with the skill's `gen_dashboard.py`). Import: Grafana, Dashboards, New, Import, upload the JSON, pick the Prometheus datasource.

Zoom to one cell with its epochs in `runs.tsv`; the `<testid>-kill` line marks the crash instant. Read the rows in order: row 1 (were duplicates only processed, never stored, and was anything lost), row 2 (which process died, what the client and the group saw, how long it took to recover), row 3 (what the restart and catch-up cost), row 4 (is the cell valid: dropped iterations 0, VUs under the max, config PUTs all 200, k6 CPU under 70 %). The exact per-cell numbers (duplicates produced, stored twice, missing, recovery) are in `crash.tsv`, not in Grafana.
