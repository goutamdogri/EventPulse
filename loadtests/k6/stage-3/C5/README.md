# C5 Redis loss and failure policy

Why this experiment and what I expect: see notebook/stage-3/experiments/C5/Explanation.md

## 1. Run the server

`run.sh` starts everything it needs itself. The only things I start by hand are the stack, the toxiproxy proxies and the builds:

- Docker stack up (`docker compose -f infra/compose/docker-compose.yml -f infra/compose/docker-compose.kafka.yml up -d`): 3 Kafka brokers (`ep-kafka1..3`), Postgres (`ep-postgres`), Redis (`ep-redis`, `maxmemory 1gb`, `noeviction`, `appendonly no`, `save ""`: no persistence), toxiproxy (`ep-toxiproxy`), Prometheus, Grafana, node_exporter, kafka-exporter, postgres-exporter, redis-exporter.
- Toxiproxy proxies created: `make toxiproxy`. C5 uses the proxy `redis` (`localhost:16379` -> `redis:6379`). The preflight checks it exists, points at `redis:6379` and has no toxics.
- Migrations applied (`events` with primary key `(tenant_id, event_id)`, and `sink_offsets`).
- Nothing listening on :8000 (ingest-api) or :8001 to :8003 (consumer-sinks).
- Both services built **after the C5 change**: `pnpm --filter @eventpulse/ingest-api build` and `pnpm --filter @eventpulse/consumer-sink build`. The preflight checks the API's `dist/` for `ep_idem_breaker_state`.
- The ingest-api is started by `run.sh` with `node --env-file=.env dist/main.js` under `taskset`, **once per cell** (the policy is read at startup, and a fresh process starts with a closed breaker). Settings in `run.sh`: acks=all, idempotent producer, key = event_id, one API key `c5key` for tenant `c5-t1`, `IDEM_ENABLED=true`, `IDEM_TTL_S=600`, `REDIS_URL=redis://localhost:16379/0` (through toxiproxy in every cell), `REDIS_COMMAND_TIMEOUT_MS=50`, `REDIS_CONNECT_TIMEOUT_MS=1000`, `IDEM_BREAKER_FAILURES=5`, `IDEM_BREAKER_COOLDOWN_MS=2000` (all four are the config defaults, written out so `env.txt` records them), and `IDEM_FAILURE_POLICY=open|closed` per cell. `run.sh` unsets all of these from my shell first, because variables already set win over `--env-file`.
- The 3 consumer-sinks run with `SINK_DEDUP=true` (`INSERT ... ON CONFLICT (tenant_id, event_id) DO NOTHING`) for the whole repeat.
- A cell only starts when the API reports `ep_idem_redis_connected 1` (Redis is not part of `/readyz`).
- Pinning (CPU ids): ingest-api 0,6 | consumer-sinks 1, 7 and 1 | Kafka brokers 2,8,3,9 | k6 4,10 | Prometheus, Grafana, exporters, Postgres, Redis and toxiproxy 5,11. The container cpusets are moved with `docker update` and put back when the script ends.

## 2. Run configuration

The variables are the **fault** (4 levels) and the **failure policy** (2 levels): 8 cells per repeat. Each cell is one k6 pass:

| Fault | What `run.sh` does, starting `FAULT_AT_S` (30 s) after the API saw the first request |
|---|---|
| `flush` | `redis-cli FLUSHALL`. Instant. Its "during" window is the `RETRY_LAG_S` (10 s) after it |
| `kill` | `docker kill ep-redis`, wait `FAULT_S` (30 s), `docker start ep-redis`, wait for `PING` |
| `slow` | toxiproxy `latency` toxic of `SLOW_MS` (20 ms) on the replies of proxy `redis`, for `FAULT_S`, then removed |
| `timeout` | the same toxic with `TIMEOUT_MS` (200 ms), for `FAULT_S`, then removed |

- One pass: `constant-arrival-rate`, 1000 req/s for 90 s. Every 5th slot is a **retry**: exactly the same request (same event_id, same body) as the new event sent 10 s earlier. The other 4 slots are **new** events. During the first 10 s the retry slots send nothing (nothing to retry yet). Per pass: 72,000 new events and 16,000 retries.
- `run.sh` takes a snapshot of every API and sink counter at 4 moments: before k6, fault on, fault off (for `kill`: Redis answers `PING` again), after the drain. So every cell is split into before / during / after.
- After the fault: `run.sh` polls the API's `/metrics` every 0.1 s until `ep_idem_redis_connected` is 1 and `ep_idem_breaker_state` is 0. That time is `recover_s`.
- Every cell has its own RUN_ID (`c5` + repeat + cell + 4 hex digits of the start time) as the first block of every event_id, so cells never share Redis keys or rows. Every repeat has its own topic (`c5-events-r<n>`, 6 partitions, RF 3, min ISR 2) and consumer group.
- The policy order flips on every other repeat (open first on repeats 1 and 3, closed first on repeat 2).
- 3 repeats x 8 cells = 24 passes, about 52 minutes.

| Variable | Default | Meaning |
|---|---|---|
| `RATE` | `1000` | req/s of every pass (new + retries) |
| `DURATION_S` | `90` | length of a pass |
| `RETRY_EVERY` | `5` | one retry every 5 slots (20 % of the traffic) |
| `RETRY_LAG_S` | `10` | a retry re-sends the new event of 10 s earlier. `RETRY_LAG_S x RATE` must be a multiple of `RETRY_EVERY` |
| `FAULT_AT_S` | `30` | when the fault starts (must be > `RETRY_LAG_S`) |
| `FAULT_S` | `30` | how long kill / slow / timeout last |
| `FAULT_LIST` | `flush kill slow timeout` | faults to run, in this order (not `FAULTS`: that is the services' fault-injector variable) |
| `POLICIES` | `open closed` | policies; the order flips every other repeat |
| `SLOW_MS` / `TIMEOUT_MS` | `20` / `200` | latency of the two toxics |
| `IDEM_TTL_S` | `600` | window of a done key, passed to the API |
| `REPEATS` | `3` | repeats |
| `BATCH` | `500` | rows per chunk in the sink |
| `GAP_S` | `10` | quiet seconds after each cell |
| `RECOVER_TIMEOUT_S` | `30` | longest wait for the API to use Redis again |
| `DRAIN_TIMEOUT_S` | `300` | longest wait for lag 0 after a pass |
| `RESULTS_NAME` | `c5-redis-loss` | results folder |
| `DRY_RUN` | `0` | `1` prints the plan and runs nothing |

The script refuses a pass too short to hold the fault plus one retry lag plus 10 s (`FAULT_AT_S + FAULT_S + RETRY_LAG_S + 10 <= DURATION_S`).

Files written:

- `cells.tsv`: one line per cell. Columns:
  - `t_first`, `t_fault_on`, `t_fault_off`: epochs (ms precision) of the first request, fault start and fault end. `outage_s` = off - on (0 for flush). `recover_s`: fault end until the API uses Redis again.
  - `status`: `ok`, `FAILED` (k6 exit code), `DRAIN_TIMEOUT`, `NOT_RECOVERED`, `NO_TRAFFIC`, `REDIS_AUTORESTARTED` (Docker restarted the killed Redis by itself, so the outage was shorter than planned).
  - k6: `sent_new`, `new_ok`, `new_refused` (503 on a first attempt), `sent_retry`, `retry_ok`, `retry_refused`, `replayed` (202 with `Idempotent-Replayed: true`).
  - `rows`: rows of the cell in `events`. `audit`: `ok` if `new_ok <= rows <= sent_new` (every accepted first attempt is stored, nothing extra), else `MISMATCH`.
  - API, whole cell: `idem_new`, `idem_replayed`, `idem_in_progress`, `fail_open`, `fail_closed`, `http503_idem` (`ep_http_503_total{reason="idempotency_unavailable"}`), `complete_err`, `complete_lost`, `redis_errors`, `acked`.
  - API, split: `fail_open_during`, `fail_closed_during` (fault on to fault off), `fail_open_after`, `fail_closed_after` (fault off to the end: the reconnect tail).
  - Kafka and sinks: `kafka_added` (records added to the topic, from the log-end offsets), `consumed` (records the sinks read before dedup), `inserted`, `dups_before`, `dups_during`, `dups_after`, `dups` (`ep_sink_duplicates_total`, all causes), `conflicts`, `drain_s`.
- `summary.tsv`: one line per pass from the shared `analyze.py` (latency and errors, plus `fault`, `policy`, `repeat`, `new_refused`, `retry_refused`, `replayed`, `fail_open`, `kafka_added`, `rows`, `dups`, `audit`, `recover_s`). The verdict column treats 503 as an error, so closed cells with kill or timeout are expected to show an error verdict.
- `captures/<testid>.txt`: Redis `dbsize` and proxy state at the start, fault on/off times, breaker and connection gauges at fault off, rows and Redis memory at the end. `captures/r<n>.server.out` and `r<n>.sink<k>.out`: stdout of the API and of each sink.

## 3. Instrumentation needed

- prom-client defaults used: `nodejs_eventloop_lag_p99_seconds`.
- Custom server metrics used:
  - ingest-api: `ep_idem_requests_total{result}`, `ep_idem_redis_latency_seconds_bucket{op,ok}`, `ep_idem_redis_errors_total{op}`, `ep_idem_complete_failures_total{reason}`, `ep_http_503_total{reason}`, `ep_kafka_messages_acked_total`, `http_requests_total{route}` (used by `run.sh` to find the first request), `http_requests_in_flight`.
  - `ep_idem_redis_connected` (gauge, 1 = the ioredis client is `ready`): ADDED BY C5, in `services/ingest-api/src/observability/metrics.service.ts`.
  - `ep_idem_breaker_state` (gauge, 0 closed, 1 open, 2 half-open, -1 disabled): ADDED BY C5, same file. Before C5 both values were only on `/debug/stats`.
  - consumer-sink: `ep_consumer_messages_consumed_total`, `ep_sink_rows_inserted_total`, `ep_sink_duplicates_total{cause}`, `ep_sink_conflicting_duplicates_total`, `ep_consumer_db_write_seconds_bucket`.
- k6 metrics used (exist in Prometheus only after a k6 run):
  - `k6_http_req_duration_seconds` (native histogram, tags `window`, `kind`, `fault`, `policy`), `k6_resp_202_total`, `k6_resp_503_total`, `k6_resp_other_total`, `k6_dropped_iterations_total`.
  - ADDED BY C5 in `loadtests/k6/stage-3/C5/script.js`: `k6_c5_new_sent_total`, `k6_c5_new_ok_total`, `k6_c5_new_refused_total`, `k6_c5_retry_sent_total`, `k6_c5_retry_ok_total`, `k6_c5_retry_refused_total`, `k6_c5_replayed_total`.
- Exporters used: `redis_db_keys{db}`, `redis_up`, `redis_memory_used_bytes`, `redis_evicted_keys_total` (job `redis`).
- node_exporter metrics used: `node_cpu_seconds_total`.

## 4. Grafana panels

`[w]` = `$__rate_interval`. Job filters are left out.

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | API idempotency outcome | `sum by (result)(rate(ep_idem_requests_total[w]))` | new / replayed / fail_open / fail_closed over the pass |
| 1.2 | Ingest availability | `sum by (policy)(rate(k6_resp_202_total[w]))`, same for `_503_`, `sum(rate(k6_resp_other_total[w]))` | what the clients saw |
| 1.3 | Records reaching Kafka vs rows stored | `sum(rate(ep_kafka_messages_acked_total[w]))`, `sum(rate(ep_sink_rows_inserted_total[w]))` | the gap is duplicate copies |
| 1.4 | Sink duplicates | `sum by (cause)(rate(ep_sink_duplicates_total[w]))` | copies stopped by the primary key |
| 1.5 | k6 latency p50/p99 by window | `histogram_quantile(0.99, sum by (window)(rate(k6_http_req_duration_seconds[w])))` and 0.5 | client cost of each fault |
| 2.1 | Redis client connected and breaker state | `max(ep_idem_redis_connected)`, `max(ep_idem_breaker_state)` | when the API stopped and restarted using Redis |
| 2.2 | Redis op latency p99 | `histogram_quantile(0.99, sum by (op,ok,le)(rate(ep_idem_redis_latency_seconds_bucket[w])))` | slow vs timed out vs failed fast |
| 2.3 | Redis errors and 503 by reason | `sum by (op)(rate(ep_idem_redis_errors_total[w]))`, `sum by (reason)(rate(ep_http_503_total[w]))` | calls that failed vs requests that hit the policy |
| 2.4 | Redis keys and Redis up | `sum(redis_db_keys{db="db0"})`, `max(redis_up)` | flush and kill emptying Redis |
| 2.5 | Retries: answered from Redis vs produced again | `sum(rate(k6_c5_retry_ok_total[w]))`, `k6_c5_replayed_total`, `k6_c5_retry_refused_total` | client-side duplicate count |
| 2.6 | Keys that could not be marked done | `sum by (reason)(increase(ep_idem_complete_failures_total[w]))` | produced events left without a key |
| 3.1 | CPU busy per pinned group | `1 - avg(rate(node_cpu_seconds_total{mode="idle",cpu=~"$cpu_<group>"}[w]))` | api, sinks, brokers, infra |
| 3.2 | API requests in flight | `max(http_requests_in_flight)` | Little's law under the slow toxic |
| 3.3 | Event-loop lag p99 | `max by (job)(nodejs_eventloop_lag_p99_seconds)` | API and sinks |
| 3.4 | Redis memory used | `max(redis_memory_used_bytes)` | keys of the cells, drops at flush and kill |
| 3.5 | Sink DB write p99 | `histogram_quantile(0.99, sum by (le)(rate(ep_consumer_db_write_seconds_bucket[w])))` | cost of duplicate chunks |
| 4.1 | k6 sent (new vs retry) | `sum(rate(k6_c5_new_sent_total[w]))`, `k6_c5_retry_sent_total` | 800/s and 200/s |
| 4.2 | k6 dropped iterations | `sum by (testid)(increase(k6_dropped_iterations_total[w]))` | must be 0 |
| 4.3 | k6 CPU busy | node CPU on `$cpu_k6` | under 70 % |
| 4.4 | 503 not caused by Redis (stat) | `sum(increase(ep_http_503_total{reason!="idempotency_unavailable"}[$__range]))` | must be 0 |
| 4.5 | Redis evictions (stat) | `sum(increase(redis_evicted_keys_total[$__range]))` | must be 0 |
| 4.6 | Conflicting duplicates (stat) | `sum(increase(ep_sink_conflicting_duplicates_total[$__range]))` | must be 0 |

Verify in Grafana Explore after a run:

```promql
count by (fault, policy) (k6_c5_new_sent_total)
max by (job) (ep_idem_breaker_state)
```

## 5. Run it

```bash
make toxiproxy                                                                   # once after the stack is up
cd loadtests/k6/stage-3/C5
DRY_RUN=1 ./run.sh                                                               # (a) print the plan, run nothing
FAULT_LIST=kill POLICIES=open REPEATS=1 RESULTS_NAME=c5-trial ./run.sh           # (b) one cell, about 2.5 min (never quote its numbers)
./run.sh                                                                         # (c) the full experiment, about 52 min
FAULT_LIST="kill timeout" FAULT_S=5 RESULTS_NAME=c5-short-outage ./run.sh        # (d) outages shorter than the retry lag
```

A single pass by hand through the shared runner, with an ingest-api (started with `REDIS_URL=redis://localhost:16379/0` and the policy I want) and sinks already running on a topic I created. The fault is then applied by hand (commands below):

```bash
cd loadtests/k6
RESULTS_NAME=c5-manual LABEL=c5-manual-p1 SCRIPT=stage-3/C5/script.js RUN_ID=c5f00001 BASE_MS=$(date +%s000) \
  FAULT=kill POLICY=open RATE=1000 DURATION=90s API_KEY=c5key ROUTE=/healthz K6_CPUS=4,10 ./runner.sh
```

The faults by hand, and how to undo each:

```bash
docker exec ep-redis redis-cli FLUSHALL                                     # flush (nothing to undo)
docker kill ep-redis; sleep 30; docker start ep-redis                       # kill and restart
curl -s -X POST localhost:8474/proxies/redis/toxics -H 'Content-Type: application/json' \
  -d '{"name":"c5_latency","type":"latency","stream":"downstream","toxicity":1.0,"attributes":{"latency":200,"jitter":0}}'
curl -s -X DELETE localhost:8474/proxies/redis/toxics/c5_latency            # remove the toxic
curl -s localhost:8474/proxies/redis | jq '.toxics'                         # must be []
```

To watch during a run, in another terminal:

```bash
watch -n1 'curl -s localhost:8000/metrics | grep -E "^ep_idem_(requests_total|redis_connected|breaker_state)|^ep_http_503_total"'
watch -n2 'docker exec ep-redis redis-cli dbsize; curl -s localhost:8474/proxies/redis | jq -c .toxics'
watch -n2 'for p in 8001 8002 8003; do curl -s localhost:$p/metrics | grep "^ep_sink_duplicates_total"; done'
```

Results: `results/<RESULTS_NAME>/` inside this folder: `cells.tsv`, `summary.tsv`, `runs.tsv` (testid, fault/policy, start and end epoch, status), `env.txt`, `captures/`, and the k6 lap JSONs under `<timestamp>/`.

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc.
- **Redis**: `FLUSHALL` in every flush cell. It empties every database of `ep-redis`, not only this experiment's keys (test database 15 included). `docker kill ep-redis` and `docker start ep-redis` in every kill cell: Redis has no persistence, so it also comes back empty. If the script stops while Redis is down, the EXIT trap runs `docker start ep-redis`.
- **Toxiproxy**: adds the toxic `c5_latency` to proxy `redis` in slow and timeout cells and deletes it after `FAULT_S`. The EXIT trap deletes it and re-enables the proxy whatever state the script stopped in (also on Ctrl+C). The proxy itself is never deleted.
- Kafka topics: creates `c5-events-r<n>` (deletes it first if it exists) and deletes it at the end of the repeat. The consumer groups `c5-r<n>-<epoch>` stay registered in Kafka (empty).
- Postgres: adds up to 72,000 rows per cell to `events` (tenant `c5-t1`) and rows to `sink_offsets`. Nothing is deleted.
- Processes: starts the ingest-api (once per cell) and 3 consumer-sinks (once per repeat) and stops them; on exit it also stops the k6 process tree it started.
- Container cpusets: `docker update --cpuset-cpus` on the brokers, Postgres, Redis, toxiproxy and the monitoring containers. They are put back in the EXIT trap. `KEEP_PINNING=1` leaves them pinned.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-3/C5 - Redis loss and failure policy.json`](../../../../infra/observability/dashboards/stage-3/C5%20-%20Redis%20loss%20and%20failure%20policy.json) (spec: `dashboard.spec.json` in this folder, built with the skill's `gen_dashboard.py`). Import: Grafana, Dashboards, New, Import, upload the JSON, pick the Prometheus datasource.

Zoom to one cell with the epochs in `runs.tsv`; the fault on/off epochs are in `cells.tsv`. Read the rows in order: row 1 (did clients get 202 or 503, did duplicates reach Kafka, did storage stay at one row per event), row 2 (what the API knew about Redis and when it started using it again), row 3 (where the cost of the duplicates landed), row 4 (is the cell valid: dropped iterations 0, other 503s 0, evictions 0, conflicts 0, k6 CPU under 70 %).
