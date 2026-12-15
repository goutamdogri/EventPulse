# C7 Concurrent identical requests

Why this experiment and what I expect: see notebook/stage-3/experiments/C7/Explanation.md

## 1. Run the server

`run.sh` starts everything it needs itself. The only things I start by hand are the stack and the builds:

- Docker stack up (`docker compose -f infra/compose/docker-compose.yml -f infra/compose/docker-compose.kafka.yml up -d`): 3 Kafka brokers (`ep-kafka1..3`), Postgres (`ep-postgres`), Redis (`ep-redis`, port 6379), Prometheus, Grafana, node_exporter, kafka-exporter, postgres-exporter, redis-exporter. Toxiproxy is not used.
- Migrations applied (table `events` with primary key `(tenant_id, event_id)`). The preflight checks that `events` exists.
- Nothing listening on :8000 (ingest-api) or :8001 to :8003 (consumer-sinks).
- Both services built: `pnpm --filter @eventpulse/ingest-api build` (it builds `packages/idempotency` first, which holds the C7 change) and `pnpm --filter @eventpulse/consumer-sink build`. The preflight refuses an ingest-api `dist` without `ep_idem_inflight_age_seconds`.
- The ingest-api is started by `run.sh` with `node --env-file=.env dist/main.js` under `taskset`, **once per burst pass and twice per crash trial** (`IDEM_ENABLED` and `IDEM_INFLIGHT_TTL_S` are read at startup). Settings in `run.sh`: acks=all, idempotent producer, `BATCH_MAX_WAIT_MS=5`, key = event_id (`KAFKA_KEY_MODE=event`), one API key `c7key` for tenant `c7-t1`, `IDEM_TTL_S=600`, `IDEM_FAILURE_POLICY=closed`, `RETRY_AFTER_S=1`, `REDIS_URL=redis://localhost:6379/0`. `KAFKA_SEND_TIMEOUT_MS` is left at its default (5000 ms); the API refuses to start when `IDEM_INFLIGHT_TTL_S x 1000` is not above it, so 10 s is the shortest inflight TTL used. `run.sh` unsets all of these from my shell first, because variables already set win over `--env-file`.
- In a crash trial the first API start adds `DEBUG_FAULTS=true FAULTS=api:after-produce-before-complete@1`: the first request that gets its Kafka ack SIGKILLs the process before it marks its key done. The script checks the log for `DEBUG FAULTS ARMED` before it sends anything, and for the `[fault] CRASH_AT=api:after-produce-before-complete` line after the death. The restart has no fault.
- The 3 consumer-sinks run with `SINK_DEDUP=true` (`INSERT ... ON CONFLICT (tenant_id, event_id) DO NOTHING`). They are restarted per pass and per trial with a fresh group on a fresh topic.
- Pinning (CPU ids): ingest-api 0,6 | consumer-sinks 1, 7 and 1 | Kafka brokers 2,8,3,9 | k6 4,10 | Prometheus, Grafana, exporters, Postgres and Redis 5,11. The container cpusets are moved with `docker update` and put back when the script ends.

## 2. Run configuration

Two parts, both run by default (`PARTS="burst crash"`).

**Part 1, bursts.** The variable is **IDEM** (the API's `IDEM_ENABLED`), 2 levels: `on` and `off`. One k6 pass per level per repeat, 3 repeats, the order flips every other repeat (on first in repeats 1 and 3).

- One pass: `constant-arrival-rate`, 6 **bursts**/s for 60 s = 360 bursts. A burst is 50 byte-for-byte identical requests with one key (the body's event_id, no `Idempotency-Key` header), sent at the same moment with `http.batch` (`batchPerHost` raised to 50, so all 50 leave together, each on its own connection). = 300 first requests/s.
- After a burst, the requests that got 409 wait the `Retry-After` the API sent (1 s; capped at 5 s) and are sent once more (`attempt=retry`).
- `IDEM_INFLIGHT_TTL_S=30` (the API default) in every burst pass.
- event_id of burst i: `<RUN_ID>-0001-4000-8000-<i, 12 hex>`.

**Part 2, crash.** The variable is **IDEM_INFLIGHT_TTL_S**, 2 levels: `10` and `30` s. One trial per level per repeat, 3 repeats, the order flips every other repeat. IDEM is on in every trial. One trial:

1. Fresh topic and sinks; the API started armed (see section 1).
2. k6 `PHASE=crash`: 20 VUs, one per key, each sends one burst of 50 for its key; all VUs wait for the same start time (set in `setup()`, 1.5 s ahead), so the 20 bursts overlap (1,000 requests at once). The API dies at the first Kafka ack.
3. Right after the death (the script watches the pid every 20 ms): one Redis Lua call lists every crash key with its value (`inflight:<hash>:<owner>:<startedMs>` or `done:...`) and its PTTL, and the topic's end offsets are read (records that reached Kafka before the kill).
4. The API restarted without the fault, same TTL.
5. k6 `PHASE=recover`: each VU sends its key's body again every 250 ms until it gets a 202 (at most 90 s), records the time from the kill (`KILL_MS`) to that 202, then sends one more request.
6. Drain, Kafka key dump, rows per crash key.
- event_id of crash key i: `<RUN_ID>-0002-4000-8000-<i, 12 hex>`; the crash and the recover phase send the same body (same `BASE_MS`), so a retry is the same event, never a 422.

RUN_ID = `c7` + one letter for part and pass (`b`/`d` = burst pass 1/2, `c`/`e` = crash trial 1/2) + repeat + 4 hex of the start time, so passes and trials never share keys or rows.

Total: about 15 min for part 1 and 11 min for part 2 (DRY_RUN prints it).

| Variable | Default | Meaning |
|---|---|---|
| `PARTS` | `burst crash` | which parts run |
| `RATE` | `6` | bursts/s of a burst pass |
| `CONC` | `50` | identical requests per burst (both parts) |
| `DURATION_S` | `60` | length of a burst pass |
| `IDEM_LIST` | `on off` | variants of part 1; the order flips every other repeat |
| `REPEATS` | `3` | repeats of part 1 |
| `TTL_LIST` | `10 30` | `IDEM_INFLIGHT_TTL_S` levels of part 2 (each must be > 5) |
| `CRASH_REPEATS` | `3` | repeats of part 2 |
| `CRASH_KEYS` | `20` | keys (= VUs) of one crash burst |
| `POLL_MS` | `250` | retry interval of the recover phase |
| `RECOVER_MAX_S` | `90` | a key gives up after this long |
| `CRASH_WAIT_S` | `20` | longest wait for the armed API to die |
| `IDEM_TTL_S` | `600` | window of a done key, passed to the API |
| `BATCH` | `500` | rows per chunk in the sink |
| `PARTITIONS` | `6` | partitions of each topic |
| `GAP_S` | `10` | quiet seconds after each pass or trial |
| `DRAIN_TIMEOUT_S` | `300` | longest wait for lag 0 |
| `RESULTS_NAME` | `c7-concurrent-identical` | results folder |
| `DRY_RUN` | `0` | `1` prints the plan and runs nothing |

Files written:

- `passes.tsv` (part 1): one line per pass. Columns: status (`ok`, `FAILED` = k6 exit code, `DRAIN_TIMEOUT`, `KAFKA_DUMP_SHORT` = the key dump found fewer records than the end offsets); `bursts`, and `bursts_new0` / `bursts_new1` / `bursts_new_many` = bursts in which 0, 1 or more requests produced (k6's view, first send plus retry); `first_new`, `first_replayed`, `first_409`, `first_conn_error`, `first_other` (the 50 x bursts first requests by outcome); `retry_new`, `retry_replayed`, `retry_409`, `retry_other`; API counters `idem_new`, `idem_replayed`, `idem_in_progress`, `idem_disabled`, `idem_fail`; `acked`; `kafka` (records in the topic), `keys_1rec` / `keys_more` / `keys_max_rec` (event_ids with exactly 1 record, with more, the most records of one event_id); sink `consumed`, `inserted`, `dups`; `rows` and `distinct_ids` in `events`; `drain_s`.
- `crash.tsv` (part 2): one line per trial. Columns: status (also `NO_CRASH`, `DIED_OTHERWISE` = died without the fault line, `NO_RESTART`), `fault_line`, `kill_ms`; the crash burst by outcome (`crash_409`, `crash_conn_error`, `crash_new`, `crash_replayed`, `crash_other`); at the kill: `inflight_at_kill`, `done_at_kill`, `absent_at_kill` (keys never taken), `pttl_min_ms` / `pttl_max_ms` of the inflight keys, `oldest_inflight_age_ms` (kill time minus the oldest inflight start time), `kafka_at_kill`; `down_s` (kill to the restarted API ready); recovery: `keys_recovered_new` / `_replayed`, `keys_gave_up`, `recover_409` (409s while polling), `recover_err`, `recover_ms_min` / `_med` / `_max` (kill to first 202, keys that got 409 first), `recover_ms_med_nowait` (keys that got a 202 at once), `after_replayed` / `after_new`; `idem_new_after_restart`; `kafka`, `keys_1rec`, `keys_more`, `keys_max_rec`; sink `consumed`, `inserted`, `dups`; `rows`, `distinct_ids`; `drain_s`.
- `summary.tsv`: one line per burst pass from the shared `analyze.py` (latency and response classes, plus `idem`, `repeat`, `bursts`, `one_winner`, `multi_winner`, `first_409`, `first_replayed`, `kafka`, `rows`, `dups`). The verdict column counts 409 as an error (`--fail-code 409`), so IDEM on passes show an error verdict: 409 is an expected answer for a loser. Crash and recover laps are not in it (their lap JSONs are, under `<timestamp>/`).
- `captures/<testid>.txt` (start and end lines with Redis `dbsize`; for a crash trial also the kill line and the Redis listing of every crash key), `captures/<testid>.redis.txt`, `captures/<testid>.keys.tsv` (every Kafka key with its partition), `captures/<testid>.server.out`, `<testid>.sink<n>.out`, `<testid>*.k6.out`.

## 3. Instrumentation needed

- prom-client defaults used: `nodejs_eventloop_lag_p99_seconds`.
- Custom server metrics used:
  - ingest-api: `ep_idem_requests_total{result}`, `ep_idem_redis_latency_seconds_bucket{op,ok}`, `ep_idem_complete_failures_total{reason}`, `ep_kafka_messages_acked_total`, `http_requests_total{route,status}`, `ep_idem_redis_connected` (only checked by `run.sh` before sending).
  - ADDED BY C7: `ep_idem_inflight_age_seconds` (histogram, no labels, buckets 1 ms to 60 s): when a request finds its key inflight (then 409), how long ago that inflight was written (`now - startedMs` from the stored value). Observer hook `inflightAge` in `packages/idempotency/src/idempotency.ts` (with a unit test in `idempotency.spec.ts`), histogram in `services/ingest-api/src/idempotency/idempotency-metrics.ts`, listed in `docs/api-contract.md`.
  - consumer-sink: `ep_consumer_messages_consumed_total`, `ep_sink_rows_inserted_total`, `ep_sink_duplicates_total{cause}`, `ep_consumer_db_write_seconds_bucket`, `ep_consumer_rebalances_total` (used by `run.sh` to wait for the sinks).
- k6 metrics used (exist in Prometheus only after a k6 run):
  - `k6_http_req_duration_seconds` (native histogram, tags `idem`, `ttl`, `phase`, `attempt`), `k6_dropped_iterations_total`, `k6_resp_202_total`, `k6_resp_409_total`, `k6_resp_other_total`.
  - ADDED BY C7 in `loadtests/k6/stage-3/C7/script.js`: `k6_c7_requests_total` (tags `attempt` = first / retry / crash / recover / after, `outcome` = new / replayed / in_progress / conn_error / other), `k6_c7_groups_total` (tag `new` = 0 / 1 / many), `k6_c7_keys_total` (tag `result`, recover phase), `k6_c7_recover_ms` (Trend, tag `waited`).
- node_exporter metrics used: `node_cpu_seconds_total`.

## 4. Grafana panels

`[w]` = `$__rate_interval`. Job filters are left out.

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | IDEM on: bursts without exactly one winner (stat) | `sum(increase(k6_c7_groups_total{phase="measured",idem="on",new!="1"}[$__range]))` | the hypothesis in one number |
| 1.2 | First send of a burst | `sum by (idem, outcome)(rate(k6_c7_requests_total{phase="measured",attempt="first"}[w]))` | new / 409 / replayed per variant |
| 1.3 | The 409s, sent again | the same with `attempt="retry"` | what a loser gets 1 s later |
| 1.4 | API idempotency outcome | `sum by (result)(rate(ep_idem_requests_total[w]))` | what the API decided |
| 1.5 | Records into Kafka vs bursts | `sum(rate(ep_kafka_messages_acked_total[w]))`, `sum by (idem)(rate(k6_c7_groups_total[w]))` | one record per burst, or 50 |
| 1.6 | Sink duplicates | `sum by (cause)(rate(ep_sink_duplicates_total[w]))` | what the primary key stopped |
| 2.1 | Age of the inflight key a 409 found | `histogram_quantile(0.5 / 0.99 / 1, sum by (le)(rate(ep_idem_inflight_age_seconds_bucket[w])))` | ms in a burst, up to the TTL after a crash |
| 2.2 | HTTP status of POST /v1/events | `sum by (status)(rate(http_requests_total{route="/v1/events"}[w]))` | 202 / 409 / other |
| 2.3 | Crash and recover outcomes | `sum by (ttl, attempt, outcome)(rate(k6_c7_requests_total{phase=~"crash\|recover"}[w]))` | losers at the kill, 409s while stuck |
| 2.4 | Kill to first 202 | `histogram_quantile(0.5 / 1, sum by (ttl, waited)(rate(k6_c7_recover_ms[w])))` | how long a stuck key blocks |
| 2.5 | k6 latency by attempt | `histogram_quantile(0.5 / 0.99, sum by (idem, attempt)(rate(k6_http_req_duration_seconds{phase="measured"}[w])))` | winner + losers vs 50 produces |
| 2.6 | Redis op latency p99 | `histogram_quantile(0.99, sum by (op, le)(rate(ep_idem_redis_latency_seconds_bucket[w])))` | 50 acquires at once |
| 3.1 | CPU busy per pinned group | `1 - avg(rate(node_cpu_seconds_total{mode="idle",cpu=~"$cpu_<group>"}[w]))` | api, sinks, brokers, k6, infra |
| 3.2 | Event-loop lag p99 | `max by (job)(nodejs_eventloop_lag_p99_seconds)` | API and sinks |
| 3.3 | Sink DB write p99 | `histogram_quantile(0.99, sum by (le)(rate(ep_consumer_db_write_seconds_bucket[w])))` | cost of 50 copies with IDEM off |
| 4.1 | k6 dropped iterations | `sum by (testid)(increase(k6_dropped_iterations_total[w]))` | must be 0 |
| 4.2 | k6 CPU busy | node CPU on `$cpu_k6` | under 70 % |
| 4.3 | Bursts: conn_error or other (stat) | `sum(increase(k6_c7_requests_total{phase="measured",outcome=~"conn_error\|other"}[$__range]))` | must be 0 |
| 4.4 | Redis failures (stat) | `sum(increase(ep_idem_requests_total{result=~"fail_open\|fail_closed"}[$__range]))` | must be 0 |
| 4.5 | Keys marked done late or never (stat) | `sum(increase(ep_idem_complete_failures_total[$__range]))` | expected 0 |

Verify in Grafana Explore after a run:

```promql
count by (phase, attempt, outcome) (k6_c7_requests_total)
sum by (le) (ep_idem_inflight_age_seconds_bucket)
```

## 5. Run it

```bash
cd loadtests/k6/stage-3/C7
DRY_RUN=1 ./run.sh                                                                       # (a) print the plan, run nothing
PARTS=burst IDEM_LIST=on REPEATS=1 DURATION_S=20 RESULTS_NAME=c7-trial ./run.sh          # (b) one short burst pass, about 2 min (never quote it)
PARTS=crash TTL_LIST=10 CRASH_REPEATS=1 RESULTS_NAME=c7-trial ./run.sh                   # (b) one crash trial, about 1.5 min (never quote it)
./run.sh                                                                                 # (c) the full experiment, about 26 min
PARTS=crash TTL_LIST="10 30 60" RECOVER_MAX_S=120 RESULTS_NAME=c7-ttl-sweep ./run.sh     # (e) more TTL levels
```

(d) One burst pass by hand through the shared runner, with an ingest-api (started with `IDEM_ENABLED=true` and `API_KEYS=c7key:c7-t1`) and sinks already running on a topic I created:

```bash
cd loadtests/k6
RESULTS_NAME=c7-manual LABEL=c7-manual-p1 SCRIPT=stage-3/C7/script.js RUN_ID=c7f00001 BASE_MS=$(date +%s000) \
  PHASE=measured IDEM=on RATE=6 DURATION=60s API_KEY=c7key ROUTE=/healthz K6_CPUS=4,10 ./runner.sh
```

Ten identical requests at once by hand, to see the answers (one 202, the rest 409 or 202 with `Idempotent-Replayed: true`):

```bash
ID=$(cat /proc/sys/kernel/random/uuid); T=$(date -u +%Y-%m-%dT%H:%M:%S.000Z)
B="{\"event_id\":\"$ID\",\"type\":\"c7.concurrent\",\"occurred_at\":\"$T\",\"schema_version\":1,\"payload\":{\"qty\":10}}"
for n in $(seq 10); do
  curl -s -o /dev/null -D - -X POST localhost:8000/v1/events -H 'content-type: application/json' -H 'authorization: Bearer c7key' -d "$B" \
    | grep -iE '^HTTP|^idempotent-replayed' | tr -d '\r' | paste -sd' ' &
done; wait
```

The state of one key in Redis (`inflight:...` or `done:...`, and the milliseconds it has left):

```bash
docker exec ep-redis redis-cli GET "idem:c7-t1:$ID"; docker exec ep-redis redis-cli PTTL "idem:c7-t1:$ID"
```

To watch during a run, in another terminal:

```bash
watch -n1 'curl -s localhost:8000/metrics | grep -E "^ep_idem_requests_total|^ep_idem_inflight_age_seconds_count|^ep_kafka_messages_acked_total"'
watch -n1 'docker exec ep-redis redis-cli --scan --pattern "idem:c7-t1:*-0002-*" | wc -l'      # crash keys in Redis
```

Results: `results/<RESULTS_NAME>/` inside this folder: `passes.tsv`, `crash.tsv`, `summary.tsv`, `runs.tsv` (testid, phase, start and end epoch, status), `env.txt`, `captures/`, and the k6 lap JSONs under `<timestamp>/`.

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc, no toxiproxy.
- Processes: starts the ingest-api once per burst pass and twice per crash trial, and 3 consumer-sinks per pass or trial, and stops them. **In a crash trial the ingest-api is killed on purpose** by its own fault injector (SIGKILL of that process only); the script then starts a new one. On exit it also stops the k6 process tree it started.
- Redis: the API writes idempotency keys `idem:c7-t1:*` into database 0. They expire by themselves (done keys after 600 s, stuck inflight keys after 10 or 30 s). The crash listing uses `KEYS idem:c7-t1:<RUN_ID>-0002-*` inside one Lua call (it walks every key of the database once; fine on this dev Redis). Nothing is flushed.
- Kafka topics: creates `c7-b-r<n>-p<k>` and `c7-c-r<n>-p<k>` (deletes each first if it exists) and deletes it after the pass. The consumer groups `<topic>-<epoch>` stay registered in Kafka (empty). The key dump uses `--partition` (manual assignment), so it creates no group.
- Postgres: adds about 360 rows per burst pass and 20 per crash trial to `events` (tenant `c7-t1`), and rows to `sink_offsets`. Nothing is deleted.
- Container cpusets: `docker update --cpuset-cpus` on the brokers, Postgres, Redis and the monitoring containers. They are put back in the EXIT trap. `KEEP_PINNING=1` leaves them pinned.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-3/C7 - Concurrent identical requests.json`](../../../../infra/observability/dashboards/stage-3/C7%20-%20Concurrent%20identical%20requests.json) (spec: `dashboard.spec.json` in this folder, built with the skill's `gen_dashboard.py`). Import: Grafana, Dashboards, New, Import, upload the JSON, pick the Prometheus datasource.

Zoom to one pass or trial with the epochs in `runs.tsv` (the stat panels count over the selected range). For a burst pass, read row 1 (one winner per burst? what did the 49 others get, and what reached Kafka and the sink), then row 2's inflight age, latency and Redis panels. For a crash trial, read row 2 (the crash and recover outcomes, the inflight age climbing to the TTL, the time from the kill to the first 202). Row 3 says whether anything was busy enough to bend the 409 / replay split, row 4 whether the pass is valid (dropped iterations 0, no conn_error in a burst pass, no Redis failure). The per-trial numbers at the kill (inflight keys, PTTL, records already in Kafka) are only in `crash.tsv`.
