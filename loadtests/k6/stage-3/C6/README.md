# C6 Key reuse with different payload

Why this experiment and what I expect: see notebook/stage-3/experiments/C6/Explanation.md

## 1. Run the server

`run.sh` starts everything it needs itself. The only things I start by hand are the stack and the builds:

- Docker stack up (`docker compose -f infra/compose/docker-compose.yml -f infra/compose/docker-compose.kafka.yml up -d`): 3 Kafka brokers (`ep-kafka1..3`), Postgres (`ep-postgres`), Redis (`ep-redis`, port 6379), Prometheus, Grafana, node_exporter, kafka-exporter, postgres-exporter, redis-exporter. Toxiproxy is not used.
- Migrations applied (`events` with primary key `(tenant_id, event_id)` and the `content_hash` column, and `sink_offsets`). The preflight checks `events.content_hash`.
- Nothing listening on :8000 (ingest-api) or :8001 to :8003 (consumer-sinks).
- Both services built: `pnpm --filter @eventpulse/ingest-api build` and `pnpm --filter @eventpulse/consumer-sink build`.
- The ingest-api is started by `run.sh` with `node --env-file=.env dist/main.js` under `taskset`, **once per pass** (`IDEM_ENABLED` is read at startup). Settings in `run.sh`: acks=all, idempotent producer, key = event_id (`KAFKA_KEY_MODE=event`), one API key `c6key` for tenant `c6-t1`, `IDEM_ENABLED=true|false` per pass, `IDEM_TTL_S=600`, `IDEM_FAILURE_POLICY=closed` (a Redis failure becomes a visible 503 instead of an unchecked produce), `REDIS_URL=redis://localhost:6379/0`. `run.sh` unsets all of these from my shell first, because variables already set win over `--env-file`.
- The 3 consumer-sinks run with `SINK_DEDUP=true` (`INSERT ... ON CONFLICT (tenant_id, event_id) DO NOTHING`, then a `content_hash` comparison for the duplicates). They are restarted per pass with a fresh group on a fresh topic.
- An IDEM on pass only starts when the API reports `ep_idem_redis_connected 1`.
- Pinning (CPU ids): ingest-api 0,6 | consumer-sinks 1, 7 and 1 | Kafka brokers 2,8,3,9 | k6 4,10 | Prometheus, Grafana, exporters, Postgres and Redis 5,11. The container cpusets are moved with `docker update` and put back when the script ends.

## 2. Run configuration

The variable is **IDEM** (the API's `IDEM_ENABLED`), 2 levels: `on` and `off`. One k6 pass per level per repeat.

One pass: `constant-arrival-rate`, 170 **pairs**/s for 60 s. A pair is two requests with the same idempotency key: A, then B (B is sent after A's response, except in `race`). The 17 cases take turns (pair i is case i mod 17), so each case gets about 600 pairs per pass and every pass measures every case.

| Case | Group | How B differs from A |
|---|---|---|
| `same` | equal | not at all (byte-for-byte the same body) |
| `keyorder` | equal | keys of every object in reverse order |
| `whitespace` | equal | pretty-printed (newlines, 2-space indent) |
| `numform` | equal | `10` written as `10.0`, `1` as `1e0` |
| `escape` | equal | `"café"` written as `"café"` |
| `unicode` | equal | `"café"` in NFD (`e` + U+0301) instead of NFC |
| `tzoffset` | equal | `occurred_at` as the same instant in `+05:30` |
| `submilli` | equal | `occurred_at` with 3 more fractional digits |
| `idcase` | equal | `event_id` in upper case (no header: the key is the event_id) |
| `extra` | equal | an unknown top-level field `client_note` |
| `payload` | different | `payload.qty` 10 -> 11 |
| `arrayorder` | different | `payload.tags` `["a","b"]` -> `["b","a"]` |
| `strnum` | different | `payload.qty` 10 -> `"10"` |
| `nullfield` | different | `payload.note: null` added |
| `bignum` | different | `payload.big` 9007199254740992 -> 9007199254740993 |
| `headerkey` | different | same `Idempotency-Key` header, B has another event_id |
| `race` | different | like `payload`, but A and B are sent at the same moment (`http.batch`) |

"Group" is what `docs/api-contract.md` says the pair is: the same event written differently (equal) or a different event reusing the key (different).

- event_id of a pair: `<RUN_ID>-<case no, 4 hex>-4000-<8000 for A, 8001 for B in headerkey>-<pair no, 12 hex>`. RUN_ID = `c6` + repeat + pass + 4 hex digits of the start time, so passes never share keys or rows.
- Every pass has its own topic (`c6-r<n>-p<k>`, 6 partitions, RF 3, min ISR 2, deleted after the pass) and its own sink group.
- The variant order flips on every other repeat (on first on repeats 1 and 3, off first on repeat 2).
- 3 repeats x 2 variants = 6 passes of 60 s, about 15 minutes with start-up, drain and the Kafka key dump.

| Variable | Default | Meaning |
|---|---|---|
| `RATE` | `170` | pairs/s of a pass (2 requests per pair) |
| `DURATION_S` | `60` | length of a pass |
| `IDEM_LIST` | `on off` | variants; the order flips every other repeat |
| `CASES` | (all 17) | comma-separated subset of the cases |
| `REPEATS` | `3` | repeats |
| `IDEM_TTL_S` | `600` | window of a done key, passed to the API |
| `BATCH` | `500` | rows per chunk in the sink |
| `PARTITIONS` | `6` | partitions of each pass's topic |
| `GAP_S` | `10` | quiet seconds after each pass |
| `DRAIN_TIMEOUT_S` | `300` | longest wait for lag 0 after a pass |
| `RESULTS_NAME` | `c6-key-reuse` | results folder |
| `DRY_RUN` | `0` | `1` prints the plan (with the case numbers) and runs nothing |

Files written:

- `cases.tsv`: one line per pass and case. Columns:
  - `replayed`, `accepted_again`, `rejected`, `in_progress`, `a_won`, `b_won`, `both_accepted`, `a_failed`, `other`: pairs of the case by outcome (what B got; for `race`, which of the two got the 202). From the lap JSON's `c6_pairs{case:X,outcome:Y}` sub-metrics. `pairs` is their sum.
  - `kafka`: records of the case in the topic (from a dump of every key, partition by partition, after the pass). `kafka_b`: of those, records with block 4 = `8001` (headerkey's B). `kafka_split`: event_ids (compared case-insensitively) whose records sit on more than one partition.
  - `rows`: rows of the case in `events`. `b_stored`: rows that hold B's content, for the cases where B's content is visible in the row (`unicode`, `payload`, `arrayorder`, `strnum`, `nullfield`, `bignum`, `headerkey`, `race`; `NA` for the others). The SQL condition of each case is printed by `DRY_RUN=1`.
- `passes.tsv`: one line per pass: status (`ok`, `FAILED` = k6 exit code, `DRAIN_TIMEOUT`, `KAFKA_DUMP_SHORT` = the key dump found fewer records than the topic's end offsets), pairs, API counters (`idem_new`, `idem_replayed`, `idem_payload_mismatch`, `idem_in_progress`, `idem_disabled`, `idem_fail` = fail_open + fail_closed, `http422`, `http_other`, `acked`), `kafka`, sink counters (`consumed`, `inserted`, `dups`, `conflicts`), `rows`, `drain_s`.
- `summary.tsv`: one line per pass from the shared `analyze.py` (latency and response classes, plus `idem`, `repeat`, `pairs`, `payload_mismatch`, `replayed`, `kafka`, `rows`, `dups`, `conflicts`). The verdict column counts 422 as an error (`--fail-code 422`), so IDEM on passes show an error verdict: 422 is the expected answer in the different cases.
- `captures/<testid>.txt` (start and end lines with Redis `dbsize`), `captures/<testid>.keys.tsv` (every Kafka key with its partition), `captures/r<n>.server.out` and `r<n>.sink<k>.out` (stdout of the API and the sinks).

## 3. Instrumentation needed

No new server metric: everything C6 needs already exists.

- prom-client defaults used: `nodejs_eventloop_lag_p99_seconds`.
- Custom server metrics used:
  - ingest-api: `ep_idem_requests_total{result}` (`new`, `replayed`, `payload_mismatch`, `in_progress`, `disabled`, `fail_open`, `fail_closed`), `ep_idem_redis_latency_seconds_bucket{op,ok}`, `ep_kafka_messages_acked_total`, `http_requests_total{route,status}`, `ep_idem_redis_connected` (only checked by `run.sh` before an IDEM on pass).
  - consumer-sink: `ep_consumer_messages_consumed_total`, `ep_sink_rows_inserted_total`, `ep_sink_duplicates_total{cause}`, `ep_sink_conflicting_duplicates_total`, `ep_consumer_db_write_seconds_bucket`, `ep_consumer_rebalances_total` (used by `run.sh` to wait for the sinks).
- k6 metrics used (exist in Prometheus only after a k6 run):
  - `k6_http_req_duration_seconds` (native histogram, tags `idem`, `case`, `group`, `step`), `k6_resp_202_total`, `k6_resp_422_total`, `k6_resp_other_total`, `k6_dropped_iterations_total`.
  - ADDED BY C6 in `loadtests/k6/stage-3/C6/script.js`: `k6_c6_pairs_total` (tags `case`, `group`, `outcome`, `idem`).
- node_exporter metrics used: `node_cpu_seconds_total`.

## 4. Grafana panels

`[w]` = `$__rate_interval`. Job filters are left out.

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | Second request (B): outcome per pair | `sum by (idem, outcome)(rate(k6_c6_pairs_total[w]))` | replayed / rejected / accepted_again per variant |
| 1.2 | API idempotency outcome | `sum by (result)(rate(ep_idem_requests_total[w]))` | what the API decided |
| 1.3 | Records into Kafka vs pairs sent | `sum(rate(ep_kafka_messages_acked_total[w]))`, `sum by (idem)(rate(k6_c6_pairs_total[w]))` | one or two records per pair |
| 1.4 | Sink: duplicates and conflicting duplicates | `sum by (cause)(rate(ep_sink_duplicates_total[w]))`, `sum(rate(ep_sink_conflicting_duplicates_total[w]))` | what the sink stopped, and what it called a different event |
| 1.5 | IDEM on: equal pairs not replayed (stat) | `sum(increase(k6_c6_pairs_total{idem="on",group="equal",outcome!="replayed"}[$__range]))` | contract check, should be 0 |
| 1.6 | IDEM on: different pairs not rejected (stat) | `sum(increase(k6_c6_pairs_total{idem="on",group="different",outcome!~"rejected\|a_won\|b_won"}[$__range]))` | contract check, should be 0 |
| 2.1 | Outcome per case, IDEM on (stat) | `sum by (case, outcome)(increase(k6_c6_pairs_total{idem="on"}[$__range]))` | one tile per case and outcome |
| 2.2 | Outcome per case, IDEM off (stat) | the same with `idem="off"` | |
| 2.3 | HTTP status of POST /v1/events | `sum by (status)(rate(http_requests_total{route="/v1/events"}[w]))` | 202 / 422 / anything else |
| 2.4 | k6 latency p50 / p99 by step and group | `histogram_quantile(0.99, sum by (idem, step, group)(rate(k6_http_req_duration_seconds[w])))` and 0.5 | cost of a replay or a 422 vs a produce |
| 2.5 | Redis op latency p99 | `histogram_quantile(0.99, sum by (op, le)(rate(ep_idem_redis_latency_seconds_bucket[w])))` | Redis is not the bottleneck |
| 3.1 | CPU busy per pinned group | `1 - avg(rate(node_cpu_seconds_total{mode="idle",cpu=~"$cpu_<group>"}[w]))` | api, sinks, brokers, k6, infra |
| 3.2 | Event-loop lag p99 | `max by (job)(nodejs_eventloop_lag_p99_seconds)` | API and sinks |
| 3.3 | Sink DB write p99 | `histogram_quantile(0.99, sum by (le)(rate(ep_consumer_db_write_seconds_bucket[w])))` | cost of duplicate chunks with IDEM off |
| 4.1 | k6 dropped iterations | `sum by (testid)(increase(k6_dropped_iterations_total[w]))` | must be 0 |
| 4.2 | k6 CPU busy | node CPU on `$cpu_k6` | under 70 % |
| 4.3 | Pairs where A failed (stat) | `sum(increase(k6_c6_pairs_total{outcome=~"a_failed\|other"}[$__range]))` | must be 0 |
| 4.4 | Redis failures (stat) | `sum(increase(ep_idem_requests_total{result=~"fail_open\|fail_closed"}[$__range]))` | must be 0 |
| 4.5 | k6 responses other than 202 / 422 (stat) | `sum(increase(k6_resp_other_total[$__range]))` | expected 0 |

Verify in Grafana Explore after a run:

```promql
count by (idem, case) (k6_c6_pairs_total)
sum by (idem, outcome) (k6_c6_pairs_total)
```

## 5. Run it

```bash
cd loadtests/k6/stage-3/C6
DRY_RUN=1 ./run.sh                                                         # (a) print the plan and the case numbers, run nothing
IDEM_LIST=on REPEATS=1 DURATION_S=20 RESULTS_NAME=c6-trial ./run.sh        # (b) one short pass, about 2 min (never quote its numbers)
./run.sh                                                                   # (c) the full experiment, about 15 min
CASES=race,payload RATE=200 RESULTS_NAME=c6-race ./run.sh                  # (d) more pairs for the race case (100 pairs/s each)
```

A single pass by hand through the shared runner, with an ingest-api (started with the `IDEM_ENABLED` I want and `API_KEYS=c6key:c6-t1`) and sinks already running on a topic I created:

```bash
cd loadtests/k6
RESULTS_NAME=c6-manual LABEL=c6-manual-p1 SCRIPT=stage-3/C6/script.js RUN_ID=c6f00001 BASE_MS=$(date +%s000) \
  IDEM=on RATE=170 DURATION=60s API_KEY=c6key ROUTE=/healthz K6_CPUS=4,10 ./runner.sh
```

One pair by hand, to see the answers (the second one should be a 422 with IDEM on):

```bash
ID=$(cat /proc/sys/kernel/random/uuid); T=$(date -u +%Y-%m-%dT%H:%M:%S.000Z)
for q in 10 11; do
  curl -s -i -X POST localhost:8000/v1/events -H 'content-type: application/json' -H 'authorization: Bearer c6key' \
    -d "{\"event_id\":\"$ID\",\"type\":\"c6.key_reuse\",\"occurred_at\":\"$T\",\"schema_version\":1,\"payload\":{\"qty\":$q}}" | head -1
done
```

To watch during a run, in another terminal:

```bash
watch -n1 'curl -s localhost:8000/metrics | grep -E "^ep_idem_requests_total|^ep_kafka_messages_acked_total"'
watch -n2 'for p in 8001 8002 8003; do curl -s localhost:$p/metrics | grep -E "^ep_sink_(duplicates|conflicting_duplicates)_total"; done'
```

Results: `results/<RESULTS_NAME>/` inside this folder: `cases.tsv`, `passes.tsv`, `summary.tsv`, `runs.tsv` (testid, idem, start and end epoch, status), `env.txt`, `captures/`, and the k6 lap JSONs under `<timestamp>/`.

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc, no toxiproxy.
- Redis: the API writes idempotency keys `idem:c6-t1:*` into database 0 (IDEM on passes). They expire after `IDEM_TTL_S` (600 s). Nothing is flushed.
- Kafka topics: creates `c6-r<n>-p<k>` per pass (deletes it first if it exists) and deletes it after the pass. The consumer groups `c6-r<n>-p<k>-<epoch>` stay registered in Kafka (empty). The key dump uses `--partition` (manual assignment), so it creates no group.
- Postgres: adds up to about 20,000 rows per pass to `events` (tenant `c6-t1`) and rows to `sink_offsets`. Nothing is deleted.
- Processes: starts the ingest-api and 3 consumer-sinks once per pass and stops them; on exit it also stops the k6 process tree it started.
- Container cpusets: `docker update --cpuset-cpus` on the brokers, Postgres, Redis and the monitoring containers. They are put back in the EXIT trap. `KEEP_PINNING=1` leaves them pinned.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-3/C6 - Key reuse with different payload.json`](../../../../infra/observability/dashboards/stage-3/C6%20-%20Key%20reuse%20with%20different%20payload.json) (spec: `dashboard.spec.json` in this folder, built with the skill's `gen_dashboard.py`). Import: Grafana, Dashboards, New, Import, upload the JSON, pick the Prometheus datasource.

Zoom to one pass with the epochs in `runs.tsv` (the stat panels count over the selected range). Read the rows in order: row 1 (what B got, and whether one or two records per pair reached Kafka and the sink), row 2 (the same per case, and what each answer cost), row 3 (nothing should be busy), row 4 (is the pass valid: dropped iterations 0, A never failed, no Redis failure, no response other than 202 and 422). The per-case Kafka and Postgres numbers are only in `cases.tsv`.
