# R4 Redis latency

Why this experiment and what I expect: see [notebook/stage-5/experiments/R4/Explanation.md](../../../../notebook/stage-5/experiments/R4/Explanation.md)

## 1. Run the server

Needs the pipeline (`make up`), the monitoring (`make monitoring-up`) and Toxiproxy with its proxies:

```bash
make toxiproxy        # creates the proxy "redis": localhost:16379 -> redis:6379 (ep-redis)
scripts/redis.sh info # ep-redis must be the primary (after R3: make redis-failback)
```

`run.sh` starts a fresh ingest-api on :8001 for each variant, with all its Redis clients going through Toxiproxy:

```bash
REDIS_MODE=standalone REDIS_URL=redis://localhost:16379 LIMITER_FAILURE_POLICY=local LIMITER_EXPECTED_NODES=1 \
<budget env of the variant> PORT=8001 \
  taskset -c 0,6 node --env-file=services/ingest-api/.env services/ingest-api/dist/main.js
```

| Variant | Budget env | Meaning |
| --- | --- | --- |
| `tight` | `LIMITER_TIMEOUT_MS=5 REDIS_COMMAND_TIMEOUT_MS=50` (the defaults, written out) | limiter waits at most 5 ms, idempotency 50 ms; both breakers on (5 failures) |
| `none` | `LIMITER_TIMEOUT_MS=60000 REDIS_COMMAND_TIMEOUT_MS=60000 LIMITER_BREAKER_FAILURES=0 LIMITER_BREAKER_ERROR_RATE=1 IDEM_BREAKER_FAILURES=0` | effectively no timeout in a 40 s cell, breakers off |

- Each request makes three Redis calls one after another: the limiter, the idempotency `begin` (before Kafka) and the
  idempotency `complete` (after Kafka's ack, before the answer). The usage counters flush in the background.
- The tenant `r4_t` has limit 1000/s and burst 1000 (the limiter always says yes), and `max_inflight` 10000 (the
  maximum). So the node guard `INGEST_MAX_INFLIGHT` = 4096 (default) is what stops a hang, with 503
  `node_overloaded`. The key is in `.run/r4-tenants.env`.
- Pinning: the node on cpus `0,6`, k6 on `1,2,3,7,8,9`.

## 2. Run configuration

For every repeat, for each variant: start a fresh node, then for each level set the Toxiproxy toxic, wait 3 s, and
run k6 for 40 s at 200 req/s. Then remove the toxic and rest 5 s.

| Level | Toxic on proxy `redis` (stream downstream = Redis -> node) |
| --- | --- |
| `0` | none |
| `5`, `20`, `100`, `500` | `latency`, that many ms, jitter 0 (every reply arrives later) |
| `blackhole` | `timeout` with timeout 0: data is dropped, the connection stays open, Redis never answers |

The latency levels are rotated per repeat. `blackhole` is always last for a variant, because a `none` node is left
hanging after it, and the next variant starts a fresh node anyway.

2 variants x 6 levels x 3 repeats = 36 cells of 40 s, **about 30 min**.

| Env | Default | What it is |
| --- | --- | --- |
| `VARIANTS` | `tight none` | budgets |
| `LEVELS` | `0 5 20 100 500` | ms added per reply |
| `BLACKHOLE` | `1` | add the blackhole level |
| `REPEATS` | `3` | repeats |
| `RESULTS_NAME` | `r4-<date>` | results folder |
| `DURATION` / `RATE` / `SETTLE` / `GAP` | `40s` / `200` / `3` / `5` | cell shape |
| `TENANT_LIMIT` | `1000` | r4_t's rate and burst |
| `TOXI_URL` / `PROXY` / `PROXY_URL` | `:8474` / `redis` / `redis://localhost:16379` | Toxiproxy |
| `PORT` / `SERVER_CPUS` | `8001` / `0,6` | node |

## 3. Instrumentation needed

Nothing was added to the code for R4.

prom-client defaults (`:8001`): `process_cpu_seconds_total`, `process_resident_memory_bytes`,
`nodejs_heap_size_used_bytes`, `nodejs_eventloop_lag_p99_seconds`.

Custom metrics, ingest-api:
- `ep_ingest_inflight` (gauge: POST /v1/events in flight on the node), `ep_ingest_node_shed_total`
- `ep_ingest_limit_check_duration_seconds{outcome}`
- `ep_ratelimit_redis_rtt_seconds`, `ep_ratelimit_breaker_state`, `ep_ratelimit_fallback_total{policy,reason}`
- `ep_idem_requests_total{result}`, `ep_idem_redis_latency_seconds{op,ok}`
- `ep_redis_errors_total{client,kind}`

node_exporter: `node_cpu_seconds_total`.

k6 (`script.js`; tags `variant`, `level`; label `testid=r4-<variant>-l<level>-n<rep>`):
`k6_http_req_duration_seconds`, `k6_http_reqs_total`, `k6_vus`, `k6_dropped_iterations_total`, `k6_resp_202_total`,
`k6_resp_503_total`, `k6_resp_other_total`, `k6_r4_timeouts_total` (k6's 10 s request timeout).

## 4. Grafana panels

Dashboard: [R4 - Redis latency.json](../../../../infra/observability/dashboards/stage-5/R4%20-%20Redis%20latency.json)
(from `dashboard.spec.json`). `[w]` = `$__rate_interval`, `:8001` = `instance=~".*:8001"`.

| # | Panel | Query | What it shows |
| --- | --- | --- | --- |
| 1.1 | Ingest p50/p99 by variant and level | `histogram_quantile(q, sum by (variant,level)(rate(k6_http_req_duration_seconds{testid=~"r4-.*"}[w])))` | the verdict |
| 1.2 | Responses by class | `sum by (variant,level)(rate(k6_resp_202_total[w]))`, same for `_503_`, `_other_` | availability |
| 2.1 | In flight vs Little's Law | `max(ep_ingest_inflight{:8001})`, `sum(rate(k6_http_reqs_total[w])) * histogram_avg(sum(rate(k6_http_req_duration_seconds[w])))` | N = λ x W |
| 2.2 | Redis RTT per client | `histogram_quantile(0.99, sum by (le)(rate(ep_ratelimit_redis_rtt_seconds_bucket{:8001}[w])))`, same for `ep_idem_redis_latency_seconds_bucket` by op | the delay as clients see it |
| 2.3 | Limit check p99 | `histogram_quantile(0.99, sum by (le,outcome)(rate(ep_ingest_limit_check_duration_seconds_bucket{:8001}[w])))` | the limiter's share |
| 2.4 | Breaker and fallbacks | `max(ep_ratelimit_breaker_state{:8001})`, `sum by (reason)(rate(ep_ratelimit_fallback_total{:8001}[w]))` | the budget working |
| 2.5 | Idempotency outcomes | `sum by (result)(rate(ep_idem_requests_total{:8001}[w]))` | fail_open in tight |
| 2.6 | Redis client errors | `sum by (client,kind)(rate(ep_redis_errors_total{:8001}[w]))` | timeouts |
| 3.1-3.3 | API CPU, memory, host CPU | `process_cpu_seconds_total`, `process_resident_memory_bytes`, `node_cpu_seconds_total` | cost of waiting |
| 4.1 | Dropped iterations | `sum by (testid)(rate(k6_dropped_iterations_total{testid=~"r4-.*"}[w]))` | 0 except none + blackhole |
| 4.2 | k6 VUs | `max by (testid)(k6_vus{testid=~"r4-.*"})` | client-side in flight |
| 4.3 | Node shedding | `sum(rate(ep_ingest_node_shed_total{:8001}[w]))` | the node guard |
| 4.4 | Event-loop lag | `nodejs_eventloop_lag_p99_seconds{:8001}` | node not saturated |

Verify in Explore:

```promql
count by (variant, level) (k6_http_reqs_total{testid=~"r4-.*"})
ep_ingest_inflight{instance=~".*:8001"}
```

## 5. Run it

```bash
loadtests/k6/stage-5/R4/run.sh                                                         # full, about 30 min
DRY_RUN=1 loadtests/k6/stage-5/R4/run.sh                                               # plan only
REPEATS=1 LEVELS="0 20" BLACKHOLE=0 VARIANTS=tight RESULTS_NAME=r4-trial loadtests/k6/stage-5/R4/run.sh   # trial
```

A toxic by hand (what one cell does):

```bash
curl -s -X POST localhost:8474/proxies/redis/toxics -H 'Content-Type: application/json' \
  -d '{"name":"r4_fault","type":"latency","stream":"downstream","attributes":{"latency":20,"jitter":0}}'
curl -s localhost:8474/proxies/redis/toxics            # what is active
curl -s -X DELETE localhost:8474/proxies/redis/toxics/r4_fault
```

Watch during a run:

```bash
watch -n1 'curl -s localhost:8001/metrics | grep -E "^ep_ingest_inflight|^ep_ratelimit_breaker_state|^ep_idem_requests_total"'
```

Results in `loadtests/k6/stage-5/R4/results/<RESULTS_NAME>/`:
- `summary.tsv`: one row per cell (shared `analyze.py`: rps, err %, p50/p95/p99), with these extra columns:
  - k6: `mean_ms`, `littles_n` (= 200 x mean_ms / 1000), `k6_vus_max`, `timeouts`
  - node (Prometheus over the cell): `inflight_avg`, `inflight_max`, `shed_503`, `limiter_fallbacks`,
    `idem_fail_open`, `check_p99_ms`
- `runs.tsv`, `env.txt`, `server-<variant>.out`, the runner's `<timestamp>/` folders

```bash
python3 loadtests/k6/analyze.py table loadtests/k6/stage-5/R4/results/<name>/summary.tsv
```

## 6. What this script changes on my machine

- **Toxiproxy**: adds and removes the toxic `r4_fault` on the proxy `redis`. The EXIT trap removes it (Ctrl+C
  included). If a run is killed hard: `curl -X DELETE localhost:8474/proxies/redis/toxics/r4_fault`. Only clients
  that use :16379 are affected. Nothing else in `make up` does by default.
- No sudo, no sysctl, no tc.
- Postgres: tenant `r4_t`, its limits, a new API key per run. `.run/r4-tenants.env`.
- Kafka: up to 200 events/s while a cell runs.
- Processes: an ingest-api on :8001 per variant. After the blackhole cell it is stopped with SIGTERM and, if it does
  not exit within 10 s (hung on Redis), SIGKILL.

## 7. Analyze in Grafana

Import `infra/observability/dashboards/stage-5/R4 - Redis latency.json`. Read row 1 per variant across the levels
(latency vs added delay), then row 2: is the in-flight gauge equal to Little's number, and which breaker opened when?
Row 4 says which cells to trust.
