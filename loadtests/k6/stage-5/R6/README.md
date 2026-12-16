# R6 Cache stampede and mass expiry

Why this experiment and what I expect: see [notebook/stage-5/experiments/R6/Explanation.md](../../../../notebook/stage-5/experiments/R6/Explanation.md)

## 1. Run the server

Needs the pipeline (`make up`), the monitoring (`make monitoring-up`, for postgres-exporter) and Toxiproxy:

```bash
make toxiproxy   # proxy "pg": localhost:15434 -> postgres:5432
```

:8001 and :8002 must be free (`make api-multi-stop`). `run.sh` starts both nodes for every run, so each run begins
with an empty L1, after deleting the `cfg:*` entries from redis-cache (L2):

```bash
<variant env> DATABASE_URL=<.env URL with host:port = localhost:15434> AUTH_SOURCE=postgres AUTH_CACHE_TTL_MS=3600000 \
CFG_TTL_MS=10000 CACHE_L2=redis PORT=8001 taskset -c 0,6 node --env-file=services/ingest-api/.env services/ingest-api/dist/main.js
...                                                    PORT=8002 taskset -c 4,10 ...
```

| Variant | Env | Defenses |
| --- | --- | --- |
| `naive` | `CACHE_MODE=naive CFG_TTL_JITTER=0` | none: every request that misses loads |
| `sf` | `CACHE_MODE=singleflight CFG_TTL_JITTER=0` | one load per key per node |
| `sf-jitter` | `CACHE_MODE=singleflight CFG_TTL_JITTER=0.2` | + TTL spread over ±20 % |
| `full` | `CACHE_MODE=full CFG_TTL_JITTER=0.2` | + refresh-ahead (XFetch, beta 1) + cross-node lease (one node loads, the other waits for L2) |

- **The config cache.** The cache under test is `cfg` (`packages/tenant-config`). It maps a tenant to a snapshot of
  its config and limits, read on every request. One load is one Postgres statement.
- **The API-key cache is kept out of the way.** `AUTH_CACHE_TTL_MS=3600000` keeps it from expiring, and its L2
  entries are not deleted.
- **Postgres is slowed on purpose.** Its replies come back +20 ms later, through Toxiproxy (latency toxic `r6_pg`,
  downstream). So one load takes about 20 ms, and requests have time to pile up behind it. Only the two R6 nodes use
  :15434.
- **Limits per node, unchanged from the defaults:**
  - `CACHE_PG_POOL_MAX=4`: Postgres connections of the cache.
  - `CACHE_ORIGIN_CONCURRENCY=16`: loads at once.
  - `CACHE_ORIGIN_QUEUE_TIMEOUT_MS=1000`.
- **Tenants:**
  - `r6_hot`: limit 5000/s.
  - `r6_c1` to `r6_c200`: default limits.

  Keys are in `.run/r6-hot.key` and `.run/r6-cold.keys`, created on the first run and reused after.
- **Pinning:**
  - :8001 on cpus `0,6`
  - :8002 on cpus `4,10`
  - k6 on `1,2,3,7,8,9`

## 2. Run configuration

| Part | Load | Question |
| --- | --- | --- |
| `H` hot key | `r6_hot` at 1000 req/s, alternating nodes | how many identical loads per expiry of one hot key? |
| `M` mass expiry | 200 tenants at 2.5 req/s each = 500 req/s, round-robin, each tenant on both nodes | do keys loaded together expire together, and does the origin queue? |

Each run is 60 s with a TTL of 10 s, so 6 load waves (the cold start and 5 expiries). Variants are rotated per
repeat: 2 parts × 4 variants × 3 repeats = 24 runs, **about 32 min**. The +20 ms toxic stays on for the whole
experiment and is removed at the end, or on Ctrl+C.

| Env | Default | What it is |
| --- | --- | --- |
| `PARTS` | `H M` | parts |
| `VARIANTS` | `naive sf sf-jitter full` | cache modes |
| `REPEATS` | `3` | repeats |
| `RESULTS_NAME` | `r6-<date>` | results folder |
| `DURATION` / `TTL_MS` / `PG_DELAY_MS` | `60s` / `10000` / `20` | run, cfg TTL, Postgres delay |
| `HOT_RATE` / `COLD_TENANTS` / `COLD_RATE` | `1000` / `200` / `500` | load |
| `PORTS` / `CPUS` / `GAP` | `8001 8002` / `0,6 4,10` / `5` | nodes |
| `TOXI_URL` / `PG_PROXY_PORT` | `:8474` / `15434` | Toxiproxy |

## 3. Instrumentation needed

Nothing was added to the code for R6.

Custom metrics, ingest-api (`packages/cache`, label `cache="cfg"`):
- `ep_cache_requests_total{level,result}`
- `ep_cache_origin_loads_total{outcome}`, `ep_cache_origin_load_duration_seconds`
- `ep_cache_coalesced_total`, `ep_cache_lease_waits_total{outcome}`, `ep_cache_refresh_ahead_total{outcome}`
- `ep_cache_origin_inflight`, `ep_cache_origin_queue_depth`, `ep_cache_stale_served_total`

postgres-exporter: `pg_stat_database_xact_commit`, `pg_stat_database_numbackends`.

Defaults: `process_cpu_seconds_total`, `nodejs_eventloop_lag_p99_seconds`, `node_cpu_seconds_total`.

k6 (`script.js`; tags `variant`, `part`; label `testid=r6-<part>-<variant>-n<rep>`): `k6_http_req_duration_seconds`,
`k6_r6_slow_total` (> 15 ms), `k6_resp_202_total`, `k6_resp_503_total`, `k6_resp_other_total`,
`k6_dropped_iterations_total`.

## 4. Grafana panels

Dashboard: [R6 - Cache stampede.json](../../../../infra/observability/dashboards/stage-5/R6%20-%20Cache%20stampede.json)
(from `dashboard.spec.json`). `C` = `cache="cfg",job="eventpulse-nodejs",instance=~".*:800[12]"`, `[w]` = `$__rate_interval`.

| # | Panel | Query | What it shows |
| --- | --- | --- | --- |
| 1.1 | Origin loads / s | `sum(rate(ep_cache_origin_loads_total{C}[w]))` | the queries each expiry sends |
| 1.2 | Latency p99, slow / s | `histogram_quantile(0.99, sum by (variant,part)(rate(k6_http_req_duration_seconds[w])))`, `sum by (variant,part)(rate(k6_r6_slow_total[w]))` | who waited |
| 2.1 | Lookups | `sum by (level,result)(rate(ep_cache_requests_total{C}[w]))` | misses per level |
| 2.2 | Coalesced | `sum(rate(ep_cache_coalesced_total{C}[w]))` | single-flight at work |
| 2.3 | Refresh-ahead, lease | `sum by (outcome)(rate(ep_cache_refresh_ahead_total{C}[w]))`, `..._lease_waits_total` | full's defenses |
| 2.4 | In flight, queued | `sum by (instance)(ep_cache_origin_inflight{C})`, `..._origin_queue_depth` | origin limit |
| 2.5 | Load p50/p99 | `histogram_quantile(q, sum by (le)(rate(ep_cache_origin_load_duration_seconds_bucket{C}[w])))` | pool waits |
| 2.6 | Postgres commits / s | `sum(rate(pg_stat_database_xact_commit{datname="eventpulse"}[w]))` | the database's view |
| 3.1-3.3 | Node CPU, Postgres backends, host CPU | `process_cpu_seconds_total`, `pg_stat_database_numbackends`, `node_cpu_seconds_total` | resources |
| 4.1-4.4 | Dropped, non-202, stale served, loop lag | | must be 0 / low |

Verify in Explore:

```promql
sum by (instance) (ep_cache_origin_loads_total{cache="cfg",instance=~".*:800[12]"})
count by (variant, part) (k6_http_reqs_total{testid=~"r6-.*"})
```

## 5. Run it

```bash
loadtests/k6/stage-5/R6/run.sh                                                         # full, about 32 min
DRY_RUN=1 loadtests/k6/stage-5/R6/run.sh                                               # plan only
PARTS=H REPEATS=1 VARIANTS="naive sf" RESULTS_NAME=r6-trial loadtests/k6/stage-5/R6/run.sh   # trial
```

Watch the waves live:

```bash
watch -n0.5 'curl -s localhost:8001/metrics | grep -E "^ep_cache_(origin_loads_total|coalesced_total|origin_inflight)\{cache=\"cfg\""'
docker exec ep-redis-cache redis-cli -p 6390 --scan --pattern 'cfg:*' | head   # the L2 entries
```

Results in `loadtests/k6/stage-5/R6/results/<RESULTS_NAME>/`:
- `summary.tsv`: one row per run (the shared analyzer columns), plus:
  - loads: `loads`, `loads_per_wave` (= loads / 6), `peak_loads_s`
  - defenses: `coalesced`, `lease_waits`, `refresh_ahead`
  - origin: `inflight_max`, `queue_max`, `load_p99_ms`, `stale_served`
  - k6: `p999_ms`, `slow_reqs`
- `runs.tsv`, `env.txt`, `server-<port>.out`

```bash
python3 loadtests/k6/analyze.py table loadtests/k6/stage-5/R6/results/<name>/summary.tsv
```

## 6. What this script changes on my machine

- **Toxiproxy**: the toxic `r6_pg` (+20 ms) on the proxy `pg` for the whole run. It is removed at the end and by the
  EXIT trap. By hand: `curl -X DELETE localhost:8474/proxies/pg/toxics/r6_pg`.
- **redis-cache**: deletes every `cfg:*` key before each run. That includes the entries of the regular ingest-api on
  :8000, which simply reloads them.
- **Postgres**: 201 tenants (`r6_hot`, `r6_c1`..`r6_c200`), one limits row and 201 API keys, once. The R6 nodes
  connect straight to Postgres :5432 through the proxy (not through PgBouncer), with at most 4 connections each.
- Kafka: up to 1000 events/s.
- No sudo, no sysctl, no tc.

## 7. Analyze in Grafana

Import `infra/observability/dashboards/stage-5/R6 - Cache stampede.json`. Per run, count the spikes in panel 1.1 and
their height. Then row 2 tells which defense removed them: coalesced (single-flight), the spread of the spikes
(jitter), refresh-ahead or lease waits (full).
