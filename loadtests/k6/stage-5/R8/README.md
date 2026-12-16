# R8 Cache penetration

Why this experiment and what I expect: see [notebook/stage-5/experiments/R8/Explanation.md](../../../../notebook/stage-5/experiments/R8/Explanation.md)

## 1. Run the server

Needs the pipeline (`make up`) and the monitoring (`make monitoring-up`, for postgres-exporter and redis-exporter).
:8001 must be free.

`run.sh` starts a fresh ingest-api for every cell:

```bash
AUTH_SOURCE=postgres AUTH_NEG_TTL_MS=<5000 | 1> PORT=8001 \
  taskset -c 0,6 node --env-file=services/ingest-api/.env services/ingest-api/dist/main.js
```

- Every request's API key goes through the `key` cache:
  - L1: an LRU of at most 10 000 entries
  - L2: redis-cache
  - then Postgres: `SELECT ... FROM api_keys JOIN tenants WHERE key_hash = $1`, through PgBouncer, pool of 4.
- An unknown key is a **negative** answer, cached for `AUTH_NEG_TTL_MS`. The variants:
  - `neg`: 5000 ms, the default
  - `noneg`: 1 ms, so the negative answer expires at once
- Everything else is the default: cache mode `full`, positive TTL 30 s.
- Tenant `r8_t` (limit 2000/s) is the legitimate one. Its key is in `.run/r8-tenants.env`.
- Pinning: the node on cpus `0,6`, k6 on `1,2,3,7,8,9`.

## 2. Run configuration

Each cell is 60 s with two k6 scenarios at once:
- **bad**: 1500 req/s with keys that do not exist. They look like real keys (`epk_` + 43 characters).
- **legit**: 200 req/s with `r8_t`'s key.

| Cell | Bad keys | Negative TTL |
| --- | --- | --- |
| `random:neg` | every key new | 5 s |
| `random:noneg` | every key new | 1 ms |
| `repeat:neg` | the same 50 keys in turn | 5 s |
| `repeat:noneg` | the same 50 keys in turn | 1 ms |

Before each cell, `key:*` is deleted from redis-cache and the node is fresh. Cells are rotated per repeat, with 6 s
between them: 4 × 3 = 12 cells, **about 15 min**.

| Env | Default | What it is |
| --- | --- | --- |
| `CELLS` | `random:neg random:noneg repeat:neg repeat:noneg` | cells |
| `REPEATS` | `3` | repeats |
| `RESULTS_NAME` | `r8-<date>` | results folder |
| `DURATION` / `BAD_RATE` / `LEGIT_RATE` | `60s` / `1500` / `200` | load |
| `POOL` / `NEG_TTL_MS` | `50` / `5000` | repeat pool, the `neg` TTL |
| `PORT` / `SERVER_CPUS` / `GAP` | `8001` / `0,6` / `6` | node |

## 3. Instrumentation needed

Nothing was added to the code for R8.

Custom metrics, ingest-api (`packages/cache`, `cache="key"`):
- `ep_cache_origin_loads_total`, `ep_cache_requests_total{level,result}`, `ep_cache_coalesced_total`
- `ep_cache_l1_entries`, `ep_cache_origin_inflight`, `ep_cache_origin_queue_depth`
- `ep_cache_origin_load_duration_seconds`

Exporters:
- postgres-exporter: `pg_stat_database_xact_commit`
- redis-exporter, `instance="redis://redis-cache:6390"`: `redis_db_keys`, `redis_memory_used_bytes`,
  `redis_commands_processed_total`

Defaults: `process_cpu_seconds_total`, `nodejs_heap_size_used_bytes`, `nodejs_eventloop_lag_p99_seconds`,
`node_cpu_seconds_total`.

k6 (`script.js`; tags `variant`, `pattern`, `scenario`; label `testid=r8-<pattern>-<variant>-n<rep>`):
`k6_http_req_duration_seconds`, `k6_resp_401_total`, `k6_resp_503_total`, `k6_resp_other_total`,
`k6_r8_legit_202_total`, `k6_r8_legit_not202_total`, `k6_dropped_iterations_total`.

## 4. Grafana panels

Dashboard: [R8 - Cache penetration.json](../../../../infra/observability/dashboards/stage-5/R8%20-%20Cache%20penetration.json)
(from `dashboard.spec.json`). `K` = `cache="key",job="eventpulse-nodejs",instance=~".*:8001"`, `L2` =
`instance="redis://redis-cache:6390"`, `[w]` = `$__rate_interval`.

| # | Panel | Query | What it shows |
| --- | --- | --- | --- |
| 1.1 | Key lookups in Postgres | `sum(rate(ep_cache_origin_loads_total{K}[w]))` | the penetration |
| 1.2 | Postgres commits | `sum(rate(pg_stat_database_xact_commit{datname="eventpulse"}[w]))` | the database's view |
| 1.3 | Legit latency | `histogram_quantile(q, sum by (pattern,variant)(rate(k6_http_req_duration_seconds{scenario="legit"}[w])))` | cost to the innocent |
| 2.1 | Lookups by level/result | `sum by (level,result)(rate(ep_cache_requests_total{K}[w]))` | negative hits |
| 2.2 | L1 entries | `max(ep_cache_l1_entries{K})` | LRU pollution |
| 2.3 | L2 keys, memory | `max(redis_db_keys{L2,db="db0"})`, `max(redis_memory_used_bytes{L2})` | negative-cache memory |
| 2.4 | L2 commands | `rate(redis_commands_processed_total{L2}[w])` | L2 work per bad key |
| 2.5 | In flight, queued | `max(ep_cache_origin_inflight{K})`, `..._queue_depth` | origin pressure |
| 2.6 | Lookup p99 | `histogram_quantile(0.99, sum by (le)(rate(ep_cache_origin_load_duration_seconds_bucket{K}[w])))` | pool waits |
| 3.1-3.3 | CPU, heap, host CPU | `process_cpu_seconds_total`, `nodejs_heap_size_used_bytes`, `node_cpu_seconds_total` | resources |
| 4.1-4.4 | Dropped, 503, legit not 202, loop lag | | validity |

Verify in Explore:

```promql
sum by (result) (ep_cache_requests_total{cache="key",instance=~".*:8001"})
redis_db_keys{instance="redis://redis-cache:6390"}
```

## 5. Run it

```bash
loadtests/k6/stage-5/R8/run.sh                                                          # full, about 15 min
DRY_RUN=1 loadtests/k6/stage-5/R8/run.sh                                                # plan only
REPEATS=1 CELLS="random:neg repeat:neg" RESULTS_NAME=r8-trial loadtests/k6/stage-5/R8/run.sh   # trial
```

Watch the cache during a cell:

```bash
watch -n1 'curl -s localhost:8001/metrics | grep -E "^ep_cache_(l1_entries|origin_loads_total)\{cache=\"key\""; docker exec ep-redis-cache redis-cli -p 6390 DBSIZE'
```

Results in `loadtests/k6/stage-5/R8/results/<RESULTS_NAME>/`:
- `summary.tsv`: the shared analyzer columns (ok = 401, fail = 503), plus:
  - Postgres: `auth_loads_s`, `pg_xact_s`
  - cache: `neg_hits`, `coalesced`, `l1_entries_max`, `l2_keys_max`, `l2_mem_max_mb`, `l2_ops_s`
  - node: `node_cpu`
  - k6: `legit_p99_ms`, `bad_p99_ms`, `legit_not202`
- `runs.tsv`, `env.txt`, `server-<variant>.out`

```bash
python3 loadtests/k6/analyze.py table loadtests/k6/stage-5/R8/results/<name>/summary.tsv
```

## 6. What this script changes on my machine

- **redis-cache**: deletes every `key:*` entry before each cell. That includes the entries of the regular ingest-api on
  :8000, which reloads them. During random cells it holds up to about 7 500 short-lived negative entries.
- **Postgres**: tenant `r8_t`, its limits and a new API key per run. About 1500 indexed lookups/s during random
  cells, through PgBouncer.
- Kafka: 200 events/s from the legitimate tenant.
- No sudo, no sysctl, no tc, no Toxiproxy.

## 7. Analyze in Grafana

Import `infra/observability/dashboards/stage-5/R8 - Cache penetration.json`. Compare the four cells in panel 1.1:
negative caching should only matter for `repeat`. Then row 2: what it costs (L2 memory, L1 full) and what it saves
(negative hits). Panel 1.3 shows what the flood costs the real tenant.
