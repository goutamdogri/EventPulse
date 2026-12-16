# R7 Stale configuration and lost invalidation

Why this experiment and what I expect: see [notebook/stage-5/experiments/R7/Explanation.md](../../../../notebook/stage-5/experiments/R7/Explanation.md)

## 1. Run the server

Needs the whole pipeline (`make up`), so the outbox-relay must be listening on :8021, plus the monitoring
(`make monitoring-up`). :8001 and :8002 must be free (`make api-multi-stop`).

`run.sh` starts both nodes for every run:

```bash
<variant env> AUTH_SOURCE=postgres PORT=8001 taskset -c 0,6  node --env-file=services/ingest-api/.env services/ingest-api/dist/main.js
...                                PORT=8002 taskset -c 4,10 ...
```

| Variant | Env / action | What ends the staleness |
| --- | --- | --- |
| `on` | `CFG_INVALIDATION=on`, TTL default 300 s | config.changed, as normal |
| `delayed` | as `on`, and the outbox-relay is **frozen** (`kill -STOP`) from before the change until 20 s after it (`kill -CONT`) | the late config.changed |
| `lost-ttl30` | `CFG_INVALIDATION=off CFG_TTL_MS=30000` | the cache entry's TTL (30 s ± 20 %) |
| `lost-ttl10` | `CFG_INVALIDATION=off CFG_TTL_MS=10000` | the TTL (10 s ± 20 %) |

- Cache mode, jitter and L2 are the defaults: `full`, ±20 %, redis-cache.
- Tenant `r7_t`; its key is in `.run/r7-tenants.env`.
- Before each run the limit is set back to 1000/s burst 1000, and `cfg:r7_t` is deleted from L2.
- Pinning:
  - :8001 on cpus `0,6`
  - :8002 on cpus `4,10`
  - k6 on `1,2,3,7,8,9`

## 2. Run configuration

- Every run is 60 s at 500 req/s (alternating nodes), well under the old limit.
- At 15 s a second k6 scenario PUTs the new limits through admin-api: **100/s, burst 100**. The time the PUT returns
  is the change time.
- From then on, every 202 is classified:
  - `RateLimit-Remaining` > 100: the node still used the **old** limits. A burst-100 bucket can never report more
    than 100.
  - otherwise: the new limits.
- **Staleness per node** = the last old-limit response − the change time.
- Variants are rotated per repeat: 4 × 3 = 12 runs, **about 16 min**.

| Env | Default | What it is |
| --- | --- | --- |
| `VARIANTS` | `on delayed lost-ttl30 lost-ttl10` | variants |
| `REPEATS` | `3` | repeats |
| `RESULTS_NAME` | `r7-<date>` | results folder |
| `DURATION` / `RATE` / `CHANGE_AT` | `60s` / `500` / `15` | run shape |
| `DELAY` | `20` | delayed: s the relay stays frozen after the change |
| `OLD_RATE` / `OLD_BURST` / `NEW_RATE` / `NEW_BURST` | `1000` / `1000` / `100` / `100` | the change |
| `K6_START_S` | `1` | delayed: about how long k6 takes to start (aligns the thaw) |
| `PORTS` / `CPUS` / `RELAY_PORT` / `GAP` | `8001 8002` / `0,6 4,10` / `8021` / `5` | processes |

## 3. Instrumentation needed

Nothing was added to the code for R7.

Custom metrics:
- ingest-api (`packages/config-invalidator`): `ep_cache_invalidation_lag_seconds`,
  `ep_cache_invalidation_events_total{kind,outcome}`, `ep_cache_invalidation_flushes_total{reason}`,
  `ep_cache_invalidation_caught_up`
- ingest-api (`packages/cache`): `ep_cache_origin_loads_total`, `ep_cache_invalidations_total{source}`
- outbox-relay: `ep_outbox_unpublished`

Defaults: `process_cpu_seconds_total`, `node_cpu_seconds_total`.

k6 (`script.js`; tags `variant`, `node`; label `testid=r7-<variant>-n<rep>`):
- Trends of epoch ms: `r7_change_epoch`, `r7_old_epoch{node}`, `r7_429_epoch{node}`
- Counters: `r7_ok_after`, `resp_202`, `resp_429`, `resp_other`
- `k6_http_reqs_total{status,node}`, `k6_dropped_iterations_total`

## 4. Grafana panels

Dashboard: [R7 - Stale config.json](../../../../infra/observability/dashboards/stage-5/R7%20-%20Stale%20config.json)
(from `dashboard.spec.json`). `N` = `job="eventpulse-nodejs",instance=~".*:800[12]"`, `[w]` = `$__rate_interval`.

| # | Panel | Query | What it shows |
| --- | --- | --- | --- |
| 1.1 | Responses by class | `sum by (variant)(rate(k6_resp_202_total{testid=~"r7-.*"}[w]))`, same for `_429_` | when the new limit bites |
| 1.2 | 202 per node | `sum by (node)(rate(k6_http_reqs_total{testid=~"r7-.*",status="202"}[w]))` | each node switches alone |
| 2.1 | Invalidation lag p99 | `histogram_quantile(0.99, sum by (le)(rate(ep_cache_invalidation_lag_seconds_bucket{N}[w])))` | commit → applied |
| 2.2 | Invalidation events | `sum by (kind,outcome)(rate(ep_cache_invalidation_events_total{N}[w]))` | messages handled |
| 2.3 | Loads, invalidations | `sum by (instance)(rate(ep_cache_origin_loads_total{cache="cfg",N}[w]))`, `ep_cache_invalidations_total` | TTL reloads |
| 2.4 | Caught up | `ep_cache_invalidation_caught_up{N}` | a late message is invisible |
| 2.5 | Outbox backlog | `max(ep_outbox_unpublished{job="eventpulse-outbox-relay"})` | the waiting row |
| 2.6 | Gap flushes | `sum by (reason)(increase(ep_cache_invalidation_flushes_total{N}[w]))` | only ready |
| 3.1-3.2 | Node CPU, host CPU | `process_cpu_seconds_total`, `node_cpu_seconds_total` | resources |
| 4.1-4.3 | Dropped, other, 429s before the change | | validity |

Verify in Explore:

```promql
sum by (instance) (ep_cache_invalidation_events_total{instance=~".*:800[12]"})
count by (variant) (k6_resp_202_total{testid=~"r7-.*"})
```

## 5. Run it

```bash
loadtests/k6/stage-5/R7/run.sh                                                  # full, about 16 min
DRY_RUN=1 loadtests/k6/stage-5/R7/run.sh                                        # plan only
REPEATS=1 VARIANTS="on lost-ttl10" RESULTS_NAME=r7-trial loadtests/k6/stage-5/R7/run.sh   # trial
```

Results in `loadtests/k6/stage-5/R7/results/<RESULTS_NAME>/`:
- `summary.tsv`: one row per run, with these extra columns:
  - `stale_ms_8001`, `stale_ms_8002`: last old-limit response after the change. 0 = none seen, which means under
    one request interval (about 4 ms).
  - `first429_ms_*`: first 429, relative to the change.
  - `relay_paused_ms`: delayed only, the thaw minus the change.
  - `ok_after`, `excess`: 202s after the change, minus what 100/s plus burst 100 allows. These are the requests the
    stale limit let through.
  - `inval_lag_p99_ms`, `inval_events`, `cfg_loads` (Prometheus)
- `thaw-<testid>.ms`, `runs.tsv`, `env.txt`, `server-<port>.out`

```bash
python3 loadtests/k6/analyze.py table loadtests/k6/stage-5/R7/results/<name>/summary.tsv
```

## 6. What this script changes on my machine

- **Freezes the pipeline's outbox-relay** (the process listening on :8021, which this script did not start) with
  `kill -STOP` for about 35 s per `delayed` run. While it is frozen, no admin change reaches Kafka. The EXIT trap
  always sends `kill -CONT`. If the script is killed hard: `kill -CONT $(ss -Htlnp '( sport = :8021 )' | grep -o
  'pid=[0-9]*' | cut -d= -f2)`.
- **Changes tenant config**: tenant `r7_t`, its limits (changed twice per run), and a new API key per run. Each
  change also goes out as a config.changed message to every consumer.
- redis-cache: deletes `cfg:r7_t` before each run.
- The admin API key is passed to k6 as an environment variable, so the change happens inside the run.
- No sudo, no sysctl, no tc.

## 7. Analyze in Grafana

Import `infra/observability/dashboards/stage-5/R7 - Stale config.json`. For each run, find the 15 s mark and how long
the 202 line stays at 500/s after it (panel 1.1, per node in 1.2). Panel 2.1 shows the server-side lag for `on` and
`delayed`. For the lost variants, panel 2.3 shows the TTL reload that finally brought the new limit.
