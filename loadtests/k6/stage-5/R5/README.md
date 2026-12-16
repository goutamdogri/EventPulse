# R5 Hot tenant key and token leasing

Why this experiment and what I expect: see [notebook/stage-5/experiments/R5/Explanation.md](../../../../notebook/stage-5/experiments/R5/Explanation.md)

## 1. Run the server

Needs the pipeline (`make up`) and the monitoring (`make monitoring-up`). ep-redis must be the primary
(`scripts/redis.sh info`; after R3: `make redis-failback`). :8001 and :8002 must be free (`make api-multi-stop`).

`run.sh` starts two ingest nodes for each run, in the variant's mode, and stops them afterwards:

```bash
<mode env> REDIS_MODE=standalone RATE_LIMIT_ENABLED=true LIMITER_ALGORITHM=token LIMITER_FAILURE_POLICY=local \
LIMITER_EXPECTED_NODES=2 PORT=8001 taskset -c 0,6  node --env-file=services/ingest-api/.env services/ingest-api/dist/main.js
...                      PORT=8002 taskset -c 4,10 node ...
```

| Variant | Mode env |
| --- | --- |
| `direct` | `LIMITER_MODE=direct`: one `token_bucket.lua` call per request |
| `lease10` / `lease100` / `lease500` | `LIMITER_MODE=lease LEASE_SIZE=N LEASE_TTL_MS=1000`: `lease.lua` takes blocks of N tokens, the node spends them locally |

- Tenant `r5_t`: limit 1000/s, burst 1000, max_inflight 10000. Its key is in `.run/r5-tenants.env`.
- Both nodes share the one bucket `rl:tb:{r5_t}` on ep-redis: the hot key.
- Pinning:
  - :8001 on cpus `0,6`
  - :8002 on cpus `4,10`
  - k6 on `1,2,3,7,8,9`
  - Redis (container) not pinned

## 2. Run configuration

| Part | What | Runs |
| --- | --- | --- |
| A probe | `redis-benchmark` inside ep-redis, database 15: `EVALSHA token_bucket` on one key (`token-hot`) and on 100 000 random keys (`token-spread`), `EVALSHA lease` want 100 on one key (`lease100-hot`); pipeline 1 and 16; 300 000 calls, 50 clients | 3 configs x 2 pipelines x 3 repeats, about 2 min |
| B lease | fresh bucket (5 s idle), k6 2400 req/s for 40 s round-robin over both nodes; variants rotated per repeat | 4 variants x 3 repeats |
| C death | as B, direct and lease500; `kill -KILL` of :8002 at 20 s; k6 re-sends a refused request once to :8001 | 2 variants x 3 repeats |

About **21 min** in total. A, B and C are separate phases, never at the same time.

| Env | Default | What it is |
| --- | --- | --- |
| `PARTS` | `A B C` | parts to run |
| `VARIANTS` / `DEATH_VARIANTS` | `direct lease10 lease100 lease500` / `direct lease500` | modes |
| `REPEATS` | `3` | repeats |
| `RESULTS_NAME` | `r5-<date>` | results folder |
| `DURATION` / `RATE` / `GAP` | `40s` / `2400` / `5` | run shape |
| `LIMIT` / `BURST` / `LEASE_TTL_MS` | `1000` / `1000` / `1000` | tenant and lease |
| `KILL_AT` | `20` | part C kill time (s into k6) |
| `PORTS` / `CPUS` | `8001 8002` / `0,6 4,10` | the two nodes |
| `PROBE_N` / `PROBE_CLIENTS` | `300000` / `50` | part A |

## 3. Instrumentation needed

Nothing was added to the code for R5.

Custom metrics, ingest-api:
- `ep_ratelimit_redis_calls_total{algorithm,outcome}`, `ep_ratelimit_decisions_total{algorithm,decision,source}`
- `ep_ratelimit_lease_requests_total{outcome}`, `ep_ratelimit_lease_granted_tokens_total`,
  `ep_ratelimit_lease_local_hits_total{decision}`, `ep_ratelimit_lease_expired_tokens_total`
- `ep_ratelimit_script_duration_seconds`, `ep_ratelimit_fallback_total`

redis_exporter (`redis-exporter:9121` = ep-redis): `redis_commands_processed_total`,
`redis_cpu_user_seconds_total`, `redis_cpu_sys_seconds_total`.

Defaults: `process_cpu_seconds_total` (nodes), `node_cpu_seconds_total` (node_exporter).

k6 (`script.js`; tags `variant`, `phase`, `node`; label `testid=r5-<part>-<variant>-n<rep>`):
`k6_http_req_duration_seconds`, `k6_resp_202_total`, `k6_resp_429_total`, `k6_resp_other_total`,
`k6_r5_rerouted_total`, `k6_dropped_iterations_total`.

## 4. Grafana panels

Dashboard: [R5 - Token leasing.json](../../../../infra/observability/dashboards/stage-5/R5%20-%20Token%20leasing.json)
(from `dashboard.spec.json`). `[w]` = `$__rate_interval`, `N` = `job="eventpulse-nodejs",instance=~".*:800[12]"`.

| # | Panel | Query | What it shows |
| --- | --- | --- | --- |
| 1.1 | Limiter calls / s | `sum(rate(ep_ratelimit_redis_calls_total{N}[w]))` | the load leasing removes |
| 1.2 | Admitted / s | `sum by (variant,phase)(rate(k6_resp_202_total{testid=~"r5-.*"}[w]))` | stays at the limit |
| 1.3 | All Redis commands / s | `rate(redis_commands_processed_total{instance="redis-exporter:9121"}[w])` | what Redis sees in total |
| 2.1 | Decisions by source | `sum by (decision,source)(rate(ep_ratelimit_decisions_total{N}[w]))` | the mode really ran |
| 2.2 | Lease calls by outcome | `sum by (outcome)(rate(ep_ratelimit_lease_requests_total{N}[w]))` | full / partial / empty |
| 2.3 | Tokens leased, expired | `sum(rate(ep_ratelimit_lease_granted_tokens_total{N}[w]))`, `..._expired_tokens_total` | token flow |
| 2.4 | Leased per node | `sum by (instance)(rate(ep_ratelimit_lease_granted_tokens_total{N}[w]))` | the split, the kill |
| 2.5 | Script p99 | `histogram_quantile(0.99, sum by (le)(rate(ep_ratelimit_script_duration_seconds_bucket{N}[w])))` | cost per call |
| 2.6 | Request p50/p99 | `histogram_quantile(q, sum by (variant,phase)(rate(k6_http_req_duration_seconds[w])))` | client view |
| 3.1 | Redis CPU | `rate(redis_cpu_user_seconds_total[w]) + rate(redis_cpu_sys_seconds_total[w])` | the real saving |
| 3.2 | Node CPU | `rate(process_cpu_seconds_total{N}[w])` | per node |
| 3.3 | Host CPU | `1 - avg(rate(node_cpu_seconds_total{mode="idle",cpu=~"$cpu_..."}[w]))` | pinned groups |
| 4.1-4.4 | Dropped iterations, re-sent, other responses, fallbacks | `k6_dropped_iterations_total`, `k6_r5_rerouted_total`, `k6_resp_other_total`, `ep_ratelimit_fallback_total` | must be 0 (re-sent: only in C) |

Verify in Explore:

```promql
sum by (instance) (ep_ratelimit_redis_calls_total{instance=~".*:800[12]"})
count by (variant, phase) (k6_resp_202_total{testid=~"r5-.*"})
```

## 5. Run it

```bash
loadtests/k6/stage-5/R5/run.sh                                                          # full, about 21 min
DRY_RUN=1 loadtests/k6/stage-5/R5/run.sh                                                # plan only
PARTS=B REPEATS=1 VARIANTS="direct lease100" RESULTS_NAME=r5-trial loadtests/k6/stage-5/R5/run.sh   # trial
```

Watch the hot key during a run:

```bash
watch -n0.5 'docker exec ep-redis redis-cli HGETALL "rl:tb:{r5_t}"'
docker exec ep-redis redis-cli --hotkeys   # needs maxmemory-policy *lfu; otherwise: redis-cli MONITOR | head (heavy)
```

Results in `loadtests/k6/stage-5/R5/results/<RESULTS_NAME>/`:
- `probe.tsv` (part A): config, pipeline, rep, calls_per_s, tokens_per_call
- `summary.tsv` (B and C): the shared analyzer columns, plus:
  - accuracy: `admitted` (k6 202s), `ideal` (= burst + limit x 40 s = 41 000), `acc_err`, `acc_err_pct`
  - Redis: `limiter_calls_s`, `redis_cmds_s`
  - lease counters: `local_hits`, `leased`, `expired`, `fallbacks`
  - part C: `rerouted`
- `kill-<testid>.ms` (part C), `runs.tsv`, `env.txt`, `server-<port>.out`

```bash
python3 loadtests/k6/analyze.py table loadtests/k6/stage-5/R5/results/<name>/summary.tsv
column -t loadtests/k6/stage-5/R5/results/<name>/probe.tsv
```

## 6. What this script changes on my machine

- **Kills a process**: part C sends SIGKILL to the ingest node it started on :8002, once per run.
- **Redis**: part A loads two scripts and writes `rl:tb:r5b:*` keys in **database 15** (up to 100 000 small hashes
  that expire within about 1 s, then deleted). During part A, ep-redis is busy at full speed for about 2 min, and
  every other client of ep-redis gets slower meanwhile.
- Postgres: tenant `r5_t`, its limits, a new API key per run. `.run/r5-tenants.env`.
- Kafka: about 1000 events/s during B and C.
- No sudo, no sysctl, no tc, no Toxiproxy.

## 7. Analyze in Grafana

Import `infra/observability/dashboards/stage-5/R5 - Token leasing.json`. Read row 1 run by run: limiter calls drop
with the lease size, admitted stays flat, and the total Redis commands drop much less. Then `summary.tsv` for the
accuracy (`acc_err` per variant, B vs C), and `probe.tsv` for the ceiling.
