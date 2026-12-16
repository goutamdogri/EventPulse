# R1 Limiter algorithm comparison

Why this experiment and what I expect: see [notebook/stage-5/experiments/R1/Explanation.md](../../../../notebook/stage-5/experiments/R1/Explanation.md)

R1 has two parts that `run.sh` runs one after the other:

- **A. bench**: the four limiters alone, called straight against Redis by `tools/limiter-bench` (no HTTP). The bench
  keeps the send time and the decision of every single request, so this is where I measure accuracy (admitted vs the
  ideal, the most admitted in any 1 s), Redis commands and CPU per request, and bytes per tenant.
- **B. http**: the same kind of traffic through the real `POST /v1/events` path, sent by k6. I start my own
  ingest-api on :8001 for each variant, so this part shows what the limiter adds to a real request.

## 1. Run the server

Part A needs only Redis (`ep-main` on localhost:6379; the bench uses database 15 and deletes its own keys at the end).

Part B needs the pipeline and the monitoring:

```bash
make up              # Postgres, Redis ep-main + Sentinels, Kafka, admin-api :8020, ingest-api :8000, ...
make monitoring-up   # Prometheus :9090, Grafana, node_exporter, redis_exporter
```

`run.sh` starts and stops **its own** ingest-api for every variant. It does not touch the one `make up` runs on :8000:

```bash
LIMITER_ALGORITHM=<variant> LIMITER_MODE=direct PORT=8001 \
  taskset -c 0,6 node --env-file=services/ingest-api/.env services/ingest-api/dist/main.js
```

- `node --env-file` never overrides a variable that is already set, so the `LIMITER_ALGORITHM` and `PORT` on the
  command line win over `services/ingest-api/.env`.
- `off` means `RATE_LIMIT_ENABLED=false`: no limiter call at all, only the payload cap. This is the baseline for the
  added latency.
- `LIMITER_MODE=direct` is forced so a `lease` setting in `.env` cannot sneak in (lease only works with token).
- Pinning: ingest-api on cpus `0,6` (`SERVER_CPUS`), k6 on `1,2,3,7,8,9` (runner.sh `K6_CPUS` default). Redis runs
  in its container and the bench process is not pinned.
- Port 8001 is already a target of the Prometheus job `eventpulse-nodejs` (`infra/compose/prometheus-config.yml`),
  so the new node is scraped without any config change. Nothing else may listen on :8001 (`make api-multi-stop` if
  `api-multi` is running): `run.sh` checks this.
- Tenants: `run.sh` creates `r1_t0` .. `r1_t9` through the admin API with `rate_per_s = burst = 50`, and one API key
  each. The keys are written to `.run/r1-tenants.env` (git-ignored). Running it again reuses the tenants and makes
  new keys.

Check by hand that the node came up with the right algorithm:

```bash
curl -s localhost:8001/metrics | grep '^ep_ratelimit_script_duration_seconds_count'   # label algorithm="..."
```

## 2. Run configuration

**Part A, per repeat**: every bench call runs all four algorithms in turn on the same arrivals (same seed). The order
rotates by one each repeat (repeat 2 starts with `sliding`, repeat 3 with `token`). The seed is the repeat number.

| Config | Pattern | Tenants | Limit (rate = burst) | Offered | Duration |
| --- | --- | --- | --- | --- | --- |
| `bursty-aligned` | 1 s on at 4 x limit, 1 s off; bursts start on a wall-clock second | 100 | 50 | 2 x limit on average | 20 s |
| `bursty-straddle` | the same, started 500 ms after the second (`--offset-ms 500`) | 100 | 50 | 2 x limit | 20 s |
| `boundary` | `limit` requests 1 ms before and 1 ms after every second | 100 | 50 | 2 x limit, all at the edges | 20 s |
| `mem-10`, `mem-100`, `mem-1000` | steady | 20, 20, 2 | 10, 100, 1000 | 1.5 x limit | 10 s each |

**Part B, per repeat**: 5 variants (`fixed sliding token sliding-log off`), rotated each repeat, 60 s each. 10 tenants,
limit 50/s each. k6 runs at 2000 iterations/s (10 tenants x 50 x FACTOR 2 x 2). An iteration only sends a request
when the wall clock is in the "on" half of a 2 s cycle, which starts 500 ms after an even second. So every burst
covers the second half of one limiter window and the first half of the next. Before each run there is one warm-up
request per tenant (it fills the auth and config caches), then `GAP` seconds of rest.

Total: about 20 min for A + 21 min for B = **about 41 min** (`DRY_RUN=1` prints it for the current settings).

| Env | Default | What it is |
| --- | --- | --- |
| `PARTS` | `bench http` | which parts to run |
| `REPEATS` | `3` | repeats of every config / variant |
| `RESULTS_NAME` | `r1-<date>` | results folder name |
| `ALGORITHMS` | `fixed sliding token sliding-log` | bench algorithms (`lease` exists in the bench but is not part of R1) |
| `LIMIT` | `50` | rate_per_s and burst of every tenant (A bursty/boundary and B) |
| `FACTOR` | `2` | mean offered load / limit; the square wave peaks at 2 x FACTOR |
| `OFFSET_MS` | `500` | how far after a wall-clock second a burst starts (A straddle config and all of B) |
| `BENCH_TENANTS` / `BENCH_DURATION` / `BENCH_CONCURRENCY` | `100` / `20s` / `64` | bench size |
| `MEM_LIMITS` / `MEM_DURATION` | `10 100 1000` / `10s` | memory sweep |
| `BENCH_REDIS_URL` | `redis://localhost:6379/15` | where the bench writes its keys |
| `HTTP_VARIANTS` | `fixed sliding token sliding-log off` | part B variants |
| `TENANTS` | `10` | part B tenants |
| `HTTP_DURATION` | `60s` | part B run length (a whole number of 2 s cycles) |
| `PORT` / `SERVER_CPUS` | `8001` / `0,6` | R1's ingest node |
| `GAP` | `10` | seconds of rest before every http run (buckets refill, windows expire) |
| `ADMIN_URL` / `PROM_URL` | `:8020` / `:9090` | admin API for seeding, Prometheus for the summary columns |

## 3. Instrumentation needed

Nothing new on the server: every metric below already existed (Stage 5 steps 3-6).

**Code added for R1:** `tools/limiter-bench`: option `--offset-ms` (`offsetMs` in `src/run.ts`, `src/cli.ts`). It
moves the start of a bench run off the wall-clock second, so the bursty pattern can straddle window edges. The
default is 0, which is the old behaviour. ADDED BY R1.

prom-client defaults (job `eventpulse-nodejs`, instance `:8001`):
- `process_cpu_user_seconds_total`, `process_cpu_system_seconds_total`
- `nodejs_eventloop_lag_p99_seconds`

Custom server metrics (ingest-api, `packages/ratelimit/src/metrics.ts`, `services/ingest-api/src/limits/limit-metrics.ts`):
- `ep_ingest_limit_check_duration_seconds{outcome}` (histogram): the whole pre-body check
- `ep_ratelimit_script_duration_seconds{algorithm}` (histogram): one limiter EVALSHA round trip
- `ep_ratelimit_redis_calls_total{algorithm,outcome}`
- `ep_ratelimit_decisions_total{algorithm,decision,source}`
- `ep_ratelimit_requests_total{tenant,decision}`
- `ep_ratelimit_fallback_total{policy,reason}`

redis_exporter (job `redis`, instance `redis-exporter:9121` = ep-main):
- `redis_commands_total{cmd}`, `redis_commands_duration_seconds_total{cmd}`
- `redis_cpu_user_seconds_total`, `redis_cpu_sys_seconds_total`, `redis_memory_used_bytes`

k6 (`script.js`, through runner.sh remote write, label `testid=r1-http-<variant>-n<rep>`, tag `algorithm`):
- `k6_resp_202_total`, `k6_resp_429_total`, `k6_resp_other_total`: response classes
- `k6_r1_admitted_total{tenant}`: 202s per tenant
- `k6_dropped_iterations_total`

node_exporter: `node_cpu_seconds_total`.

Bench (no Prometheus, in its JSON): admitted, ideal admitted for a sliding log and a token bucket, max admitted by
one tenant in any 1 s, scripts and commands per request (Redis `INFO commandstats` before/after), Redis CPU per 1000
requests (`INFO cpu`), `MEMORY USAGE` per tenant key, call latency p50/p99/p999, and how late the bench sent
(schedule lag).

## 4. Grafana panels

Dashboard: [R1 - Limiter algorithms.json](../../../../infra/observability/dashboards/stage-5/R1%20-%20Limiter%20algorithms.json)
(generated from `dashboard.spec.json` in this folder). `[w]` = `$__rate_interval`, `:8001` = `instance=~".*:8001"`,
`main` = `instance="redis-exporter:9121"`.

| # | Panel | Query | What it shows |
| --- | --- | --- | --- |
| 1.1 | Admitted / s by algorithm | `sum by (algorithm)(rate(k6_resp_202_total{testid=~"r1-http-.*"}[w]))` + `vector(500)` | what each algorithm lets through vs the sustained limit |
| 1.2 | Refused / s | `sum by (algorithm)(rate(k6_resp_429_total{...}[w]))` | the 429s |
| 1.3 | Admitted / s per tenant | `sum by (tenant)(rate(ep_ratelimit_requests_total{tenant=~"r1_.*",decision="allowed"}[w]))` | the tenants get the same treatment |
| 1.4 | Limit check p50/p99 by outcome | `histogram_quantile(q, sum by (le,outcome)(rate(ep_ingest_limit_check_duration_seconds_bucket{:8001}[w])))` | added latency (vs `outcome=disabled`) |
| 2.1 | Script round trip by algorithm | `histogram_quantile(q, sum by (le,algorithm)(rate(ep_ratelimit_script_duration_seconds_bucket{:8001}[w])))` | the limiter call itself |
| 2.2 | Redis commands / s by command | `topk(10, sum by (cmd)(rate(redis_commands_total{main}[w])))` | each algorithm's command fingerprint |
| 2.3 | Redis commands per limiter call | `sum(rate(redis_commands_total{main}[w])) / sum(rate(ep_ratelimit_redis_calls_total{:8001}[w]))` | cost per call (part B only) |
| 2.4 | Decisions by algorithm / decision / source | `sum by (algorithm,decision,source)(rate(ep_ratelimit_decisions_total{:8001}[w]))` | allowed vs denied, all from redis |
| 2.5 | Redis memory used | `redis_memory_used_bytes{main}` | the sliding log's memory step in mem-1000 |
| 2.6 | Redis command time / s | `topk(8, sum by (cmd)(rate(redis_commands_duration_seconds_total{main}[w])))` | where Redis CPU goes |
| 3.1 | ingest-api CPU | `rate(process_cpu_user_seconds_total{:8001}[w])`, system | API cost per variant |
| 3.2 | Redis CPU | `rate(redis_cpu_user_seconds_total{main}[w]) + rate(redis_cpu_sys_seconds_total{main}[w])` | Redis cost |
| 3.3 | Host CPU: server vs k6 cpus | `1 - avg(rate(node_cpu_seconds_total{mode="idle",cpu=~"$cpu_server"}[w]))`, same for `$cpu_k6` | pinned cpus busy |
| 4.1 | k6 dropped iterations | `sum by (testid)(rate(k6_dropped_iterations_total{testid=~"r1-http-.*"}[w]))` | must be 0 |
| 4.2 | Neither 202 nor 429 | `sum by (algorithm)(rate(k6_resp_other_total{...}[w]))` | must be 0 |
| 4.3 | Limiter fallbacks | `sum by (policy,reason)(rate(ep_ratelimit_fallback_total{:8001}[w]))` | must be 0 |
| 4.4 | Event-loop lag p99 | `nodejs_eventloop_lag_p99_seconds{:8001}` | keep under 20 ms |

Verify in Grafana Explore after part B started:

```promql
count by (algorithm) (k6_resp_202_total{testid=~"r1-http-.*"})
count by (algorithm) (ep_ratelimit_script_duration_seconds_count{instance=~".*:8001"})
```

## 5. Run it

From the repo root or from this folder:

```bash
loadtests/k6/stage-5/R1/run.sh                                         # the full experiment, about 41 min
DRY_RUN=1 loadtests/k6/stage-5/R1/run.sh                               # the plan and the order; runs nothing
REPEATS=1 RESULTS_NAME=r1-trial loadtests/k6/stage-5/R1/run.sh         # plumbing trial, never quoted
PARTS=bench loadtests/k6/stage-5/R1/run.sh                             # only part A (needs only Redis)
REPEATS=1 HTTP_VARIANTS="token off" PARTS=http RESULTS_NAME=r1-trial loadtests/k6/stage-5/R1/run.sh
```

One bench call by hand (what part A does for one config):

```bash
pnpm --filter @eventpulse/ratelimit build
node tools/limiter-bench/src/cli.ts --algorithms fixed,sliding,token,sliding-log --pattern bursty \
  --tenants 100 --duration 20s --rate 50 --burst 50 --factor 2 --offset-ms 500 --out /tmp/r1-one.json
```

One http case by hand, with the node from section 1 already running on :8001 and the tenants seeded:

```bash
. .run/r1-tenants.env
cd loadtests/k6 && RESULTS_NAME=r1-manual LABEL=r1-http-token-manual SCRIPT=stage-5/R1/script.js \
  BASE_URL=http://localhost:8001 ROUTE=/healthz RATE=2000 DURATION=60s OFFSET_MS=500 ALGORITHM=token \
  R1_KEYS="$R1_KEYS" ./runner.sh
```

Watch while it runs (another terminal):

```bash
watch -n1 'curl -s localhost:8001/metrics | grep -E "^ep_ratelimit_decisions_total"'
docker exec ep-redis redis-cli --stat     # ops/s and memory of ep-main, once a second
```

Results go to `loadtests/k6/stage-5/R1/results/<RESULTS_NAME>/`:
- `bench.tsv`: part A, one row per (repeat, config, algorithm)
- `bench/<config>-n<rep>.json` (full bench report), `.md` (its table), `.log`
- `summary.tsv`: part B, one row per http run (shared `analyze.py`), with the columns `admitted_per_burst`,
  `check_p50_ms`, `check_p99_ms`, `script_p99_ms`, `redis_cmds_per_req`, `redis_cpu_ms_per_1k`, `api_cpu_pct`
  (read from Prometheus over the run's window)
- `runs.tsv`: testid, phase, start/end epoch, status (zoom Grafana to these windows)
- `env.txt`, `server-<variant>.out`, and runner.sh's `<timestamp>/` folders with the k6 lap JSONs and `manifest.md`

```bash
python3 loadtests/k6/analyze.py table loadtests/k6/stage-5/R1/results/<name>/summary.tsv
column -t loadtests/k6/stage-5/R1/results/<name>/bench.tsv | less -S
```

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc.
- Postgres (dev database): inserts the tenants `r1_t0` .. `r1_t9` (`ON CONFLICT DO NOTHING`); the admin API sets
  their limits and creates a new API key for each on every run. Old keys stay valid (revoke them with the admin API).
- `.run/r1-tenants.env`: the keys.
- Redis database 15: the bench's keys, deleted at the end of every bench call (SCAN by its run id). Redis database 0:
  limiter keys `rl:fw|sw|tb|sl:{r1_tN}` (they expire on their own within seconds) and the usage counters of the R1
  tenants.
- Kafka: every admitted request of part B becomes an event of the `r1_t*` tenants (about 500/s while a run is on).
- Processes: it starts an ingest-api on :8001 and stops it with SIGTERM after every run and on exit (Ctrl+C included,
  EXIT trap). It never stops the ingest-api on :8000.

## 7. Analyze in Grafana

Import `infra/observability/dashboards/stage-5/R1 - Limiter algorithms.json` (Dashboards -> New -> Import, pick the
Prometheus datasource for `ds`). The `cpu_server` / `cpu_k6` text boxes hold the pinned cpus; change them if the
pinning changes.

Read it in this order, zoomed to the windows in `runs.tsv`:
1. Row 4 first: no dropped iterations, no other responses, no fallbacks, low event-loop lag. Otherwise the run is not
   a clean comparison.
2. Row 1: admitted per algorithm and the limit-check latency against `off`.
3. Row 2: why. The command fingerprint, the script time, the memory step during part A's `mem-1000`.
4. Row 3: where the CPU went.

Accuracy and memory per tenant come from `bench.tsv`, not from Grafana: Prometheus scrapes once a second and cannot
see how many requests one tenant got inside one particular second.
