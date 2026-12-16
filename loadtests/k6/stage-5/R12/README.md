# R12 Clock skew

Why this experiment and what I expect: see [notebook/stage-5/experiments/R12/Explanation.md](../../../../notebook/stage-5/experiments/R12/Explanation.md)

## 1. Run the server

`run.sh` starts and stops two ingest-api nodes itself, so nothing must already listen on :8001 / :8002
(`make api-multi-stop`). Needs the Docker stack (`make up`: ep-redis as the ep-main primary, Postgres, admin-api on
:8020) and the monitoring (`make monitoring-up`). The dist must be built with the R12 change:

```bash
pnpm --filter ingest-api build
```

Each run starts both nodes with:

```bash
env AUTH_SOURCE=postgres REDIS_MODE=standalone RATE_LIMIT_ENABLED=true LIMITER_MODE=direct LIMITER_ALGORITHM=<alg> \
  LIMITER_CLOCK=<redis|app> LIMITER_CLOCK_SKEW_MS=<0 on A, the skew on B> LIMITER_FAILURE_POLICY=local LIMITER_EXPECTED_NODES=2 \
  PORT=<8001|8002> SERVER_CPUS=<0,6|4,10> \
  taskset -c "$SERVER_CPUS" node --env-file=services/ingest-api/.env services/ingest-api/dist/main.js
```

Node A (:8001, cpus 0,6) always has the true clock. Node B (:8002, cpus 4,10) is the skewed one. k6 runs on cpus
1,2,3,7,8,9.

## 2. Run configuration

**Tenant.** `r12_t`, limit 200/s with a burst of 200. For the window algorithms that is 200 per 1 s window. It is
seeded through admin-api.

**Load.** k6 sends 1000 req/s in an open model, strictly alternating A, B, A, B, so each node is offered 500/s, 2.5×
the whole limit. Each run lasts 30 s. Before every run, the limiter keys of the tenant (`rl:*{r12_t}*`) are deleted, so
each run starts clean.

**Variants**, written `<clock>-<skew of B in ms>`:

| Variant | What the scripts use for "now" |
| --- | --- |
| `redis-0`, `redis-1000` | the production setting: Redis `TIME` inside the Lua script. B's skew setting exists but is never used, so the skew cannot reach the limiter |
| `app-0`, `app-200`, `app-1000` | `LIMITER_CLOCK=app`, experiment only: each node sends its own time to the script's test variant, with B's time shifted by the skew |

**Algorithms** (`LIMITER_ALGORITHM` of both nodes): `token` (production), `fixed`, `sliding-log`.

**Matrix.** 3 algorithms × 5 variants × 3 repeats = **45 runs, about 35 min**. The variant order rotates per repeat.

| Env | Default | What it is |
| --- | --- | --- |
| `ALGS` | `token fixed sliding-log` | algorithms |
| `VARIANTS` | `redis-0 redis-1000 app-0 app-200 app-1000` | clock and B's skew |
| `REPEATS` | `3` | |
| `DURATION` / `RATE` | `30s` / `1000` | per run, both nodes together |
| `LIMIT` / `BURST` | `200` / `200` | tenant limit |
| `GAP` | `3` | seconds between nodes ready and k6 |
| `PORTS` / `CPUS` | `8001 8002` / `0,6 4,10` | A, B |

## 3. Instrumentation needed

Added for R12 (test and experiment only, refused with `NODE_ENV=production`):

| Code | What it adds |
| --- | --- |
| `packages/ratelimit/src/factory.ts` | `limiterClockFromEnv()` (`LIMITER_CLOCK` = redis \| app, `LIMITER_CLOCK_SKEW_MS`) and `appClockOf()`. `app` loads the existing test variant of each script and sends `Date.now() + skew` as `ARGV[4]` |
| `services/ingest-api/src/config.ts`, `limits/limits.module.ts` | the knobs wired into the direct limiter; `LIMITER_CLOCK=app` with lease mode is refused |
| `packages/ratelimit/src/metrics.ts` | gauge `ep_ratelimit_clock_skew_ms{clock}`: which time source the node's limiter uses, and the skew added to its clock (0 with `redis`) |
| `packages/ratelimit/src/limiter.spec.ts` | a unit test for the knobs |

Existing metrics used:
- `ep_ratelimit_decisions_total{algorithm,decision,source}`
- `ep_ratelimit_fallback_total`, `ep_ratelimit_script_duration_seconds`, `ep_ratelimit_breaker_state`
- `http_requests_total{status}`, `process_cpu_seconds_total`, `node_cpu_seconds_total`

k6 counts admitted and offered requests per node (`r12_ok_a`, `r12_ok_b`, `r12_sent_a`, `r12_sent_b`).

## 4. Grafana panels

Dashboard: [R12 - Clock skew.json](../../../../infra/observability/dashboards/stage-5/R12%20-%20Clock%20skew.json)
(from `dashboard.spec.json`). `I` = `job="eventpulse-nodejs",instance=~".*:(8001|8002)"`.

| # | Panel | Query | What it shows |
| --- | --- | --- | --- |
| 1.1 | Admitted per node | `sum by (instance)(rate(ep_ratelimit_decisions_total{I,decision="allowed"}[w]))` | the split between A and B |
| 1.2 | Admitted in total | `sum(rate(ep_ratelimit_decisions_total{I,decision="allowed"}[w]))` (+ denied) | vs the 200/s limit |
| 2.1 | Clock per node | `max by (instance, clock)(ep_ratelimit_clock_skew_ms{I})` | which variant ran |
| 2.2 | Decisions by algorithm | `sum by (algorithm, decision)(rate(ep_ratelimit_decisions_total{I}[w]))` | |
| 2.3 | Fallbacks | `sum by (reason)(increase(ep_ratelimit_fallback_total{I}[w]))` | must be 0 |
| 3.1 | Script p99 | `histogram_quantile(0.99, … ep_ratelimit_script_duration_seconds_bucket{I} …)` | |
| 3.2-3.3 | Node CPU, pinned cpus | `process_cpu_seconds_total`, `node_cpu_seconds_total{cpu=~"$cpu_node_a"…}` | |
| 4.1 | Responses by status | `sum by (status)(rate(http_requests_total{I}[w]))` | only 202 / 429 |
| 4.2 | Breaker | `max by (instance)(ep_ratelimit_breaker_state{I})` | 0 |

## 5. Run it

```bash
DRY_RUN=1 loadtests/k6/stage-5/R12/run.sh
REPEATS=1 ALGS=token VARIANTS="redis-0 app-1000" RESULTS_NAME=r12-trial loadtests/k6/stage-5/R12/run.sh
loadtests/k6/stage-5/R12/run.sh
```

The first prints the plan only; the second is a trial; the third is the full run (about 35 min).

Results go to `loadtests/k6/stage-5/R12/results/<RESULTS_NAME>/`: `summary.tsv` (one row per run), `runs.tsv`,
`env.txt`, the server logs and the k6 laps. The extra `summary.tsv` columns:

| Columns | What they hold |
| --- | --- |
| `ok_a`, `ok_b`, `sent_a`, `sent_b` | per-node counts |
| `ok_a_s`, `ok_b_s` | admitted per second per node |
| `share_b` | B's share of what was admitted |
| `admitted`, `ideal`, `acc_err_pct` | total vs the exact limiter's answer: token = 200 + 200 × 30; windows = 200 × 30 |
| `fallbacks`, `clock_b` | validity checks |

```bash
python3 loadtests/k6/analyze.py table loadtests/k6/stage-5/R12/results/<name>/summary.tsv
```

## 6. What this script changes on my machine

- Starts and stops two ingest-api nodes on :8001 / :8002 (SIGTERM, then SIGKILL after 10 s).
- Postgres (dev database, via `docker exec ep-postgres psql`): inserts tenant `r12_t` if missing. Through admin-api it
  sets its limits and creates an API key, saved in `.run/r12-tenants.env`.
- Redis (ep-redis, `docker exec … redis-cli`): deletes the keys `rl:*{r12_t}*` before every run and at the end.
- No sudo, no sysctl, no system clock change: the skew lives only in the limiter's view of time (`LIMITER_CLOCK_SKEW_MS`).

## 7. Analyze in Grafana

Import `infra/observability/dashboards/stage-5/R12 - Clock skew.json` and zoom to a run's window from `runs.tsv`. Panel
1.1 shows the split between the nodes, and panel 2.1 shows which clock that run used. Panel 1.2 should stay near
200/s for every run. The exact numbers are `ok_a_s`, `ok_b_s` and `acc_err_pct` in `summary.tsv`.
