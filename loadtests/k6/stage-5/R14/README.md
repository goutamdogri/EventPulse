# R14 Client behavior after 429

Why this experiment and what I expect: see [notebook/stage-5/experiments/R14/Explanation.md](../../../../notebook/stage-5/experiments/R14/Explanation.md)

## 1. Run the server

`run.sh` starts and stops one ingest node itself, for every run, on **:8001** (cpus 0,6). It is scraped by the
Prometheus job `eventpulse-nodejs`. k6 runs on cpus 1,2,3,7,8,9.

Needs:
- the stack from `make up` (Postgres, Redis `ep-redis` as primary, admin-api on :8020)
- the monitoring (`make monitoring-up`)
- `services/ingest-api` built (`pnpm --filter ingest-api build`)
- **:8001 free** (`make api-multi-stop` if the multi-node launcher runs)

The node runs with `AUTH_SOURCE=postgres`, `LIMITER_MODE=direct`, `LIMITER_ALGORITHM=token` and
`LIMITER_FAILURE_POLICY=local`. The run deletes both tenants' limiter keys before it starts, so every run begins with
a full bucket.

## 2. Run configuration

**Tenants** (seeded through admin-api; the keys go to `.run/r14-tenants.env`):

| Tenant | Limit | Traffic |
| --- | --- | --- |
| `r14_t` (limited) | 200/s, burst 200 | the client population below |
| `r14_n` (neighbor) | 1000/s, burst 1000 | 50 req/s constant, never retried: it only measures what the others cost |

**Demand** (k6 `ramping-arrival-rate`, one iteration = one event to deliver): 150 events/s for 10 s, then **600/s
for 30 s** (3× the limit), then 150/s for 50 s. That is 90 s per run. Every event keeps the same `event_id` on its
retries.

**Variable: the client's 429 handling** (`CLIENT`):

| Client | On a 429 | Gives up |
| --- | --- | --- |
| `immediate` | retries at once | when the event is 30 s old (`DEADLINE_S`) |
| `immediate-cap` | retries at once | after 3 retries (`MAX_RETRIES`) |
| `honor` | waits `Retry-After` exactly | after 3 retries |
| `honor-jitter` | waits `Retry-After` + uniform [0, 1 s): `lib/retry-after.js`, the documented SDK rule | after 3 retries |

**Matrix.** 4 clients × 3 repeats = **12 runs, about 21 min**. The order of the clients rotates by one per repeat.

| Env | Default | What it is |
| --- | --- | --- |
| `CLIENTS` | `immediate immediate-cap honor honor-jitter` | |
| `REPEATS` | `3` | |
| `BASE_RATE`, `SPIKE_RATE` | `150`, `600` | events/s |
| `WARM_S`, `SPIKE_S`, `RECOVER_S` | `10`, `30`, `50` | |
| `MAX_RETRIES`, `DEADLINE_S` | `3`, `30` | |
| `MAX_VUS` | `4000` | k6 VUs for the clients (waiting clients hold a VU) |
| `NEIGHBOR_RATE` | `50` | |
| `LIMIT`, `BURST` | `200`, `200` | the limited tenant |
| `RESULTS_NAME` | `r14-<date>` | |

## 3. Instrumentation needed

Nothing was added to the services. The client-side numbers come from custom k6 metrics in `script.js`:

| k6 metric | What it counts |
| --- | --- |
| `resp_202` / `resp_429` / `resp_other` | every request of the limited tenant |
| `r14_events`, `r14_delivered`, `r14_gave_up` | events: wanted, delivered, abandoned |
| `r14_attempts` | requests per event (Trend) |
| `r14_event_ms` | first try → delivered (Trend) |
| `r14_req_warm` / `r14_req_spike` / `r14_req_recover` | requests per phase (offered load) |
| `r14_recover_429` | 429s after the spike ended |
| `r14_last_429_ms` | Gauge: ms from the scenario start to the last 429; its max gives the settle time |
| `r14_neighbor_ms`, `r14_neighbor_fail` | the neighbor's latency and failures |

Server side, existing metrics:
- `ep_ratelimit_decisions_total{decision}`, `ep_ratelimit_fallback_total`, `http_requests_total{status}`
- `process_cpu_seconds_total`, `nodejs_eventloop_lag_p99_seconds`
- Redis exporter: `redis_cpu_user_seconds_total`, `redis_commands_total`

## 4. Grafana panels

Dashboard: [R14 - Client behavior after 429.json](../../../../infra/observability/dashboards/stage-5/R14%20-%20Client%20behavior%20after%20429.json)
(from `dashboard.spec.json`). `T` = `testid=~"r14-.*"`, `N` = `job="eventpulse-nodejs",instance=~".*:8001"`.

| # | Panel | Query | What it shows |
| --- | --- | --- | --- |
| 1.1 | Requests offered | `sum by (client)(rate(k6_resp_202_total{T}) + rate(k6_resp_429_total{T}) + rate(k6_resp_other_total{T}))` and `rate(k6_r14_events_total{T})` | offered load vs demand |
| 1.2 | 429s per second | `sum by (client)(rate(k6_resp_429_total{T}[w]))` | how long it takes to settle |
| 2.1 | Delivered / gave up | `rate(k6_r14_delivered_total{T})`, `rate(k6_r14_gave_up_total{T})` | |
| 2.2 | Neighbor latency | `histogram_quantile(0.99, … k6_http_req_duration_seconds{T,scenario="neighbor"} …)` | the cost to others |
| 2.3 | Limiter decisions | `sum by (decision)(rate(ep_ratelimit_decisions_total{N}[w]))` | |
| 3.1-3.4 | Node CPU, Redis CPU and commands, event loop lag, cpu busy (node vs k6) | | is k6 the bottleneck? |
| 4.1-4.4 | Other responses, dropped iterations, fallbacks, HTTP by status | | 0 / 0 / 0 / matches k6 |

## 5. Run it

```bash
DRY_RUN=1 loadtests/k6/stage-5/R14/run.sh
REPEATS=1 CLIENTS="immediate honor-jitter" RESULTS_NAME=r14-trial loadtests/k6/stage-5/R14/run.sh
loadtests/k6/stage-5/R14/run.sh
```

The first prints the plan only; the second is a trial; the third is the full run (about 21 min).

Results go to `loadtests/k6/stage-5/R14/results/<RESULTS_NAME>/`. The main file is `summary.tsv`, one row per run:
the shared `analyze.py` columns (202 / 429 counts, latency, dropped iterations) plus these:

| Columns | What they hold |
| --- | --- |
| `events`, `requests`, `amplif` | requests / events |
| `delivered`, `gave_up` | |
| `spike_req_s`, `recover_req_s` | offered requests/s in each phase |
| `recover_429` | 429s after the spike |
| `settle_s` | seconds from the end of the spike to the last 429 |
| `attempts_p99`, `deliver_p99_ms` | |
| `nb_p99_ms`, `nb_fail` | the neighbor |
| `node_cpu`, `redis_cpu` | the peak cores over the run, from Prometheus |

The other files are `runs.tsv` (epoch windows), `env.txt`, the k6 lap JSONs and `server-8001.out`.

## 6. What this script changes on my machine

- **Postgres (dev database)**: tenants `r14_t` and `r14_n`, their limits and a new API key for each per run of
  `run.sh`.
- **Redis**: the two tenants' limiter keys (`rl:*{r14_*}*`), deleted before every run and at the end.
- **Processes**: one ingest-api on :8001 per run, stopped after it. k6 is pinned with `taskset`.
- **Files**: `.run/r14-tenants.env` (the API keys) and the results folder.
- No sudo, no sysctl, no docker compose changes.

## 7. Analyze in Grafana

Import `infra/observability/dashboards/stage-5/R14 - Client behavior after 429.json` and zoom to a run window from
`runs.tsv`.
- Panel 1.1 shows the amplification as the gap between requests and demand.
- Panel 1.2 shows when the 429s stop after the spike.
- Panel 2.2 shows whether the neighbor noticed.
- Panel 3.4 tells whether the `immediate` client was limited by k6's own CPU rather than by its logic.
