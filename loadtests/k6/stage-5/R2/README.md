# R2 Noisy neighbor flood

Why this experiment and what I expect: see [notebook/stage-5/experiments/R2/Explanation.md](../../../../notebook/stage-5/experiments/R2/Explanation.md)

## 1. Run the server

The whole pipeline and the monitoring must be up. The consumers (processor, ClickHouse sink) are part of the
question, not only the API:

```bash
make up              # Postgres, Redis, Kafka, admin-api :8020, ingest-api :8000, processor, sink-clickhouse, ...
make monitoring-up   # Prometheus, Grafana, node_exporter, redis_exporter, kafka exporter
```

`run.sh` starts a **fresh** ingest-api on :8001 for every run and stops it afterwards. A fresh node means no warm
caches, no producer queue and no JIT state carried over from the previous variant. It leaves the :8000 node alone.

```bash
RATE_LIMIT_ENABLED=true|false LIMITER_ALGORITHM=token LIMITER_MODE=direct PORT=8001 \
  taskset -c 0,6 node --env-file=services/ingest-api/.env services/ingest-api/dist/main.js
```

- Only `flood-off` runs with `RATE_LIMIT_ENABLED=false`. Every other variant has limits on. The payload cap (4 KB) and
  the per-tenant in-flight bulkhead stay on in all of them.
- The values set on the command line win over `services/ingest-api/.env` (`--env-file` never overrides).
- Pinning: the R2 node on cpus `0,6`, k6 on `1,2,3,7,8,9` (runner.sh default). The processor, sink, Kafka and Redis
  are not pinned.
- :8001 is already scraped by the Prometheus job `eventpulse-nodejs`. `run.sh` refuses to start if something listens
  there.

Tenants, created by `run.sh` through the admin API (keys in `.run/r2-tenants.env`, git-ignored):

| Tenant | rate_per_s / burst | Sends |
| --- | --- | --- |
| `r2_n0` .. `r2_n4` (normal) | 200 / 400 | 40 req/s each, the whole run |
| `r2_flood` | 20 / 20 | 1000 req/s (50 x its limit) in `flood-off` / `flood-on` |
| `r2_heavy` | 200 / 200 | 200 req/s (exactly its limit) in `payload` / `cardinality` |

## 2. Run configuration

Each run is 90 s: 20 s `pre` (normal tenants only), 60 s `flood` (the variant's extra load), 10 s `post`. k6 tags every
request with `window=pre|flood|post`, so the latency inside the flood can be read on its own.

| Variant | Limits | Extra load in the flood window |
| --- | --- | --- |
| `baseline` | on | none |
| `flood-off` | off | r2_flood, 1000 req/s, small bodies |
| `flood-on` | on | r2_flood, 1000 req/s, small bodies |
| `payload` | on | r2_heavy, 200 req/s, ~3.6 KB bodies |
| `cardinality` | on | r2_heavy, 200 req/s, event type `r2.card.<testid>.<n>`: a new type on every request |

5 variants x 3 repeats, order rotated each repeat, 90 s + ~25 s (start, 10 s gap, drain) each: **about 28 min**.
No probe runs.

| Env | Default | What it is |
| --- | --- | --- |
| `VARIANTS` | `baseline flood-off flood-on payload cardinality` | variants |
| `REPEATS` | `3` | repeats |
| `RESULTS_NAME` | `r2-<date>` | results folder |
| `DURATION` / `FLOOD_START` / `FLOOD_DURATION` | `90s` / `20s` / `60s` | run shape |
| `NORMAL_TENANTS` / `NORMAL_RPS` / `NORMAL_LIMIT` | `5` / `40` / `200` | normal tenants |
| `FLOOD_LIMIT` / `FLOOD_MULTIPLIER` | `20` / `50` | flood tenant limit and how far above it it sends |
| `HEAVY_RATE` | `200` | heavy tenant's limit and rate |
| `PORT` / `SERVER_CPUS` | `8001` / `0,6` | R2's node |
| `GAP` | `10` | seconds of rest before every run |
| `ADMIN_URL` / `PROM_URL` | `:8020` / `:9090` | seeding and summary columns |

## 3. Instrumentation needed

Nothing was added to the server or the consumers for R2.

prom-client defaults: `process_cpu_seconds_total` (job `eventpulse-nodejs` instance `:8001`, and job
`eventpulse-processor`), `nodejs_eventloop_lag_p99_seconds`.

Custom metrics, ingest-api (`services/ingest-api/src/limits/`):
- `ep_http_request_duration_seconds{route,tenant,status_class}`
- `ep_ratelimit_requests_total{tenant,decision}`, `ep_ratelimit_fallback_total{policy,reason}`
- `ep_ingest_queue_tenant_messages{tenant}`, `ep_ingest_queue_top_tenant_share`
- `ep_kafka_client_tx_bytes_total`

Custom metrics, processor (`services/processor/src/metrics.ts`):
- `ep_processor_consumer_lag{partition}`
- `ep_processor_state_entries{partition,window}`, `ep_processor_state_bytes_estimate{partition}`

Exporters: `kafka_topic_partition_current_offset{topic,partition}`, `kafka_consumergroup_lag{consumergroup,topic,partition}`
(job `kafka`). `redis_cpu_user_seconds_total`, `redis_cpu_sys_seconds_total` (job `redis`). `node_cpu_seconds_total`.

k6 (`script.js`; tags `class`, `tenant`, `window`, `variant`; label `testid=r2-<variant>-n<rep>`):
- `k6_http_req_duration_seconds`, `k6_http_reqs_total`, `k6_dropped_iterations_total`
- `k6_resp_202_total`, `k6_resp_429_total`, `k6_resp_other_total` (tag `class`)
- `k6_r2_normal_not202_total`: a normal tenant got something other than 202

## 4. Grafana panels

Dashboard: [R2 - Noisy neighbor.json](../../../../infra/observability/dashboards/stage-5/R2%20-%20Noisy%20neighbor.json)
(from `dashboard.spec.json`). `[w]` = `$__rate_interval`, `:8001` = `instance=~".*:8001"`.

| # | Panel | Query | What it shows |
| --- | --- | --- | --- |
| 1.1 | Normal p99 per tenant (k6) | `histogram_quantile(0.99, sum by (tenant)(rate(k6_http_req_duration_seconds{testid=~"r2-.*",class="normal"}[w])))` | the verdict, client side |
| 1.2 | Normal p99 per tenant (server) | `histogram_quantile(0.99, sum by (le,tenant)(rate(ep_http_request_duration_seconds_bucket{:8001,tenant=~"r2_n.*"}[w])))` | the same, server time only |
| 1.3 | Decisions per tenant | `sum by (tenant,decision)(rate(ep_ratelimit_requests_total{:8001,tenant=~"r2_.*"}[w]))` | who is allowed / denied |
| 1.4 | Extra tenant offered vs admitted | `sum by (variant)(rate(k6_http_reqs_total{class="extra"}[w]))`, same with `k6_resp_202_total` | what the limiter let through |
| 2.1 | events.raw per partition | `sum by (partition)(rate(kafka_topic_partition_current_offset{topic="events.raw"}[w]))` | the hot partition |
| 2.2 | Processor lag per partition | `max by (partition)(ep_processor_consumer_lag)` | downstream harm |
| 2.3 | Group lag | `sum by (consumergroup)(kafka_consumergroup_lag{topic="events.raw"})` | processor and sink |
| 2.4 | Producer queue per tenant / top share | `sum by (tenant)(ep_ingest_queue_tenant_messages{:8001})`, `max(ep_ingest_queue_top_tenant_share{:8001})` | who fills the queue |
| 2.5 | Bytes to Kafka | `rate(ep_kafka_client_tx_bytes_total{:8001}[w])` | the payload variant |
| 2.6 | Processor state | `sum(ep_processor_state_entries)`, `sum(ep_processor_state_bytes_estimate)` | the cardinality variant |
| 3.1-3.4 | API, Redis, processor, host CPU | `rate(process_cpu_seconds_total{...}[w])`, `redis_cpu_*`, `node_cpu_seconds_total` | the cost of each variant |
| 4.1 | Dropped iterations | `sum by (testid)(rate(k6_dropped_iterations_total{testid=~"r2-.*"}[w]))` | must be 0 |
| 4.2 | Normal not-202 | `sum by (variant)(rate(k6_r2_normal_not202_total[w]))` | must be 0 |
| 4.3 | Limiter fallbacks | `sum by (policy,reason)(rate(ep_ratelimit_fallback_total{:8001}[w]))` | must be 0 |
| 4.4 | Event-loop lag p99 | `nodejs_eventloop_lag_p99_seconds{:8001}` | node saturation |

Verify in Explore once a run started:

```promql
count by (class, window) (k6_http_reqs_total{testid=~"r2-.*"})
count by (tenant) (ep_ratelimit_requests_total{tenant=~"r2_.*"})
```

## 5. Run it

```bash
loadtests/k6/stage-5/R2/run.sh                                                            # full, about 28 min
DRY_RUN=1 loadtests/k6/stage-5/R2/run.sh                                                  # plan and order only
REPEATS=1 VARIANTS="baseline flood-on" RESULTS_NAME=r2-trial loadtests/k6/stage-5/R2/run.sh   # trial, never quoted
```

One case by hand (node from section 1 on :8001, tenants seeded):

```bash
. .run/r2-tenants.env
cd loadtests/k6 && RESULTS_NAME=r2-manual LABEL=r2-flood-on-manual SCRIPT=stage-5/R2/script.js \
  BASE_URL=http://localhost:8001 ROUTE=/healthz VARIANT=flood-on RUN_ID=manual DURATION=90s FLOOD_START=20s \
  FLOOD_DURATION=60s NORMAL_RPS=40 FLOOD_RPS=1000 HEAVY_RPS=200 \
  R2_NORMAL_KEYS="$R2_NORMAL_KEYS" R2_FLOOD_KEY="$R2_FLOOD_KEY" R2_HEAVY_KEY="$R2_HEAVY_KEY" ./runner.sh
```

Watch during a run:

```bash
watch -n1 'curl -s localhost:8001/metrics | grep -E "^ep_ratelimit_requests_total\{tenant=\"r2_"'
```

Results in `loadtests/k6/stage-5/R2/results/<RESULTS_NAME>/`:
- `summary.tsv`: one row per run (shared `analyze.py`). The columns that matter:
  - k6, normal tenants: `pre_p99_ms`, `flood_p50_ms`, `flood_p99_ms`, `post_p99_ms`, `normal_not202`
  - k6, extra tenant: `extra_202`, `extra_429`
  - Prometheus over the flood window: `api_cpu_pct`, `redis_cpu_pct`, `proc_cpu_pct`, `hot_partition_events`,
    `kafka_kb_s`, `proc_lag_max` (until 10 s after the flood), `proc_state_max`, `queue_top_share_max`
  - The analyzer's own p50/p99 columns mix all tenants and all windows: the window columns are the ones to compare.
- `runs.tsv` (testid, start/end epoch: the flood is start + 20 s .. + 80 s), `env.txt`, `server-<variant>.out`, the
  runner's `<timestamp>/` folders (k6 lap JSON, `manifest.md`)

```bash
python3 loadtests/k6/analyze.py table loadtests/k6/stage-5/R2/results/<name>/summary.tsv
```

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc.
- Postgres (dev): tenants `r2_flood`, `r2_heavy`, `r2_n0..4` (`ON CONFLICT DO NOTHING`), their limits, and new API keys
  on every run (old keys stay valid).
- `.run/r2-tenants.env`: the keys.
- Kafka `events.raw` and everything downstream (processor state, aggregates, ClickHouse rows): every admitted event
  of the R2 tenants. `flood-off` writes about 60 000 events of `r2_flood` per run. `cardinality` creates about 12 000
  event types per run that stay in the processor's 1 h windows until those fire.
- Redis: limiter keys and usage counters of the R2 tenants, idempotency keys of admitted events (they expire).
- Processes: an ingest-api on :8001, stopped with SIGTERM after every run and on exit (EXIT trap).

## 7. Analyze in Grafana

Import `infra/observability/dashboards/stage-5/R2 - Noisy neighbor.json` (Dashboards -> New -> Import, choose the
Prometheus datasource). Zoom to one run from `runs.tsv` at a time, and read:

1. Row 4: is the run clean?
2. Row 1: the normal tenants' p99 in the flood window against the pre window of the same run, and against baseline.
3. Row 2: where the extra load went (partition, lag, queue, bytes, state).
4. Row 3: what it cost.
