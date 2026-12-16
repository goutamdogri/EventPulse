# R10 Webhook endpoint failures

Why this experiment and what I expect: see [notebook/stage-5/experiments/R10/Explanation.md](../../../../notebook/stage-5/experiments/R10/Explanation.md)

## 1. Run the server

There is no HTTP load and no k6 in R10. The notifier reads `actions.pending`. The experiment produces actions straight
onto a throw-away topic and runs its own notifier and webhook receiver.

Needs:
- Kafka and the schema registry from `make up`
- the monitoring (`make monitoring-up`)
- the **test database** settings in `services/sink-clickhouse/.env.test` (the same ones `make rules-e2e` uses)
- **:8070 free**: stop the pipeline's own notifier if it runs; Prometheus job `eventpulse-notifier` scrapes only that
  port

`run.sh` runs the driver [tests/rules/experiments/r10.exp-spec.ts](../../../../tests/rules/experiments/r10.exp-spec.ts)
with its own vitest config (`tests/rules/vitest.config.r10.ts`), so `make rules-e2e` never runs it. The driver reuses
the notifier e2e lane (`tests/rules/src/notifier-harness.ts`):
- admin-api and outbox-relay on the test database
- a webhook-sim inside the driver process
- throw-away `actions.pending`, `actions.retry.1..3` and `actions.dlq` topics, new for every cell
- one notifier process per cell on :8070

## 2. Run configuration

**Tenants.** 3 healthy tenants, each with one endpoint the sim answers `ok`. The endpoints have `max_concurrency` 8 and
the tenants `action_concurrency` 16, so a healthy action is never held back by its own cap. They send 15 actions/s
together.

1 bad tenant gets a new endpoint per cell, at `/bad-<cell>`, put in the cell's failure mode. It sends 20 actions/s, but
only during the fault.

**Timeline of a cell** (about 80 s):

| Seconds | What happens |
| --- | --- |
| 0-10 | healthy only (the baseline) |
| 10-30 | the fault: the bad tenant sends into its failing endpoint (400 actions) |
| 30 | the fix: the sim answers `ok` on the bad path, and the bad tenant stops sending |
| 30-45 | healthy only (recovery) |
| then | the drain (≤ 60 s): wait until every key is delivered or dead-lettered |
| then | if anything was dead-lettered, `dlq-replay replay --source-topic <dlq> --tenant <bad> --execute --rate 0`, and wait until those keys are delivered |

**Modes** (webhook-sim):

| Mode | Failure |
| --- | --- |
| `ok` | control (once per repeat) |
| `status:500` | every request fails fast (transient) |
| `slow:5000` | answers after 5 s |
| `hang` | never answers |
| `flaky:0.3` | 30 % 500s (intermittent) |
| `status:400` | permanent failure |

**Protection:**

| | protected (the defaults) | unprotected |
| --- | --- | --- |
| bad endpoint `max_concurrency` | 2 | 32 (the maximum) |
| bad endpoint `timeout_ms` | 2000 | 15000 (the maximum) |
| bad tenant `action_concurrency` | 4 | 256 (the maximum) |
| breaker | 5 in a row or > 50 % | off (`BREAKER_FAILURES=1000000`, `BREAKER_ERROR_RATE=0`) |

**Both variants** share 32 workers (`NOTIFIER_WORKERS`, default) and use scaled timers so a cell fits in a minute:
- `ACTION_RETRY_DELAYS_MS=1000,3000,6000`, with full jitter. Production uses 10 s / 60 s / 5 min.
- `BREAKER_OPEN_MS=3000`, doubling to `BREAKER_MAX_OPEN_MS=15000`. Production uses 30 s up to 5 min.

**Matrix.** 3 repeats × (5 failure modes × 2 protections + the control) = **33 cells, about 45 min**. The order of
protected and unprotected alternates per repeat.

| Env | Default | What it is |
| --- | --- | --- |
| `MODES` | `ok,status:500,slow:5000,hang,flaky:0.3,status:400` | sim modes of the bad endpoint |
| `PROTECTIONS` | `protected,unprotected` | variants |
| `REPS` | `3` | repeats |
| `BASE_S` / `FAULT_S` / `RECOVERY_S` / `DRAIN_S` | `10` / `20` / `15` / `60` | cell timeline |
| `HEALTHY_RATE` / `BAD_RATE` | `15` / `20` | actions/s |
| `NOTIFIER_PORT` | `8070` | the notifier's HTTP / metrics port |
| `BUILD` | `1` | `make migrate-test` and build admin-api, outbox-relay, rule-engine, notifier first |
| `RESULTS_NAME` | `r10-<date>` | results folder |

## 3. Instrumentation needed

Nothing was added to the services for R10. The new code is the driver and its vitest config, and
`tests/rules/tsconfig.json` now includes them.

Custom metrics, notifier (`services/notifier/src/metrics.ts`):
- `ep_notifier_delivery_latency_seconds`, `ep_notifier_delivery_duration_seconds{endpoint}`
- `ep_notifier_attempts_total{endpoint,outcome}`, `ep_notifier_retry_total{tier}`, `ep_notifier_deferred_total{reason}`
- `ep_notifier_breaker_state{endpoint}`, `ep_notifier_breaker_transitions_total{to}`, `ep_notifier_dlq_total{reason}`
- `ep_notifier_actions_total{result}`, `ep_notifier_workers_busy`, `ep_notifier_inflight{endpoint}`
- `ep_notifier_held_records`, `ep_notifier_duplicates_suppressed_total`, `ep_notifier_undecodable_total`
- `ep_webhook_ssrf_blocked_total`

Defaults: `process_cpu_seconds_total`, `node_cpu_seconds_total`.

The per-tenant numbers come from outside Prometheus, because the latency histogram has no tenant label:
- the webhook-sim's own records: every delivery with its arrival time and the action's `created_at`, giving per-tenant
  latency, attempts and duplicates;
- `action_log`: the final status of each key.

## 4. Grafana panels

Dashboard: [R10 - Webhook endpoint failures.json](../../../../infra/observability/dashboards/stage-5/R10%20-%20Webhook%20endpoint%20failures.json)
(from `dashboard.spec.json`). `N` = `job="eventpulse-notifier"`, `[w]` = `$__rate_interval`.

| # | Panel | Query | What it shows |
| --- | --- | --- | --- |
| 1.1 | Delivery latency p50 / p99 | `histogram_quantile(q, sum by (le)(rate(ep_notifier_delivery_latency_seconds_bucket{N}[w])))` | all tenants mixed |
| 1.2 | Workers busy | `max(ep_notifier_workers_busy{N})` | the shared pool |
| 2.1 | Attempts by outcome | `sum by (outcome)(rate(ep_notifier_attempts_total{N}[w]))` | retry volume |
| 2.2 | Retries by tier | `sum by (tier)(rate(ep_notifier_retry_total{N}[w]))` | |
| 2.3 | Deferred by reason | `sum by (reason)(rate(ep_notifier_deferred_total{N}[w]))` | breaker / caps at work |
| 2.4 | Breaker state | `max by (endpoint)(ep_notifier_breaker_state{N})` | circuit changes |
| 2.5 | DLQ growth | `sum by (reason)(increase(ep_notifier_dlq_total{N}[w]))` | |
| 2.6 | Actions by result | `sum by (result)(rate(ep_notifier_actions_total{N}[w]))` | the replay burst |
| 3.1 | Attempt duration p99 | `histogram_quantile(0.99, sum by (le, endpoint)(rate(ep_notifier_delivery_duration_seconds_bucket{N}[w])))` | timeouts |
| 3.2 | In flight by endpoint | `max by (endpoint)(ep_notifier_inflight{N})` | the per-endpoint bulkhead |
| 3.3 | CPU, held records | `rate(process_cpu_seconds_total{N}[w])`, `ep_notifier_held_records` | |
| 4.1-4.4 | Duplicates, undecodable, SSRF blocked, host CPU | | 0 / 0 / 0 / < 0.8 |

## 5. Run it

```bash
loadtests/k6/stage-5/R10/run.sh                                            # full, about 45 min
DRY_RUN=1 loadtests/k6/stage-5/R10/run.sh                                  # plan only
REPS=1 MODES=ok,hang RESULTS_NAME=r10-trial loadtests/k6/stage-5/R10/run.sh   # trial
```

Results go to `loadtests/k6/stage-5/R10/results/<RESULTS_NAME>/`. The main file is `summary.tsv`, one row per cell:

| Columns | What they hold |
| --- | --- |
| `cell_start`, `fault_start`, `fix_at`, `cell_end` | epoch seconds, for Prometheus windows |
| `h_*` | healthy tenants: sent, delivered; latency p50/p99 at baseline and under the fault, max, the count over 1 s, p99 in recovery |
| `b_*` | bad tenant: sent, delivered, dlq, pending, attempts, max in flight, effective, duplicates |
| `retries`, `breaker_opens`, `deferred_*`, `workers_busy_max` | |
| `first_ok_after_fix_ms`, `drained_after_fix_ms` | time to recovery |
| `dlq_replayed`, `replay_delivered`, `replay_secs` | |

The other files are `driver.log`, `runs.tsv` and `env.txt`. `run.sh` prints every cell and a mean per mode ×
protection. There is no k6 summary, so the shared `analyze.py` is not used.

## 6. What this script changes on my machine

- **Test database** (guarded: its name must contain "test"):
  - `make migrate-test` applies pending migrations.
  - The lane writes and then cleans up its tenants, endpoints, limits, `action_log`, breaker state and `dlq_meta` rows.
- **Kafka**: creates throw-away topics `actions-notifier-*` (5 per cell) and deletes them at the end, plus consumer
  groups `r10-*`.
- **Processes**: admin-api, outbox-relay and one notifier per cell, all children of the driver, on :8070 for the
  notifier.
- **dlq-replay**: re-injects only the lane's own dead letters, into the lane's topic.
- **Builds** admin-api, outbox-relay, rule-engine and notifier (`BUILD=0` skips this).
- Nothing touches the dev database or the running pipeline's topics. No sudo, no sysctl.

## 7. Analyze in Grafana

Import `infra/observability/dashboards/stage-5/R10 - Webhook endpoint failures.json`. Pick one cell's window from
`summary.tsv` (`cell_start` to `cell_end`). In panel 1.2, a protected cell stays low while an unprotected hang or slow
cell fills the pool. Panel 2.4 shows the breaker's open / half-open steps. Panels 2.5 and 2.6 show the DLQ growing and
the replay burst. The healthy-tenant verdict is `h_fault_p99_ms` vs `h_base_p99_ms` in `summary.tsv`.
