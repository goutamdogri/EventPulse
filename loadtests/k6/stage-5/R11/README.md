# R11 Alert storm

Why this experiment and what I expect: see [notebook/stage-5/experiments/R11/Explanation.md](../../../../notebook/stage-5/experiments/R11/Explanation.md)

## 1. Run the server

There is no HTTP load and no k6 in R11. The experiment produces aggregate windows straight onto a throw-away
`aggregates.out` topic and runs the whole outbound path itself:

**rule engine → `actions` + `outbox` rows → outbox-relay → actions topic → notifier → webhook-sim**

Needs:
- Kafka, Redis and the schema registry from `make up`
- the monitoring (`make monitoring-up`; the postgres exporter is needed for row 3)
- the **test database** settings in `services/sink-clickhouse/.env.test`
- **:8061 and :8070 free**: stop the pipeline's own rule engine and notifier if they run; Prometheus scrapes these
  ports

`run.sh` runs the driver [tests/rules/experiments/r11.exp-spec.ts](../../../../tests/rules/experiments/r11.exp-spec.ts)
with its own vitest config (`tests/rules/vitest.config.r11.ts`), so `make rules-e2e` never runs it. The driver reuses
the notifier e2e lane (`tests/rules/src/notifier-harness.ts`):
- admin-api and outbox-relay (poll 50 ms, batch 100) on the test database
- a webhook-sim inside the driver process, answering `ok`
- throw-away topics
- one notifier for the whole run, on :8070
- one rule engine per cell, on :8061

## 2. Run configuration

**Tenants**, created once through the admin API:
- one **storm** tenant per level N, with N identical rules (count of `r11.err` > 10, for 1, clear 1, cooldown 0) on
  one endpoint. About 1 min for 6100 rules.
- one **quiet** tenant with 1 such rule on its own endpoint.

**Limits.** Every tenant has the defaults where it matters: `action_rate_per_min` 60 and `action_concurrency` 4.
`max_rules` is raised to 10000, and endpoints get `max_concurrency` 8.

**Cell** (level × variant): the engine is restarted with `RULE_TENANTS` = that storm tenant + quiet, and resumes its
offsets. Each cell uses its own 3 minutes of event time:

| Window | Count (both tenants) | Effect |
| --- | --- | --- |
| `w0` | 5 | nothing (warm-up: the engine loads the rules and evaluates it) |
| `w1` | 50 | every rule FIRING: the storm of N alerts, plus the quiet tenant's 1 |
| `w2` | 5 | every rule RESOLVED. Produced once w1 has drained, and at least `GAP_S` = 20 s after w1 |

For each window the driver waits until the storm's transitions are committed, the quiet tenant's webhook has arrived,
and no storm action is left `pending` (the drain, ≤ 240 s).

**Variants:**

| Variant | Engine | What bounds the storm |
| --- | --- | --- |
| `limit` | `ACTION_RATE_LIMIT_ENABLED=true`; the storm tenant's Redis bucket (`act:<tenant>`) is cleared before the cell | 60 actions enqueued at once, then 1/s. The rest is written `suppressed`, plus one storm summary per event minute |
| `nolimit` | `ACTION_RATE_LIMIT_ENABLED=false` | only the notifier's tenant cap of 4 deliveries at once |

**Matrix.** 3 repeats × levels 100 / 1000 / 5000 × 2 variants = **18 cells, about 30 min** including setup. The variant
order alternates per repeat.

| Env | Default | What it is |
| --- | --- | --- |
| `LEVELS` | `100,1000,5000` | rules of the storm tenant |
| `VARIANTS` | `limit,nolimit` | |
| `REPS` | `3` | |
| `GAP_S` / `DRAIN_S` | `20` / `240` | w1 → w2 spacing / longest drain wait |
| `ACTION_RATE` | `60` | `action_rate_per_min` of every tenant |
| `ENGINE_PORT` / `NOTIFIER_PORT` | `8061` / `8070` | |
| `BUILD` | `1` | migrate the test database and build the services first |
| `RESULTS_NAME` | `r11-<date>` | |

## 3. Instrumentation needed

Nothing was added to the services for R11. The new code is the driver and its vitest config, and
`tests/rules/tsconfig.json` now includes them.

Metrics used, all existing:
- **rule engine**: `ep_rule_actions_total{status}`, `ep_rule_transitions_total{type}`,
  `ep_rule_actions_suppressed_total{tenant,reason}`, `ep_rule_evaluation_lag_seconds{basis}`, `ep_rule_rules_loaded`,
  `ep_rule_evaluations_total{outcome}`
- **notifier**: `ep_notifier_delivery_latency_seconds`, `ep_notifier_actions_total{result}`,
  `ep_notifier_deferred_total{reason}`, `ep_notifier_held_records`, `ep_notifier_workers_busy`,
  `ep_notifier_dlq_total`
- **postgres-exporter**: `pg_stat_database_tup_inserted`, `pg_stat_database_tup_updated`,
  `pg_stat_database_xact_commit` (`datname="eventpulse_test"`)
- **defaults**: `process_cpu_seconds_total`, `node_cpu_seconds_total`

The lane's outbox-relay runs on a test port that Prometheus does not scrape. So the driver measures the outbox backlog
itself: unpublished rows of the actions topic and the oldest one's age, every 250 ms. It samples three more things the
same way:
- the notifier's consumer lag on the actions topic (Kafka offsets);
- `ep_notifier_held_records`;
- the quiet tenant's webhook arrival, from the sim's records.

## 4. Grafana panels

Dashboard: [R11 - Alert storm.json](../../../../infra/observability/dashboards/stage-5/R11%20-%20Alert%20storm.json)
(from `dashboard.spec.json`). `E` = engine on :8061, `N` = `job="eventpulse-notifier"`.

| # | Panel | Query | What it shows |
| --- | --- | --- | --- |
| 1.1 | Actions by status | `sum by (status)(increase(ep_rule_actions_total{E}[w]))` | enqueued vs suppressed vs storm |
| 1.2 | Delivery latency | `histogram_quantile(q, sum by (le)(rate(ep_notifier_delivery_latency_seconds_bucket{N}[w])))` | all tenants mixed |
| 1.3 | Notifier results | `sum by (result)(rate(ep_notifier_actions_total{N}[w]))` | delivered vs deferred churn |
| 2.1 | Transitions | `sum by (type)(increase(ep_rule_transitions_total{E}[w]))` | the same in both variants |
| 2.2 | Suppressed | `sum by (tenant)(increase(ep_rule_actions_suppressed_total{E}[w]))` | storm tenant only |
| 2.3 | Deferrals | `sum by (reason)(rate(ep_notifier_deferred_total{N}[w]))` | tenant cap at work |
| 2.4 | Held records | `max(ep_notifier_held_records{N})` | notifier queue in memory |
| 2.5 | Workers busy | `max(ep_notifier_workers_busy{N})` | |
| 2.6 | Evaluation lag p99 | `histogram_quantile(0.99, … ep_rule_evaluation_lag_seconds_bucket{E,basis="watermark"} …)` | the engine's own slowdown |
| 3.1-3.3 | Postgres inserts/updates, commits, CPU | `pg_stat_database_*{datname="eventpulse_test"}`, `process_cpu_seconds_total` | the write cost |
| 4.1-4.4 | Rules loaded, conflicts, DLQ, host CPU | | N+1 / 0 / 0 / < 0.8 |

## 5. Run it

```bash
loadtests/k6/stage-5/R11/run.sh                                        # full, about 30 min
DRY_RUN=1 loadtests/k6/stage-5/R11/run.sh                              # plan only
REPS=1 LEVELS=100 RESULTS_NAME=r11-trial loadtests/k6/stage-5/R11/run.sh   # trial
```

Results go to `loadtests/k6/stage-5/R11/results/<RESULTS_NAME>/`. The main file is `summary.tsv`, one row per cell:

| Columns | What they hold |
| --- | --- |
| `cell_start`, `w1_at`, `w2_at`, `cell_end` | epoch seconds |
| `storm_transitions`, `storm_enqueued`, `storm_suppressed`, `storm_summaries`, `storm_delivered`, `storm_dlq`, `outbox_rows` | what the storm wrote |
| `engine_commit_w1_ms`, `engine_commit_w2_ms` | window produced → the storm's transitions committed |
| `outbox_max_unpublished`, `outbox_max_age_s` | outbox lag |
| `notifier_max_lag`, `held_max` | notifier queue depth |
| `deferred_tenant_cap` | |
| `drain_w1_ms`, `drain_w2_ms` | window produced → no storm action pending |
| `quiet_fire_e2e_ms`, `quiet_resolve_e2e_ms` | window produced → the quiet tenant's webhook |
| `quiet_fire_notify_ms`, `quiet_resolve_notify_ms` | its action's `created_at` → webhook |
| `quiet_delivered`, `suppressed_metric` | |

The other files are `driver.log`, `runs.tsv` and `env.txt`. `run.sh` prints every cell and a mean per level ×
variant.

## 6. What this script changes on my machine

- **Test database** (guarded: its name must contain "test"):
  - `make migrate-test` applies pending migrations.
  - It creates 4 tenants with 6101 rules, then their alerts, transitions, actions, outbox rows and `action_log`, all
    deleted at the end.
- **Redis db 15** (the test Redis): deletes the storm tenant's action-limiter key before each `limit` cell.
- **Kafka**: throw-away topics of the lane (deleted at the end) and consumer groups `rules-e2e-r11-*`,
  `r11-notifier-*`.
- **Processes**: admin-api, outbox-relay, the notifier, and one rule engine per cell, all children of the driver.
- **Builds** admin-api, outbox-relay, rule-engine and notifier (`BUILD=0` skips this).
- Nothing touches the dev database or the running pipeline's topics. No sudo, no sysctl.

## 7. Analyze in Grafana

Import `infra/observability/dashboards/stage-5/R11 - Alert storm.json`. Use the cell windows from `summary.tsv`.
- Panel 1.1 shows the limit at work: a short pending bar and a tall suppressed one.
- Panels 1.3, 2.3 and 2.4 show how the notifier copes with a `nolimit` storm (deferral churn, held records).
- Row 3 shows that Postgres pays for the transitions and action rows in both variants.

The quiet-tenant verdict is `quiet_fire_e2e_ms` per level and variant in `summary.tsv`.
