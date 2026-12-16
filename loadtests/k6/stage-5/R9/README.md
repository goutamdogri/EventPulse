# R9 Rule engine duplicates and flapping

Why this experiment and what I expect: see [notebook/stage-5/experiments/R9/Explanation.md](../../../../notebook/stage-5/experiments/R9/Explanation.md)

## 1. Run the server

There is no HTTP load and no k6 in R9. The rule engine reads `aggregates.out`. The experiment writes a scripted
aggregate stream straight onto a throw-away topic and runs its own rule engine on it.

Needs Kafka, Redis and the schema registry from `make up`, the monitoring (`make monitoring-up`), and the **test
database** settings in `services/sink-clickhouse/.env.test`, the same ones `make rules-e2e` uses. :8061 must be free.

`run.sh` runs the driver [tests/rules/experiments/r9.exp-spec.ts](../../../../tests/rules/experiments/r9.exp-spec.ts)
with its own vitest config (`tests/rules/vitest.config.r9.ts`), so `make rules-e2e` never runs it. The driver reuses
the rules e2e lane (`tests/rules/src/harness.ts`):
- a throw-away tenant
- admin-api and outbox-relay on the test database
- throw-away `aggregates.out`, `actions.pending` and `config.changed` topics
- the rule engine on :8061, with `ACTION_RATE_LIMIT_ENABLED=false`, grace 0, `RULE_TENANTS` = the lane's tenant

The engine runs on :8061 because Prometheus job `eventpulse-rule-engine` already scrapes it. The pipeline's own engine
is on :8060.

## 2. Run configuration

**Stream.** For each seed (the repeat): 60 one-minute windows of event time (2026-12-04 09:00-10:00). The count of
`r9.flap` in each window is a seeded uniform integer from 85 to 115, around the threshold 100. Each window is two
source-partition finals, then a probe on every partition, so the watermark moves.

**Rules**, all on that stream:

| Rule | Condition | for / clear windows | Cooldown |
| --- | --- | --- | --- |
| `bare` | count > 100 | 1 / 1 | 0 |
| `hyst` | count > 100, clear_value 90 (hysteresis) | 1 / 1 | 0 |
| `for2` | count > 100 | 2 / 2 | 0 |
| `full` | count > 100, clear_value 90 | 2 / 2 | 600 s (10 windows) |

**Scenarios**, per seed, in order:

| Scenario | What happens | Expected |
| --- | --- | --- |
| `flap` | a fresh engine reads the stream once | exactly the state machine's transitions (golden), one action per FIRING / RESOLVED |
| `replay` | `rule_engine_offsets` deleted, a new engine reads the same stream again | 0 new transitions, 0 new actions, about 240 windows suppressed as duplicates |
| `crash:<point>` | engine state reset, an engine killed at the 2nd hit of `<point>`, a new engine (same lock) finishes | the transitions and actions equal the uninterrupted run, 0 duplicate action keys |

The crash points:
- `after-eval-before-tx`
- `after-tx-before-commit`
- `after-tx-before-offset`
- `after-offset`

3 seeds × (flap + replay + 4 crashes), **about 10 min**, including building the services and migrating the test
database.

| Env | Default | What it is |
| --- | --- | --- |
| `SEEDS` | `1,2,3` | repeats (each seed is a different series) |
| `SCENARIOS` | `flap,replay,crash` | scenarios |
| `WINDOWS` | `60` | windows per stream |
| `ENGINE_PORT` | `8061` | the R9 engine's HTTP / metrics port |
| `BUILD` | `1` | `make migrate-test` and build admin-api, outbox-relay, rule-engine, notifier first |
| `RESULTS_NAME` | `r9-<date>` | results folder |

## 3. Instrumentation needed

Nothing was added to the services for R9. The new code is the driver and its vitest config, and
`tests/rules/tsconfig.json` now includes them.

Custom metrics, rule-engine (`services/rule-engine/src/metrics.ts`):
- `ep_rule_transitions_total{type}`, `ep_rule_actions_total{status}`, `ep_rule_suppressed_total{reason}`
- `ep_rule_evaluations_total{outcome}`, `ep_rule_records_total{outcome}`
- `ep_rule_eval_watermark_ms`, `ep_rule_engine_is_leader`, `ep_rule_rules_loaded`
- `ep_rule_evaluation_lag_seconds{basis}`, `ep_rule_gap_skipped_windows_total`, `ep_rule_late_updates_total`
- `ep_rule_actions_suppressed_total`, `ep_rule_redis_mirror_errors_total`

Defaults: `process_cpu_seconds_total`, `node_cpu_seconds_total`.

The driver also reads the database directly:
- `alert_transitions`, `actions` (rows and duplicate idempotency keys)
- the high watermark of the actions topic (actions published by the relay)

## 4. Grafana panels

Dashboard: [R9 - Rule engine duplicates.json](../../../../infra/observability/dashboards/stage-5/R9%20-%20Rule%20engine%20duplicates.json)
(from `dashboard.spec.json`). `E` = `job="eventpulse-rule-engine",instance=~".*:8061"`, `[w]` = `$__rate_interval`.

| # | Panel | Query | What it shows |
| --- | --- | --- | --- |
| 1.1 | Transitions by type | `sum by (type)(increase(ep_rule_transitions_total{E}[w]))` | bursts per scenario; none on replay |
| 1.2 | Actions by status | `sum by (status)(increase(ep_rule_actions_total{E}[w]))` | one per FIRING / RESOLVED |
| 2.1 | Suppressed | `sum by (reason)(increase(ep_rule_suppressed_total{E}[w]))` | duplicates on replay, cooldown |
| 2.2 | Evaluations | `sum by (outcome)(increase(ep_rule_evaluations_total{E}[w]))` | conflicts |
| 2.3 | Records | `sum by (outcome)(increase(ep_rule_records_total{E}[w]))` | input |
| 2.4 | Watermark | `max(ep_rule_eval_watermark_ms{E})` | event-time progress |
| 2.5 | Leader, rules | `max(ep_rule_engine_is_leader{E})`, `max(ep_rule_rules_loaded{E})` | process lifetimes |
| 2.6 | Eval lag p99 | `histogram_quantile(0.99, sum by (le)(rate(ep_rule_evaluation_lag_seconds_bucket{E,basis="watermark"}[w])))` | engine speed |
| 3.1-3.2 | Engine CPU, host CPU | `process_cpu_seconds_total{E}`, `node_cpu_seconds_total` | sanity |
| 4.1-4.4 | Gap skipped, late updates, actions suppressed, mirror errors | | must be 0 |

Each engine lives only a few seconds and Prometheus scrapes every 5 s, so the panels show bursts. The exact counts are
in `summary.tsv`.

## 5. Run it

```bash
loadtests/k6/stage-5/R9/run.sh                                                 # full, about 10 min
DRY_RUN=1 loadtests/k6/stage-5/R9/run.sh                                       # plan only
SEEDS=1 SCENARIOS=flap,replay RESULTS_NAME=r9-trial loadtests/k6/stage-5/R9/run.sh   # trial
```

Results in `loadtests/k6/stage-5/R9/results/<RESULTS_NAME>/`:
- `summary.tsv`: one row per seed, scenario and rule, plus an `all` row.
  - counts written: `pending`, `cancelled`, `firing`, `resolved`, `transitions`, `actions`
  - what the state machine computes: `golden_transitions`, `golden_actions`, and `match` (the engine wrote exactly the
    golden rows)
  - `published`: actions on the topic
  - `dup_action_keys`, `suppressed_dup` (replay)
  - `committed_at_crash`: crash scenarios; for replay it holds the new transitions and actions
  - `secs`
- `driver.log`, `runs.tsv`, `env.txt`

`run.sh` prints the `all` rows and the per-rule flap rows at the end. There is no k6 summary, so the shared
`analyze.py` is not used. To read the table again:

```bash
column -t -s $'\t' loadtests/k6/stage-5/R9/results/<name>/summary.tsv | less -S
```

## 6. What this script changes on my machine

- **Test database** (the one in `services/sink-clickhouse/.env.test`, guarded: its name must contain "test"):
  - `make migrate-test` applies pending migrations.
  - The lane writes and cleans up its tenant, rules, alerts, transitions, actions and outbox rows.
- **Kafka**: creates and deletes throw-away topics (`aggregates-rules-*`, `actions-rules-*`, a config topic) and
  consumer groups `rules-e2e-r9-*`.
- **Processes**: admin-api, outbox-relay and rule-engine children of the driver. The crash scenarios kill rule-engine
  with SIGKILL, four times per seed.
- **Builds** admin-api, outbox-relay, rule-engine and notifier (`BUILD=0` skips this).
- Nothing touches the dev database or the running pipeline's topics. No sudo, no sysctl.

## 7. Analyze in Grafana

Import `infra/observability/dashboards/stage-5/R9 - Rule engine duplicates.json`. Panel 1.1 shows one burst per engine
process. The replay's burst should be missing, while panel 2.1 shows its duplicates instead. Per crash point, the burst
is split into two processes. The real verdict is the `match` and `dup_action_keys` columns of `summary.tsv`.
