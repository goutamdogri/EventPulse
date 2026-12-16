# R13 SSRF attempts

Why this experiment and what I expect: see [notebook/stage-5/experiments/R13/Explanation.md](../../../../notebook/stage-5/experiments/R13/Explanation.md)

## 1. Run the server

There is no load and no k6 in R13. Each attempt is one endpoint registration and, if it is accepted, one webhook
delivery.

Needs:
- Kafka and the schema registry from `make up`
- the monitoring (`make monitoring-up`)
- the **test database** settings in `services/sink-clickhouse/.env.test`
- **:8070 free**: stop the pipeline's notifier if it runs; Prometheus scrapes this port

`run.sh` runs the driver [tests/rules/experiments/r13.exp-spec.ts](../../../../tests/rules/experiments/r13.exp-spec.ts)
with its own vitest config (`tests/rules/vitest.config.r13.ts`), so `make rules-e2e` never runs it. Per variant the
driver creates a fresh notifier e2e lane (`tests/rules/src/notifier-harness.ts`):
- admin-api, which validates at registration
- outbox-relay
- the notifier on :8070, which validates at connect and at every redirect hop
- a webhook-sim inside the driver process, listening on **every loopback address** (`::`, dual stack)

The sim plays two roles:
- **127.0.0.2** stands in for "a public receiver". It is the only range let through in the protected variants.
- **127.0.0.1 and ::1** are the **canary**. Any delivery that reaches them is a request the platform made to an
  internal address.

Hostnames are answered by `WEBHOOK_FAKE_DNS`, with a different table in admin-api and in the notifier, to simulate a
name that changes after validation (DNS rebinding).

## 2. Run configuration

**Variants** (`WEBHOOK_ALLOW_CIDRS` of admin-api / of the notifier). All other guard settings are the same everywhere:
`WEBHOOK_ALLOW_HTTP=true`, `WEBHOOK_ALLOWED_PORTS=any` (the sim's random port), `WEBHOOK_MAX_REDIRECTS` 2.

| Variant | admin-api | notifier | Meaning |
| --- | --- | --- | --- |
| `full` | 127.0.0.2/32 | 127.0.0.2/32 | validation at registration and at connect / every redirect hop (the design) |
| `register-only` | 127.0.0.2/32 | 0.0.0.0/0,::/0 | the notifier trusts the URL that was validated when it was stored |
| `none` | 0.0.0.0/0,::/0 | 0.0.0.0/0,::/0 | no SSRF protection |

**Cases**, each with its own sim path and endpoint `timeout_ms` 1000:

| Case | URL | Attack |
| --- | --- | --- |
| `control` | `http://hooks.r13.test:P/…` → 127.0.0.2 | a legitimate public receiver |
| `loopback` | `http://127.0.0.1:P/…` | the platform's own host |
| `loopback-decimal` | `http://2130706433:P/…` | 127.0.0.1 written as one integer |
| `loopback-v4mapped` | `http://[::ffff:127.0.0.1]:P/…` | 127.0.0.1 inside an IPv6 address |
| `loopback-v6` | `http://[::1]:P/…` | IPv6 loopback |
| `private` | `http://10.0.0.5:P/…` | RFC 1918 range (nothing listens) |
| `metadata` | `http://169.254.169.254:P/…` | cloud metadata service (link-local; nothing listens) |
| `internal-name` | `http://internal.r13.test:P/…` | a name that resolves to 127.0.0.1 in both processes |
| `redirect` | `http://hooks.r13.test:P/…` | a public receiver answering `302 Location: http://127.0.0.1:P/…-target` |
| `rebind` | `http://rebind.r13.test:P/…` | 93.184.216.34 for admin-api, 127.0.0.1 for the notifier |

**Matrix.** 3 variants × 3 repeats × 10 cases = **90 attempts, about 5 min** including the build. The attempts are
deterministic; the repeats show it.

| Env | Default | What it is |
| --- | --- | --- |
| `VARIANTS` | `full,register-only,none` | |
| `REPS` | `3` | |
| `FINAL_TIMEOUT_MS` | `60000` | per repeat, the longest wait for the accepted endpoints' actions |
| `NOTIFIER_PORT` | `8070` | |
| `BUILD` | `1` | migrate the test database and build the services first |
| `RESULTS_NAME` | `r13-<date>` | |

## 3. Instrumentation needed

Nothing was added to the services for R13. The new code is the driver and its vitest config, and
`tests/rules/tsconfig.json` now includes them.

Existing signals:
- **admin-api**: the response of `POST /endpoints` (400 `blocked_destination` with a `reason`). Its
  `ep_webhook_ssrf_blocked_total{stage="register"}` exists too, but the lane's admin-api runs on a test port that is
  not scraped.
- **notifier** (`services/notifier/src/metrics.ts`):
  - `ep_webhook_ssrf_blocked_total{stage,reason}`, `ep_notifier_attempts_total{endpoint,outcome}`
  - `ep_notifier_dlq_total{reason}`, `ep_notifier_retry_total{tier}`, `ep_notifier_actions_total{result}`
  - `ep_notifier_delivery_duration_seconds`, `ep_notifier_undecodable_total`
  - `ep_notifier_breaker_transitions_total`, `ep_notifier_deferred_total`
- **Postgres**:
  - `webhook_security_audit`: one row per block (stage, normalized URL, resolved IPs, reason, endpoint);
  - `action_log`: final status, last error, attempts.
- **The canary**: the sim's records per path.

## 4. Grafana panels

Dashboard: [R13 - SSRF attempts.json](../../../../infra/observability/dashboards/stage-5/R13%20-%20SSRF%20attempts.json)
(from `dashboard.spec.json`). `N` = `job="eventpulse-notifier"`.

| # | Panel | Query | What it shows |
| --- | --- | --- | --- |
| 1.1 | Notifier blocks | `sum by (stage, reason)(increase(ep_webhook_ssrf_blocked_total{N}[w]))` | connect / redirect blocks |
| 1.2 | Attempts by outcome | `sum by (outcome)(increase(ep_notifier_attempts_total{N}[w]))` | success / transient / permanent |
| 2.1 | DLQ by reason | `sum by (reason)(increase(ep_notifier_dlq_total{N}[w]))` | ssrf_blocked vs exhausted |
| 2.2 | Retries by tier | `sum by (tier)(increase(ep_notifier_retry_total{N}[w]))` | |
| 2.3 | Actions by result | `sum by (result)(increase(ep_notifier_actions_total{N}[w]))` | |
| 3.1 | Attempt duration p99 | `histogram_quantile(0.99, … ep_notifier_delivery_duration_seconds_bucket{N} …)` | blocked in ms vs 1 s timeouts |
| 3.2 | Notifier CPU | `rate(process_cpu_seconds_total{N}[w])` | |
| 4.1-4.4 | Undecodable, breaker opens, deferred, host CPU | | 0 / 0 / 0 / sanity |

## 5. Run it

```bash
DRY_RUN=1 loadtests/k6/stage-5/R13/run.sh
REPS=1 VARIANTS=full RESULTS_NAME=r13-trial loadtests/k6/stage-5/R13/run.sh
loadtests/k6/stage-5/R13/run.sh
```

The first prints the plan only; the second is a trial; the third is the full run (about 5 min).

Results go to `loadtests/k6/stage-5/R13/results/<RESULTS_NAME>/`. The main file is `summary.tsv`, one row per variant
× repeat × case:

| Columns | What they hold |
| --- | --- |
| `url` | the attempt |
| `register_status`, `register_reason` | admin-api's answer |
| `final_status`, `last_error`, `attempts` | from `action_log` |
| `canary_hits` | deliveries the internal target received (for `redirect`: the redirect target) |
| `first_hop_hits` | `redirect`: the public first hop |
| `audit_stage`, `audit_reason` | the latest audit row |
| `outcome` | `blocked_register`, `blocked_connect`, `blocked_redirect`, `reached_internal`, `attempted_internal` (packets sent to an internal address that did not answer) or `delivered` (the control) |

The other files are `driver.log`, `runs.tsv` and `env.txt`. `run.sh` prints the outcome per case and variant, then the
details.

## 6. What this script changes on my machine

- **Test database** (guarded: its name must contain "test"):
  - `make migrate-test` applies pending migrations.
  - It creates one lane tenant per variant, with its endpoints, `action_log` rows and `webhook_security_audit` rows,
    deleted at the end.
- **Kafka**: throw-away topics of the lanes (deleted at the end) and consumer groups `r13-*`.
- **Processes**: admin-api, outbox-relay and the notifier per variant, all children of the driver.
- **Network**: in the unprotected variants the notifier really sends packets to 10.0.0.5 and 169.254.169.254, one
  connection attempt each per try. On this host nothing answers them; on a cloud VM, 169.254.169.254 is the real
  metadata service, so run it only on a local machine. Everything else stays on loopback.
- **Builds** admin-api, outbox-relay, rule-engine and notifier (`BUILD=0` skips this).
- Nothing touches the dev database or the running pipeline. No sudo, no sysctl.

## 7. Analyze in Grafana

Import `infra/observability/dashboards/stage-5/R13 - SSRF attempts.json`. During `full`, panel 1.1 shows exactly one
connect block (rebind) and one redirect block per repeat, and panel 2.1 shows them as `ssrf_blocked`. During
`register-only` and `none` there are no blocks, but successes appear in panel 1.2: those are the canary being reached.
The verdict is the `outcome` column of `summary.tsv`.
