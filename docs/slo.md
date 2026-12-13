# EventPulse SLOs (Stage 7, S7-F9)

What the platform promises its users, how each promise is measured, when someone is woken up, and what happens when
the promise is at risk. The source of truth is [deploy/observability/slo.yaml](../deploy/observability/slo.yaml);
`make slo-gen` turns it into the recording and alerting rules
([deploy/observability/rules/slo.generated.yml](../deploy/observability/rules/slo.generated.yml)) and the two tables
below. `make slo-check` (CI) fails when either is stale or a page lacks its runbook. Every alert, paging or not:
[alerts.md](alerts.md).

## SLIs: what is measured, and where

| SLO | Where it is measured | Why there |
| --- | --- | --- |
| ingest-availability | ingest-api's own request counter (`http_server_requests_total`, step 2a), route `/v1/events` | the server's view of every request it answered. 4xx (bad key, 413, 429) are the client's and excluded; every 5xx, 503 included (Kafka down, queue full, shutting down), is bad. Not measured: requests that never reached ingest-api (Envoy or the network down): the canary and, from step 5, Envoy's own counters see those |
| ingest-latency | ingest-api's duration histogram, bucket `le="0.05"` | the time the client waits for its 202, which includes the Kafka acknowledgement (ingest answers only once the event is durable). The histogram has no status code label (cardinality), so the fast 4xx count too: a known small optimism |
| freshness | query-api's active prober (S4-F8): a marker event posted to ingest, then polled until a queryable aggregate counts it (Path A, the ClickHouse MV) | the user-visible promise "an event shows up in the dashboards within seconds", measured end to end through the real path, not inferred from consumer lag. A marker never visible within the probe timeout is bad, not missing |
| notification-delivery | the notifier: the start of an action's first webhook attempt minus the action's `created_at` (the alert transition) | "condition met to webhook sent" is the platform's part; the receiver's speed is not. Retries are not observed again (the first attempt decides) |
| invariant: no acknowledged event lost | the canary (`tools/canary`): one traced event every 5 s, each acknowledged one looked up in ClickHouse | not an SLO with a budget: zero is the only acceptable number, so any loss pages (`AcknowledgedEventLost`) |

## Targets, windows, budgets

<!-- GENERATED:slo-table -->
| SLO | Target | Window | Budget (all failing) | Good | Valid (total) | Min. events to page | Runbook |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `ingest-availability` | 99.9% | 30d | 43 min | `http_server_requests_total{service="ingest-api",route="/v1/events",method="POST",code="202"}` | `http_server_requests_total{service="ingest-api",route="/v1/events",method="POST",code!~"4.."}` | 100 | [runbook](runbooks/ingest-availability.md) |
| `ingest-latency` | 99% | 30d | 7.2 h | `http_server_request_duration_seconds_bucket{service="ingest-api",route="/v1/events",method="POST",le="0.05"}` | `http_server_request_duration_seconds_count{service="ingest-api",route="/v1/events",method="POST"}` | 100 | [runbook](runbooks/ingest-latency.md) |
| `freshness` | 99% | 30d | 7.2 h | `ep_freshness_seconds_bucket{path="mv",le="5"}` | `ep_freshness_seconds_count{path="mv"}` + `ep_freshness_probe_timeouts_total{path="mv"}` | 20 | [runbook](runbooks/freshness.md) |
| `notification-delivery` | 99% | 30d | 7.2 h | `ep_notifier_first_attempt_delay_seconds_bucket{le="60"}` | `ep_notifier_first_attempt_delay_seconds_count` | 5 | [runbook](runbooks/notification-delivery.md) |
<!-- /GENERATED:slo-table -->

"Budget (all failing)": how long the SLI could be 100% bad in one window before the target is missed. A burn rate of
1x spends the budget exactly over the window; 14.4x spends 2% of it in one hour.

## Alerts

Multi-window, multi-burn-rate (SRE workbook): an alert needs the burn rate above its factor over a long window (it is
real) and a short one (it is still happening, so it resolves soon after the errors stop). Each also needs a minimum
number of valid events in the long window: one failed request at 03:00 is 100% errors over five minutes and must not
wake anyone.

<!-- GENERATED:alert-table -->
| Alert | SLO | Severity | Condition | Budget burned when it fires |
| --- | --- | --- | --- | --- |
| `ErrorBudgetFastBurn` | `ingest-availability` | page | > 14.4x budget (1.44% errors) over 1h and 5m, for 1m | 2% |
| `ErrorBudgetSlowBurn` | `ingest-availability` | page | > 6x budget (0.6% errors) over 6h and 30m, for 5m | 5% |
| `ErrorBudgetBurnTicket` | `ingest-availability` | ticket | > 1x budget (0.1% errors) over 3d and 6h, for 30m | 10% |
| `ErrorBudgetFastBurn` | `ingest-latency` | page | > 14.4x budget (14.4% errors) over 1h and 5m, for 1m | 2% |
| `ErrorBudgetSlowBurn` | `ingest-latency` | page | > 6x budget (6% errors) over 6h and 30m, for 5m | 5% |
| `ErrorBudgetBurnTicket` | `ingest-latency` | ticket | > 1x budget (1% errors) over 3d and 6h, for 30m | 10% |
| `ErrorBudgetFastBurn` | `freshness` | page | > 14.4x budget (14.4% errors) over 1h and 5m, for 1m | 2% |
| `ErrorBudgetSlowBurn` | `freshness` | page | > 6x budget (6% errors) over 6h and 30m, for 5m | 5% |
| `ErrorBudgetBurnTicket` | `freshness` | ticket | > 1x budget (1% errors) over 3d and 6h, for 30m | 10% |
| `ErrorBudgetFastBurn` | `notification-delivery` | page | > 14.4x budget (14.4% errors) over 1h and 5m, for 1m | 2% |
| `ErrorBudgetSlowBurn` | `notification-delivery` | page | > 6x budget (6% errors) over 6h and 30m, for 5m | 5% |
| `ErrorBudgetBurnTicket` | `notification-delivery` | ticket | > 1x budget (1% errors) over 3d and 6h, for 30m | 10% |
<!-- /GENERATED:alert-table -->

Routing (deploy/observability/alertmanager/config.yml): `page` wakes someone (receiver `pager`), `ticket` is next
working day (`tickets`). A data-plane page (`KafkaBrokersDown`, `PostgresCoreDown`) inhibits the SLO pages it causes,
so one outage is one page that names its cause.

## Error budget policy

The budget is the amount of unreliability the SLO allows; it is spent on releases, experiments and incidents alike.
`slo:error_budget_remaining:ratio` (SLO dashboard) shows what is left of each 30-day budget.

| Budget remaining | What happens | Who decides |
| --- | --- | --- |
| > 50% | normal: deploys and chaos experiments as planned | the owner of the change |
| 50% to 0% | risky changes need a rollback plan written down before they ship; chaos experiments that could burn this SLO wait; the top consumer of the budget gets a ticket | the on-call engineer, in the weekly review |
| exhausted (0% or less) | freeze: only fixes and reliability work ship for that service until the 30-day window has recovered above 0; a postmortem for every incident that spent more than 20% (docs/postmortems/) | the service owner; a lift needs a written reason in the postmortem |
| an `AcknowledgedEventLost` page | stop the line: no deploys until the cause is understood, whatever the budgets say | whoever is on call |

How to change a target: edit `slo.yaml` (target, `min_events`), run `make slo-gen`, commit the generated files with
the reason in the commit message. Tighten only with 30 days of data showing the new target would have held; loosen
only with a postmortem or a product decision that names what users lose.

## Known blind spots

- **Before ingest-api**: a request that never reaches ingest-api (network, Envoy down from step 5) is not in the
  availability SLI. The canary sends through the edge and sees it as rejected or timed-out sends (`ep_canary_rejected_total`).
- **Latency of the 202 only**: the duration histogram has no code label, so 4xx responses (fast) are in the latency SLI.
- **Freshness of one tenant**: the prober is one reserved tenant (`__probe`); a hot tenant whose own events lag behind
  (a skewed partition) is not seen. The skew alerts (stage-6.yml) and the per-tenant queue metrics cover it as tickets.
- **Expired actions**: an action dead-lettered before any attempt (older than `ACTION_MAX_AGE_MS`) never enters the
  delivery SLI; `ep_notifier_dlq_total{reason="expired"}` shows it.
- **Low traffic**: below `min_events` in the long window an SLO never pages; a total outage at night with no traffic is
  caught by the canary (it keeps sending), not by the SLOs.
- **The alerting pipeline itself**: if Prometheus or Alertmanager is down nothing pages; the Watchdog heartbeat and the
  deadman checker (outside both) cover that ([watchdog](runbooks/watchdog.md)).
