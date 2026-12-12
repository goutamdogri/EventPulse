# rollout-audit (Stage 7 step 9, S7-F5)

Two tools for zero-downtime rollouts:

- **`make rollout-audit`**: proves a rollout under load. It runs constant k6 load through Envoy, performs a rollout,
  then judges the run by the audit (no failed request, no lost event, bounded duplicates, lag back, no page). Needs a
  cluster (`make k8s-up`), k6 and kubectl.
- **`make rollout-config-check`**: keeps the cooperating settings that make a rollout clean from drifting apart. It
  reads the rendered manifests, needs no cluster, and runs in CI as step 5 of `make k8s-validate`.

```bash
make rollout-audit                                            # ingest-api, kubectl rollout restart, 200/s
make rollout-audit COMPONENT=consumers RUNS=3                 # every KEDA consumer at once, three times
make rollout-audit COMPONENT=all ACTION=upgrade VERSION=sha-<12 hex>   # a real image bump of everything (+ migrations)
make rollout-audit COMPONENT=ingest-api ACTION=delete-pod     # SIGTERM one pod at a time: graceful shutdown
make rollout-audit COMPONENT=data                             # PgBouncer + a Strimzi rolling restart of the brokers
make rollout-audit ACTION=negative                            # preStop 0 + SHUTDOWN_DEADLINE_MS=1: MUST fail
make rollout-audit-all                                        # all of plan step 9.3 (~2 h on k3d)
make rollout-config-check VERBOSE=1                           # every rule on every environment
DRY_RUN=1 COMPONENT=all node tools/rollout-audit/src/cli.ts   # what a run would touch
```

| Component | Workloads |
| --- | --- |
| `ingest-api` | ingest-api |
| `apis` | ingest-api, query-api, admin-api |
| `consumers` | sink-clickhouse raw / agg / late, processor, rule-engine, notifier |
| `all` | the APIs, the consumers, outbox-relay, Envoy (with `upgrade`: ep-jobs' migrations first) |
| `data` | PgBouncer, the Kafka brokers (`strimzi.io/manual-rolling-update`: one broker at a time) |
| a workload name | that Deployment alone |

## The verdict

Implemented in `src/verdict.ts`, unit-tested in `src/verdict.spec.ts`:

- **Failed requests:** any answer except 202 counts, connection errors included. A 429 is reported, not counted (a
  rate limit would happen without a deploy too); a jump in 429s during the rollout is a warning.
- **Lost:** an event that got a 202 but is not in ClickHouse once drained. A run that never drains fails as "not
  drained".
- **Extra:** stored beyond the 202s. Allowed only up to the answers without a verdict (5xx, network errors), because
  such an event may or may not have been stored.
- **Duplicates:** rows not merged yet, at most `max(50, MAX_DUPLICATE_RATIO × 202s)` (default 2 %). Consumers are
  at least once across a rebalance; the bound starts there and is tightened from measurements.
- **Lag:** every consumer group back to its pre-rollout baseline + `LAG_SLACK` (200).
- **Other failures:** a page-severity alert fired in the window, the rollout not completed, or a container
  restarted.

Every run is appended to `docs/generated/rolling-deploy.json`. The table and the "Done when" status of
`docs/reports/stage-7-rolling-deploy.md` are rewritten between its markers. Raw files go to
`.run/rollout-audit/<run>/`: k6 summaries and logs (each failure with its time and error), plus the measurements.

## The config check

`src/config-check.ts` has rules R1 to R8. Why each one is needed:
[docs/design/deployment.md](../../docs/design/deployment.md#why-zero-downtime-needs-several-cooperating-settings-step-9).

- **R1 strategy:** maxUnavailable 0, maxSurge ≥ 1.
- **R2 propagation:** preStop ≥ the DNS TTL Envoy respects + 2 s.
- **R3 grace:** the grace period covers preStop + the shutdown deadline (Envoy: preStop + drain time).
- **R4 readiness:** every app Deployment has a readiness probe.
- **R5 pdb:** maxUnavailable 1.
- **R6 keep-alive:** Envoy's upstream idle timeout is below Node's keep-alive.
- **R7 retries:** ingest retries only before the request reached the app.
- **R8 capacity:** the quota holds every app Deployment's minimum plus one surge pod each.

Options: `DNS_TTL_S` (default 5, CoreDNS's kubernetes plugin), `RENDER=1` (render again instead of reusing
`.run/k8s/validate/<env>.yaml`).

## Environment

| Variable | Meaning | Default |
| --- | --- | --- |
| `ENV` | helmfile environment | `local` |
| `EP_KUBE_CONTEXT` | kube context | `k3d-eventpulse` |
| `EDGE_URL` | the edge; port-forward to `svc/envoy` when unreachable | `http://localhost:18080` |
| `PROM_URL` | Prometheus; port-forward to `svc/kps-prometheus` when unreachable | `http://localhost:19090` |
| `RATE` | load, events per second | 200 |
| `STEADY_S` / `AFTER_S` | load before / after the rollout | 60 / 60 |
| `ROLLOUT_TIMEOUT_S` | | 600 |
| `DRAIN_TIMEOUT_S` | | 300 |
| `LAG_TIMEOUT_S` | | 180 |
| `MAX_DUPLICATE_RATIO` | | 0.02 |
| `LAG_SLACK` | | 200 |
| `RUNS` | runs in a row | 1 |
| `DRY_RUN=1` | print the plan only | |

In the cloud: `ENV=cloud-test EP_KUBE_CONTEXT=eventpulse-cloud-test EDGE_URL= PROM_URL=`. Both then go through port
forwards, so run it from a machine that can reach the API (`scripts/cloud/runner-access.sh open`).
