# I10 Graceful shutdown

Why this experiment and what I expect: see [notebook/stage-7/experiments/I10/Explanation.md](../../../../notebook/stage-7/experiments/I10/Explanation.md)

## 1. Run the cluster

Everything runs in the local k3d cluster:

```bash
make k8s-up && make k8s-deploy
make k8s-smoke
```

Before a run I check:

- everything in ep-app and ep-data is Ready, and there is no `default/chaos-lock`;
- ingest-api and processor are on their normal shutdown settings: preStop sleep 8 s, `SHUTDOWN_DEADLINE_MS` unset (25 s), no `chaos-i10` annotation;
- the processor has one replica (KEDA keeps it at one at 300 events/s);
- Envoy's cluster metrics are scraped (`envoy_cluster_upstream_cx_destroy_remote_with_active_rq`).

Nothing is CPU-pinned.

## 2. Run configuration

The variable is **how a pod shuts down**.

A pod shuts down with its own spec, not the new one. So the rollout at 60 s stops pods that still have the normal settings. The changed pods are stopped three ways while the override holds:

1. a graceful pod kill (`kubectl delete pod`, SIGTERM) at 150 s;
2. another at 240 s;
3. the `helm rollback` rollout at 360 s.

| Cell (`CELLS`) | Experiment file | Target | Override | Its control |
| --- | --- | --- | --- | --- |
| `api-control` | `chaos/experiments/I10-control-api.yaml` | ingest-api | a pod annotation only | n/a |
| `api-no-prestop` | `I10-no-prestop-only.yaml` | ingest-api | `preStop.sleepSeconds: 0` | api-control |
| `api-no-drain` | `I10-no-prestop.yaml` (catalog) | ingest-api | preStop 0 + `SHUTDOWN_DEADLINE_MS: "1"` | api-control |
| `proc-control` | `I10-control-processor.yaml` | processor | a pod annotation only | n/a |
| `proc-no-leave` | `I10-processor-no-clean-leave.yaml` | processor | `SHUTDOWN_DEADLINE_MS: "1"` | proc-control |

What each override means:

- `SHUTDOWN_DEADLINE_MS=1` makes the process exit about 1 ms after SIGTERM, before its shutdown phases run. ingest-api doesn't finish its in-flight requests. The processor doesn't commit its offsets or leave the consumer group.
- `api-no-drain` is the same setting as `make rollout-audit ACTION=negative`.

Each run, done by the chaos runner:

1. A 60 s preflight.
2. A fresh tenant at 300 events/s through Envoy for 8 min.
3. The override at 60 s, the kills at 150 s and 240 s, and the rollback at 360 s.
4. The recovery wait: the steady state has to hold for 60 s, up to 300 s x 1.5.
5. The audit.

The steady state:

- ingest 5xx (1 min) <= 0.1 %;
- latency-bad (> 50 ms, 1 min) <= 1 %;
- edge 5xx (1 min) <= 0.1 %;
- processor lag <= 5 000;
- sink lag <= 5 000;
- no canary loss.

The aborts are: ingest errors above 5 % for 60 s, or canary loss. No alert is expected.

Before each run, `run.sh` waits (up to `SETTLE_S`) until both releases are back to normal: Helm `deployed`, the normal shutdown settings, and every replica updated and available. Otherwise it marks the run `REFUSED_NOT_SETTLED`.

Matrix: 5 cells x 3 repeats = 15 runs, with the order rotated each repeat. A run takes about 12 min, so the whole thing is about 3 h.

| Env knob | Default | What it does |
| --- | --- | --- |
| `CELLS` | `api-control api-no-prestop api-no-drain proc-control proc-no-leave` | which cells |
| `REPEATS` | 3 | runs per cell |
| `SETTLE_S` | 300 | max wait for the normal releases before a run |
| `GAP` | 20 | seconds between runs |
| `CHAOS_PREFLIGHT_S` | 60 | the runner's preflight |
| `RESULTS_NAME` | `i10-<date>` | results folder |
| `EP_KUBE_CONTEXT` | `k3d-eventpulse` | kube context |
| `DRY_RUN` | 0 | 1 = print the plan only |

## 3. Instrumentation needed

Nothing new. These already exist:

- Envoy:
  - `envoy_http_downstream_rq_xx` (what clients got);
  - `envoy_cluster_upstream_cx_destroy_remote_with_active_rq` (the upstream closed a connection with a request on it);
  - `envoy_cluster_upstream_cx_connect_fail` and `envoy_cluster_upstream_rq_retry`.
- ingest-api: `http_server_requests_total`, `http_server_request_duration_seconds_bucket`, `ep_http_503_total{reason}`.
- processor:
  - `ep_consumer_rebalances_total{group,reason}` and `ep_consumer_assigned_partitions{group}` (packages/kafka-config);
  - `ep_processor_duplicates_total` (events skipped by its dedup).
- kafka-exporter: `kafka_consumergroup_lag`.
- kube-state-metrics: `kube_deployment_status_replicas*`, `kube_pod_container_status_restarts_total`.
- Others: `ALERTS`, `ep_canary_lost_total`, `node_cpu_seconds_total`, `container_cpu_usage_seconds_total`.

Changes for I10 (tooling only):

- **ADDED BY I10** `chaos/experiments/I10-control-api.yaml`, `I10-no-prestop-only.yaml`, `I10-control-processor.yaml` and `I10-processor-no-clean-leave.yaml`.
- `I10-no-prestop.yaml` is now 8 min of load. The override is held for 5 min with two pod kills. The steady state has the 1 min error, latency-bad, edge and processor-lag checks. It records the Envoy resets, connect failures and retries, the processor's rebalances, assigned partitions and duplicates, lag, pods and alerts by SLO.

## 4. Grafana panels

| # | Panel | Query ([w] = $__rate_interval) | What it shows |
| --- | --- | --- | --- |
| 1.1 | Edge responses by class | `sum by (envoy_response_code_class) (rate(envoy_http_downstream_rq_xx{envoy_http_conn_manager_prefix="edge"}[w]))` | what clients got |
| 1.2 | Processor lag | `sum(kafka_consumergroup_lag{consumergroup="processor"})` | partitions nobody read |
| 1.3 | Ingest p99 | `histogram_quantile(0.99, ...)` | the load moving to the other pod |
| 2.1 | Upstream resets with an active request | `sum by (envoy_cluster_name) (rate(envoy_cluster_upstream_cx_destroy_remote_with_active_rq[w]))` | exits without a drain |
| 2.2 | Connect failures and retries | `sum(rate(envoy_cluster_upstream_cx_connect_fail[w]))`, `..._rq_retry` | sending to a pod that is gone |
| 2.3 | Ingest responses by code | `sum by (code) (rate(http_server_requests_total{service="ingest-api",...}[w]))` | 503 while draining |
| 2.4 | Partitions held by live members | `sum(ep_consumer_assigned_partitions{group="processor"})` vs 6 | orphaned partitions |
| 2.5 | Processor rebalances | `sum by (reason) (increase(ep_consumer_rebalances_total{group="processor"}[1m]))` | a storm or not |
| 2.6 | Duplicates skipped | `sum(rate(ep_processor_duplicates_total[w]))` | events read again |
| 2.7 | Ready vs total pods | `kube_deployment_status_replicas_available` / `_replicas` | the kills and rollouts |
| 2.8 | SLO alerts by SLO | `count by (alertname, slo) (ALERTS{alertstate="firing",alertname=~"ErrorBudget.*"})` | none expected |
| 3.1 | 503s by reason | `sum by (reason) (rate(ep_http_503_total[w]))` | inside ingest-api |
| 3.2 | CPU by pod | `sum by (pod) (rate(container_cpu_usage_seconds_total{container=~"ingest-api\|processor"}[w]))` | checkpoint restore |
| 4.1 | Restarts | `increase(kube_pod_container_status_restarts_total{namespace=~"ep-.*"}[w]) > 0` | must stay 0 |
| 4.2 | Canary lost | `increase(ep_canary_lost_total[5m])` | must stay 0 |
| 4.3 | Host CPU busy | `1 - avg(rate(node_cpu_seconds_total{mode="idle"}[w]))` | the laptop |

Verify in Grafana Explore before the first run:

```promql
sum by (envoy_cluster_name) (envoy_cluster_upstream_cx_destroy_remote_with_active_rq)
sum by (group) (ep_consumer_assigned_partitions)
```

## 5. Run it

```bash
cd loadtests/k6/stage-7/I10
DRY_RUN=1 ./run.sh                                               # (a) the plan
CELLS="proc-no-leave" REPEATS=1 RESULTS_NAME=i10-trial ./run.sh  # (b) trial, ~12 min, never quoted
./run.sh                                                         # (c) the experiment, ~3 h
```

To watch during a run, in another terminal:

```bash
kubectl -n ep-app get pods -l 'app.kubernetes.io/name in (ingest-api,processor)' -w
make chaos-note TEXT="what I see"
```

Results go to `results/<name>/`:

- `summary.tsv`, one row per run:
  - the cell and target;
  - k6 requests that failed (not 202 or 429);
  - peak edge 5xx, ingest 5xx, Envoy resets, connect failures, retries and 503s per second;
  - p99 (baseline, max);
  - minimum ready and maximum total pods;
  - the processor's peak rebalances a minute, minimum partitions held and seconds with fewer than 6 held;
  - duplicates skipped (an estimate), peak processor and sink lag;
  - when users could see it and for how long per check, MTTR, recovery after the rollback;
  - alerts by SLO, k6 counts, the audit, budgets.
- `runs.tsv` (REFUSED_NOT_SETTLED marks a run skipped because the last one hadn't settled), `env.txt` (the normal shutdown settings, replicas, session timeout).
- `runs/<testid>.json` with `.k6.json`, `.row.json`, `.out` and `.log` next to it.

## 6. What this script changes on my machine

- **Helm:** each run upgrades the `ingest-api` or `processor` release in ep-app with `--reuse-values` plus the cell's shutdown values (or an annotation), then `helm rollback` to the revision before. Two rolling updates and two Helm revisions per run.
- **Pod kills:** `kubectl delete pod` (graceful, SIGTERM) of one pod of the target at 150 s and 240 s. The ReplicaSet makes a new one.
- **Failed requests on purpose:** in the api cells some requests fail when the pods stop. That's what the experiment measures. The abort stops a run above 5 % errors for a minute.
- Revert: `helm rollback <release> <revision before>`, at the end and on abort, Ctrl-C or error. If a run crashes, run `make chaos-revert-all`, then check `helm -n ep-app history ingest-api` and `processor`.
- One tenant (`chaos-...`) per run, and the chaos lock during each run.
- No sudo, sysctl or iptables.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-7/I10 - Graceful shutdown.json`](../../../../infra/observability/dashboards/stage-7/I10%20-%20Graceful%20shutdown.json). Import it (Dashboards -> New -> Import) and pick the in-cluster Prometheus as `ds`. Zoom to a run's window from `runs.tsv`.

Read it in this order:

1. Row 1: did users or the pipeline notice?
2. Row 2: connections cut, partitions orphaned, events read twice?
3. Row 3: where did the errors come from?
4. Row 4: was the run clean?

The pod stops to look at are at +90 s and +180 s after the override, and at the rollback (+300 s). Always compare a cell with its control.
