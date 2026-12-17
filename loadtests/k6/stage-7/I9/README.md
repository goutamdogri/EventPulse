# I9 Probes

Why this experiment and what I expect: see [notebook/stage-7/experiments/I9/Explanation.md](../../../../notebook/stage-7/experiments/I9/Explanation.md)

## 1. Run the cluster

Everything runs in the local k3d cluster:

```bash
make k8s-up && make k8s-deploy
make k8s-smoke
make chaos-self-test ONLY=net-partition   # the blip cells use the iptables injector
```

Before a run I check:

- everything in ep-app and ep-data is Ready, and there is no `default/chaos-lock`;
- ingest-api has its normal probes: readiness `/readyz`, liveness `/healthz` every 10 s, and the HPA exists;
- Envoy's edge metrics are scraped (`envoy_http_downstream_rq_xx{envoy_http_conn_manager_prefix="edge"}`);
- whether kubelet probe metrics are scraped (`prober_probe_total`). If not, panel 2.3 stays empty and the restarts are the evidence.

Nothing is CPU-pinned.

## 2. Run configuration

The variable is **ingest-api's probe configuration**. Each cell is a Helm values override of the `ingest-api` release (a rolling restart), held for 5 min from 60 s, then `helm rollback` (a second rolling restart). The value paths are `probes.*` in `deploy/helm/ep-service/service.schema.json`. The normal probes are: readiness `/readyz` every 2 s with 3 failures, liveness `/healthz` every 10 s with 3 failures and a 2 s timeout, and startup `/healthz`.

| Cell (`CELLS`) | Experiment file | Override | Load | Its control |
| --- | --- | --- | --- | --- |
| `live-aggr-400` | `chaos/experiments/I9-probe-liveness.yaml` (catalog) | liveness every 2 s, timeout 1 s, 1 failure | 400/s | the rollout part of blip-normal |
| `live-aggr-1200` | `I9-probe-liveness-1200.yaml` | the same aggressive liveness | 1200/s | control-1200 |
| `control-1200` | `I9-control-1200.yaml` | a pod annotation only | 1200/s | n/a |
| `no-readiness` | `I9-probe-no-readiness.yaml` | `probes.readiness.enabled: false` | 400/s | the rollout part of blip-normal |
| `blip-normal` | `I9-kafka-blip-normal-probes.yaml` | annotation + a 60 s Kafka partition at 150 s | 400/s | n/a |
| `blip-dep-liveness` | `I9-probe-liveness-dependency.yaml` | liveness path `/readyz` + the same partition | 400/s | blip-normal |

How each cell works:

- **The Kafka partition** is an iptables DROP, both ways, between the ingest-api pods and the brokers, from 150 s to 210 s (as in I4).
- **A dependency-checking liveness probe** is made by pointing liveness at `/readyz`, which includes the Kafka health check. That's a values-only stand-in for a liveness check written into the code.
- **The iptables rules stay across container restarts.** They live in the pod's network namespace, which a container restart doesn't replace.
- **The HPA stays on.** At 1200 events/s it adds pods, as it would in production.

Each run, done by the chaos runner:

1. A 60 s preflight.
2. A fresh tenant at the cell's rate through Envoy for 8 min.
3. The override at 60 s, and in the blip cells the partition at 150 s.
4. The rollback at 360 s.
5. The recovery wait: the steady state has to hold for 60 s, up to 600 s x 1.5.
6. The audit.

The steady state:

- ingest 5xx (1 min) <= 0.1 %;
- latency-bad (> 50 ms, 1 min) <= 1 %;
- edge 5xx (1 min) <= 0.1 %;
- sink lag <= 5 000 (20 000 at 1200/s);
- no canary loss.

The aborts are: canary loss, or more than 30 ingest-api restarts in 5 min (a runaway storm). The blip cells expect ErrorBudgetFastBurn; the others expect no alert.

Before each run, `run.sh` waits (up to `SETTLE_S`) until ingest-api is back on its normal release: Helm `deployed`, the normal probes, the HPA, and every replica available. Otherwise it marks the run `REFUSED_NOT_SETTLED`.

Matrix: 6 cells x 3 repeats = 18 runs, with the order rotated each repeat. A run takes about 12 min, so the whole thing is about 3 h 35 min.

| Env knob | Default | What it does |
| --- | --- | --- |
| `CELLS` | `live-aggr-400 live-aggr-1200 control-1200 no-readiness blip-normal blip-dep-liveness` | which cells |
| `REPEATS` | 3 | runs per cell |
| `SETTLE_S` | 300 | max wait for the normal release before a run |
| `GAP` | 20 | seconds between runs |
| `CHAOS_PREFLIGHT_S` | 60 | the runner's preflight |
| `RESULTS_NAME` | `i9-<date>` | results folder |
| `EP_KUBE_CONTEXT` | `k3d-eventpulse` | kube context |
| `DRY_RUN` | 0 | 1 = print the plan only |

## 3. Instrumentation needed

Nothing new. These already exist:

- kube-state-metrics: `kube_pod_container_status_restarts_total`, `kube_pod_container_status_waiting_reason`, `kube_deployment_status_replicas_available` / `_replicas`.
- kubelet: `prober_probe_total{probe_type,result}`, if its probes endpoint is scraped.
- ingest-api: `nodejs_eventloop_lag_p99_seconds`, `http_server_requests_total`, `http_server_request_duration_seconds_bucket`, `ep_http_503_total{reason}`.
- Envoy: `envoy_http_downstream_rq_xx`.
- cAdvisor: `container_cpu_usage_seconds_total`. kafka-exporter: `kafka_consumergroup_lag`.
- Prometheus: `ALERTS`. Canary: `ep_canary_lost_total`. node_exporter: `node_cpu_seconds_total`.

Changes for I9 (tooling only):

- **ADDED BY I9** `chaos/experiments/I9-probe-liveness-1200.yaml`, `I9-control-1200.yaml`, `I9-probe-no-readiness.yaml`, `I9-kafka-blip-normal-probes.yaml` and `I9-probe-liveness-dependency.yaml`.
- `I9-probe-liveness.yaml` is now 400 events/s for 8 min with the override at 60 s for 5 min. It has the latency-bad and edge checks in the steady state, a restart-storm abort, and records restarts by pod, CrashLoopBackOff, probe failures, ready and total pods, CPU, event-loop lag, p99, responses by code, 503s, edge responses and alerts by SLO.

## 4. Grafana panels

| # | Panel | Query ([w] = $__rate_interval) | What it shows |
| --- | --- | --- | --- |
| 1.1 | Edge responses by class | `sum by (envoy_response_code_class) (rate(envoy_http_downstream_rq_xx{envoy_http_conn_manager_prefix="edge"}[w]))` | what clients got |
| 1.2 | Ingest responses by code | `sum by (code) (rate(http_server_requests_total{service="ingest-api",...}[w]))` | cold pods answering errors |
| 1.3 | Ingest p99 | `histogram_quantile(0.99, ...)` | load near the knee |
| 2.1 | Restarts by pod | `sum by (pod) (kube_pod_container_status_restarts_total{container="ingest-api"})` | liveness kills |
| 2.2 | Ready vs total pods | `kube_deployment_status_replicas_available` / `_replicas` | the storm, the HPA |
| 2.3 | Probe failures by type | `sum by (probe_type) (rate(prober_probe_total{result="failed"}[w]))` | which probe failed |
| 2.4 | CrashLoopBackOff | `sum(kube_pod_container_status_waiting_reason{reason="CrashLoopBackOff"})` | back-off slowing recovery |
| 2.5 | Event-loop lag p99 | `max by (pod) (nodejs_eventloop_lag_p99_seconds{...})` vs 1 s | why /healthz is late |
| 2.6 | CPU by pod | `sum by (pod) (rate(container_cpu_usage_seconds_total{container="ingest-api"}[w]))` | how close to the knee |
| 2.7 | SLO alerts by SLO | `count by (alertname, slo) (ALERTS{alertstate="firing",alertname=~"ErrorBudget.*"})` | detection |
| 3.1 | 503s by reason | `sum by (reason) (rate(ep_http_503_total[w]))` | inside ingest-api |
| 3.2 | Sink lag | `sum(kafka_consumergroup_lag{consumergroup="sink-clickhouse"})` | downstream at 1200/s |
| 4.1 | Restarts outside ingest-api | `increase(kube_pod_container_status_restarts_total{container!="ingest-api"}[w]) > 0` | must stay 0 |
| 4.2 | Canary lost | `increase(ep_canary_lost_total[5m])` | must stay 0 |
| 4.3 | Host CPU busy | `1 - avg(rate(node_cpu_seconds_total{mode="idle"}[w]))` | the laptop at 1200/s |

Verify in Grafana Explore before the first run:

```promql
sum by (probe_type, result) (rate(prober_probe_total{namespace="ep-app",container="ingest-api"}[1m]))
max by (pod) (nodejs_eventloop_lag_p99_seconds{namespace="ep-app",pod=~"ingest-api-.*"})
```

## 5. Run it

```bash
cd loadtests/k6/stage-7/I9
DRY_RUN=1 ./run.sh                                                    # (a) the plan
CELLS="blip-dep-liveness" REPEATS=1 RESULTS_NAME=i9-trial ./run.sh    # (b) trial, ~12 min, never quoted
./run.sh                                                              # (c) the experiment, ~3 h 35 min
```

To watch during a run, in another terminal:

```bash
kubectl -n ep-app get pods -l app.kubernetes.io/name=ingest-api -w   # RESTARTS and CrashLoopBackOff
make chaos-note TEXT="what I see"
```

Results go to `results/<name>/`:

- `summary.tsv`, one row per run:
  - the cell and rate, ingest-api restarts during the run and when the first came, peak CrashLoopBackOff;
  - peak liveness and readiness failures per second, minimum ready and maximum total pods, peak CPU a pod, peak event-loop lag;
  - p99 (baseline, max), peak ingest 5xx, 503s and edge 5xx per second;
  - when users could see it and for how long per check, MTTR, recovery after the fault ended (the blip's end, or the rollback);
  - alerts by SLO, k6 counts, the audit, budgets.
- `runs.tsv` (REFUSED_NOT_SETTLED marks a run skipped because the last one hadn't settled), `env.txt` (normal probes, resources, HPA range).
- `runs/<testid>.json` with `.k6.json`, `.row.json`, `.out` and `.log` next to it.

## 6. What this script changes on my machine

- **Helm:** each run upgrades the `ingest-api` release in ep-app with `--reuse-values` plus the cell's probe values (or an annotation), then `helm rollback` to the revision before. Two rolling restarts and two Helm revisions per run.
- **The blip cells:** iptables DROP rules (`OUTPUT -d <broker ip>` / `INPUT -s <broker ip>`) inside the ingest-api pods' network namespace, through an ephemeral debug container (`--profile=netadmin`), from 150 s to 210 s. They're deleted at 210 s, on abort or Ctrl-C, and by the debug container at its own deadline.
- **Restarts:** an aggressive or dependency-checking liveness probe makes the kubelet restart ingest-api containers. That's the point of the experiment. The abort stops a run at 30 restarts in 5 min.
- Revert: `helm rollback ingest-api <revision before>` and deleting the iptables rules, at the end and on abort, Ctrl-C or error. If a run crashes, run `make chaos-revert-all`, then check `helm -n ep-app history ingest-api` and the probes.
- One tenant (`chaos-...`) per run, and the chaos lock during each run.
- No sudo, sysctl or host iptables.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-7/I9 - Probes.json`](../../../../infra/observability/dashboards/stage-7/I9%20-%20Probes.json). Import it (Dashboards -> New -> Import) and pick the in-cluster Prometheus as `ds`. Zoom to a run's window from `runs.tsv`.

Read it in this order:

1. Row 1: what did users get?
2. Row 2: did the probes kill healthy pods, send traffic to cold ones, or turn the Kafka cut into a restart storm?
3. Row 3: where did the errors come from?
4. Row 4: was the run clean?

Always compare a cell with its control.
