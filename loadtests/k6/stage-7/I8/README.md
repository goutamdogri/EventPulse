# I8 Resource limits

Why this experiment and what I expect: see [notebook/stage-7/experiments/I8/Explanation.md](../../../../notebook/stage-7/experiments/I8/Explanation.md)

## 1. Run the cluster

Everything runs in the local k3d cluster:

```bash
make k8s-up && make k8s-deploy
make k8s-smoke
```

Before a run I check:

- everything in ep-app and ep-data is Ready, and there is no `default/chaos-lock`;
- ingest-api is on its normal release: Helm `deployed`, no CPU limit (`kubectl -n ep-app get deploy ingest-api -o jsonpath='{.spec.template.spec.containers[0].resources}'`), and its HPA exists;
- cAdvisor's CFS metrics are scraped. `container_cpu_cfs_periods_total{namespace="ep-app"}` only has series for containers **with** a CPU limit, so it may be empty before the first CPU cell. That's normal.

Nothing is CPU-pinned.

## 2. Run configuration

The variable is **the resource limit on ingest-api**. Each cell is a Helm values override of the `ingest-api` release, which means a rolling restart of both pods. It's held for 5 min, then rolled back with `helm rollback`, a second rolling restart. The HPA is turned off in every cell, so the pod count stays at 2 and the HPA can't add pods to hide the throttling.

| Cell (`CELLS`) | Experiment file | Override |
| --- | --- | --- |
| `control` | `chaos/experiments/I8-control.yaml` | HPA off + a pod annotation (rollout only, no new limit) |
| `cpu-300m` | `I8-cpu-limit.yaml` (the catalog cell) | HPA off, `requests.cpu` = `limits.cpu` = 300m (~70 % of the average use) |
| `cpu-250m` | `I8-cpu-limit-250m.yaml` | HPA off, request = limit = 250m (~85 %) |
| `mem-160-heap75` | `I8-mem-limit-heap75.yaml` | HPA off, `limits.memory` 160Mi (request 128Mi), heap 75 % = 120 MiB |
| `mem-160-heap90` | `I8-mem-limit-heap90.yaml` | HPA off, `limits.memory` 160Mi, heap 90 % = 144 MiB |

Why it's set up this way:

- **The request moves with the limit.** Kubernetes rejects a CPU limit below the request. The normal request is 500m, so the CPU cells lower both.
- **The ~70 % and ~85 %** come from the autoscaling calibration: ~1.3m per event/s + 16m idle, so ~211m a pod at 150 events/s each.
- **The heap is not set directly.** The chart sets `--max-old-space-size` from the memory limit (`heapPercent`, allowed 10-90). A heap above the limit can't be configured, so 90 % is the closest the chart allows.
- **The memory cells use `wait: false`.** Helm doesn't wait for the rollout, in case OOM-killed pods never settle.

Each run, done by the chaos runner:

1. A 60 s preflight.
2. A fresh tenant at 300 events/s through Envoy for 8 min.
3. The override at 60 s.
4. `helm rollback` at 360 s.
5. The recovery wait: the steady state has to hold for 60 s, up to 600 s x 1.5.
6. The audit.

The steady state:

- ingest 5xx (1 min) <= 0.1 %;
- latency-bad (> 50 ms, 1 min) <= 1 %;
- edge 5xx (1 min) <= 0.1 %;
- sink lag <= 5 000;
- no canary loss.

No alert is expected. The aborts are: ingest errors above 20 % for 60 s, or canary loss.

Before each run, `run.sh` waits (up to `SETTLE_S`) until ingest-api is back on its normal release: Helm `deployed`, the normal resources, the HPA back, and every replica available. Otherwise it marks the run `REFUSED_NOT_SETTLED`.

Matrix: 5 cells x 3 repeats = 15 runs, with the order rotated each repeat. A run takes about 11 min, so the whole thing is about 2 h 55 min.

| Env knob | Default | What it does |
| --- | --- | --- |
| `CELLS` | `control cpu-300m cpu-250m mem-160-heap75 mem-160-heap90` | which cells |
| `REPEATS` | 3 | runs per cell |
| `SETTLE_S` | 300 | max wait for the normal release before a run |
| `GAP` | 20 | seconds between runs |
| `CHAOS_PREFLIGHT_S` | 60 | the runner's preflight |
| `RESULTS_NAME` | `i8-<date>` | results folder |
| `EP_KUBE_CONTEXT` | `k3d-eventpulse` | kube context |
| `DRY_RUN` | 0 | 1 = print the plan only |

## 3. Instrumentation needed

Nothing new. These already exist:

- cAdvisor: `container_cpu_usage_seconds_total`, `container_cpu_cfs_periods_total`, `container_cpu_cfs_throttled_periods_total`, `container_cpu_cfs_throttled_seconds_total`, `container_memory_working_set_bytes`.
- kube-state-metrics: `kube_pod_container_resource_limits`, `kube_pod_container_status_restarts_total`, `kube_pod_container_status_last_terminated_reason`, `kube_deployment_status_replicas_available`.
- ingest-api: prom-client default metrics (`nodejs_eventloop_lag_p99_seconds`, `nodejs_heap_size_used_bytes`, `nodejs_gc_duration_seconds`), plus `http_server_request_duration_seconds_bucket`, `http_server_requests_total`, `ep_http_503_total{reason}`.
- Envoy: `envoy_http_downstream_rq_xx`.
- node_exporter: `node_cpu_seconds_total`. Canary: `ep_canary_lost_total`.

Changes for I8 (tooling only):

- **ADDED BY I8** `chaos/experiments/I8-control.yaml`, `I8-cpu-limit-250m.yaml`, `I8-mem-limit-heap75.yaml` and `I8-mem-limit-heap90.yaml`.
- `I8-cpu-limit.yaml` is now a 300m limit with the request lowered to match and the HPA off, under 8 min of load with the override at 60 s for 5 min. It has the latency-bad and edge checks in the steady state, and records throttling, CPU vs limit, event-loop lag, GC, memory, heap, restarts by reason, p50/p99 and edge responses.

## 4. Grafana panels

| # | Panel | Query ([w] = $__rate_interval) | What it shows |
| --- | --- | --- | --- |
| 1.1 | Ingest p50 and p99 | `histogram_quantile(0.5 / 0.99, sum by (le) (rate(http_server_request_duration_seconds_bucket{...}[w])))` | the tail moves, the median doesn't |
| 1.2 | Latency-bad ratio | share slower than 50 ms, 1 min | the SLI |
| 1.3 | Edge responses | `sum by (envoy_response_code_class) (rate(envoy_http_downstream_rq_xx{...}[w]))` | errors clients saw |
| 2.1 | CPU per pod vs limit | `sum by (pod) (rate(container_cpu_usage_seconds_total{container="ingest-api"}[w]))`, `kube_pod_container_resource_limits{resource="cpu"}` | the average looks fine |
| 2.2 | Throttled periods | `rate(container_cpu_cfs_throttled_periods_total[w]) / rate(container_cpu_cfs_periods_total[w])` | but the pod is throttled |
| 2.3 | Event-loop lag p99 | `max by (pod) (nodejs_eventloop_lag_p99_seconds{...})` | the waiting, inside Node |
| 2.4 | Throttled time | `rate(container_cpu_cfs_throttled_seconds_total[w])` | seconds lost to throttling |
| 2.5 | GC time | `rate(nodejs_gc_duration_seconds_sum[w])` | a small heap collects more |
| 2.6 | Memory vs limit | `container_memory_working_set_bytes`, `kube_pod_container_resource_limits{resource="memory"}` | how close to the OOM |
| 2.7 | V8 heap used | `nodejs_heap_size_used_bytes` | heap vs the rest |
| 2.8 | Restarts, termination reason | `kube_pod_container_status_restarts_total`, `..._last_terminated_reason` | OOMKilled vs Error |
| 3.1 | Ready replicas | `kube_deployment_status_replicas_available{deployment="ingest-api"}` | rollouts and restarts |
| 3.2 | 503s by reason | `sum by (reason) (rate(ep_http_503_total[w]))` | queues filling |
| 4.1 | Restarts outside ingest-api | `increase(kube_pod_container_status_restarts_total{container!="ingest-api"}[w]) > 0` | must stay 0 |
| 4.2 | Canary lost | `increase(ep_canary_lost_total[5m])` | must stay 0 |
| 4.3 | Host CPU busy | `1 - avg(rate(node_cpu_seconds_total{mode="idle"}[w]))` | keep under ~70 % |

Verify in Grafana Explore before the first run:

```promql
max by (pod) (nodejs_eventloop_lag_p99_seconds{namespace="ep-app",pod=~"ingest-api-.*"})
max(kube_pod_container_resource_limits{namespace="ep-app",container="ingest-api",resource="memory"})
```

## 5. Run it

```bash
cd loadtests/k6/stage-7/I8
DRY_RUN=1 ./run.sh                                          # (a) the plan
CELLS="cpu-300m" REPEATS=1 RESULTS_NAME=i8-trial ./run.sh   # (b) trial, ~11 min, never quoted
./run.sh                                                    # (c) the experiment, ~2 h 55 min
make chaos EXP=I8-mem-limit-heap90                          # one run by hand (no settle check, no row)
```

To watch during a run, in another terminal:

```bash
kubectl -n ep-app get pods -l app.kubernetes.io/name=ingest-api -w
make chaos-note TEXT="what I see"
```

Results go to `results/<name>/`:

- `summary.tsv`, one row per run:
  - the cell, the CPU and memory limits seen, and the average CPU a pod (baseline and fault) with its share of the limit;
  - the throttled share (median and max) and throttled time;
  - p50 and p99 (baseline, fault, max), event-loop lag, GC time, the latency-bad ratio;
  - memory (baseline, peak), peak heap, restarts and their termination reasons, minimum ready replicas, peak 503s;
  - when users could see it and for how long per check, MTTR and recovery after the rollback;
  - alerts, k6 counts, the audit, budgets.
- `runs.tsv` (REFUSED_NOT_SETTLED marks a run skipped because the last one hadn't settled), `env.txt` (normal resources, heap setting, HPA range).
- `runs/<testid>.json` with `.k6.json`, `.row.json`, `.out` and `.log` next to it.

## 6. What this script changes on my machine

- **Helm:** each run upgrades the `ingest-api` release in ep-app with `--reuse-values` plus the cell's values: the HPA off, new resources or a pod annotation. Two rolling restarts per run (the upgrade, then `helm rollback` to the revision before), so every run adds 2 Helm revisions to the release history.
- While the HPA is off, ingest-api can't scale beyond 2 pods.
- Revert: `helm rollback ingest-api <revision before>` at 5 min, and on abort, Ctrl-C or error. If a run crashes, run `make chaos-revert-all`, then check `helm -n ep-app history ingest-api`, that the HPA exists, and that the pod has no CPU limit.
- One tenant (`chaos-...`) per run, and the chaos lock during each run.
- No sudo, sysctl or host changes.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-7/I8 - Resource limits.json`](../../../../infra/observability/dashboards/stage-7/I8%20-%20Resource%20limits.json). Import it (Dashboards -> New -> Import) and pick the in-cluster Prometheus as `ds`. Zoom to a run's window from `runs.tsv`.

Read it in this order:

1. Row 1: what did requests feel?
2. Row 2: did the average CPU look fine while the pod was throttled, and did memory end in an OOM kill or a heap crash?
3. Row 3: were pods restarting or queues filling?
4. Row 4: was the run clean?

Compare each cell with the control's two rollouts.
