# I7 Bad deploy

Why this experiment and what I expect: see [notebook/stage-7/experiments/I7/Explanation.md](../../../../notebook/stage-7/experiments/I7/Explanation.md)

## 1. Run the cluster

Everything runs in the local k3d cluster:

```bash
make k8s-up && make k8s-deploy
make k8s-smoke
```

Before a run I check:

- everything in ep-app and ep-data is Ready, and there is no `default/chaos-lock`;
- ingest-api runs a good build. Its image tag must not contain `-bad-`, and `helm -n ep-app history ingest-api --max 1` must say `deployed`;
- the k3d registry is reachable (`docker push` to it works), because the bad images are pushed there;
- Envoy's edge metrics are scraped: `envoy_http_downstream_rq_xx{envoy_http_conn_manager_prefix="edge"}` must return series.

Nothing is CPU-pinned.

## 2. Run configuration

The variable is **the kind of bad build**. These are the five `EP_BAD_MODE` builds of ingest-api from Stage 7 step 7b, each shipped through the real deploy pipeline:

| Mode (`MODES`) | Experiment file | What the build does | Load |
| --- | --- | --- | --- |
| `crashloop` | `chaos/experiments/I7-deploy-bad-crashloop.yaml` | exits at start | 9 min |
| `notready` | `I7-deploy-bad-notready.yaml` | runs, but `/readyz` never passes | 9 min |
| `slow` | `I7-deploy-bad.yaml` (the catalog original) | +80 ms on every `POST /v1/events` | 9 min |
| `errors` | `I7-deploy-bad-errors.yaml` | 5 % of `POST /v1/events` answer 500 | 9 min |
| `leak` | `I7-deploy-bad-leak.yaml` | keeps 2 KiB per event forever | 20 min |

The pipeline is `scripts/k8s/deploy.sh`, started by the `deploy-bad` injector at 60 s. Its phases:

1. A 60 s baseline of the running version.
2. The Helm upgrade (`maxSurge 1`, `maxUnavailable 0`, Helm timeout 300 s). The rollout watcher flags a crashing pod at once, and a pod that isn't ready after 60 s.
3. A smoke test.
4. A 180 s bake, checked every 15 s. It fails on two bad samples in a row: a fast-burn page, canary loss, 5xx above 1 %, p99 above 250 ms, or p99 more than 40 ms above the baseline.
5. On any failure, an automatic `helm rollback` and a second smoke test.

Its record ends up in `.run/chaos/<run>/deploy/deploy.json`.

Each run, done by the chaos runner:

1. A 60 s preflight.
2. A fresh tenant at 300 events/s through Envoy (9 min, or 20 min for the leak, so the leak can reach the memory limit).
3. The bad deploy at 60 s.
4. The recovery wait: the steady state has to hold for 60 s, up to 600 s (leak: 1200 s) x 1.5.
5. The audit.
6. The runner's revert: `helm rollback` to the revision before, if the pipeline hasn't already rolled back.

The steady state:

- ingest 5xx ratio (1 min) <= 0.1 %;
- latency-bad ratio (1 min, requests slower than 50 ms) <= 1 %;
- edge 5xx ratio (1 min) <= 0.1 %;
- sink lag <= 5 000;
- no canary loss.

No alert is expected. The aborts are: ingest errors above 20 % for 60 s, or canary loss.

**Building the images.** At the start, `run.sh` builds the bad images once with `chaos/injectors/deploy-bad.sh build` and pushes them to the k3d registry only, tagged `<good tag>-bad-<mode>`. The experiment files then use `build: false`, so every run deploys at the same moment. Before each run, `run.sh` waits (up to `SETTLE_S`) until ingest-api is back on the good version: Helm `deployed`, the good image tag, every replica updated and available, and no `deploy.sh` still running. Otherwise it marks the run `REFUSED_NOT_SETTLED`.

Matrix: 5 modes x 3 repeats = 15 runs, with the order rotated each repeat. A run takes about 13 min (leak about 24), so the whole thing is about 4 h, plus a few minutes to build the images.

| Env knob | Default | What it does |
| --- | --- | --- |
| `MODES` | `crashloop notready slow errors leak` | which builds |
| `REPEATS` | 3 | runs per mode |
| `BUILD` | 1 | 1 = build and push the bad images first; 0 = reuse them |
| `SETTLE_S` | 300 | max wait for the good version before a run |
| `GAP` | 20 | seconds between runs |
| `CHAOS_PREFLIGHT_S` | 60 | the runner's preflight |
| `RESULTS_NAME` | `i7-<date>` | results folder |
| `EP_KUBE_CONTEXT` | `k3d-eventpulse` | kube context |
| `DRY_RUN` | 0 | 1 = print the plan only |

## 3. Instrumentation needed

Nothing new. These already exist:

- ingest-api: `ep_build_info{service,version}` (which version each pod runs), `http_server_requests_total`, `http_server_request_duration_seconds_bucket`, `http_server_requests_in_flight`.
- Envoy: `envoy_http_downstream_rq_xx`.
- kube-state-metrics: `kube_deployment_status_replicas_available` / `_updated` / `kube_deployment_status_replicas`, `kube_pod_container_status_restarts_total`, `kube_pod_container_status_last_terminated_reason`.
- cAdvisor: `container_memory_working_set_bytes`, `container_spec_memory_limit_bytes`, `container_cpu_usage_seconds_total`.
- SLO recording rules: `slo:sli_error:ratio_rate5m` / `_rate1h`. Prometheus: `ALERTS`.
- node_exporter: `node_cpu_seconds_total`. Canary: `ep_canary_lost_total`.
- The pipeline's `deploy.json`, and k6's summary (`.run/chaos/<run>/k6-load.json`).

Changes for I7 (tooling only):

- **ADDED BY I7** `chaos/experiments/I7-deploy-bad-crashloop.yaml`, `-notready`, `-errors` and `-leak`.
- `I7-deploy-bad.yaml` (slow) is now 9 min at 300 events/s with `build: false`, has the latency-bad and edge checks in the steady state, and records versions, readiness, restarts, OOM kills, memory, p99, 5xx, edge responses and alerts by SLO.

## 4. Grafana panels

| # | Panel | Query ([w] = $__rate_interval) | What it shows |
| --- | --- | --- | --- |
| 1.1 | Edge responses by class | `sum by (envoy_response_code_class) (rate(envoy_http_downstream_rq_xx{envoy_http_conn_manager_prefix="edge"}[w]))` | what clients got |
| 1.2 | Ingest p99 and p50 | `histogram_quantile(0.99 / 0.5, sum by (le) (rate(http_server_request_duration_seconds_bucket{...}[w])))` | the slow build |
| 1.3 | 5xx and latency-bad ratio | server 5xx share and share slower than 50 ms, 1 min | the two SLIs |
| 2.1 | Pods by version | `count by (version) (ep_build_info{service="ingest-api"})` | how long the bad build served |
| 2.2 | Ready / updated replicas | `kube_deployment_status_replicas_available` / `_updated` / total | the rolling update holding the line |
| 2.3 | Restarts and OOM kills | `kube_pod_container_status_restarts_total`, `..._last_terminated_reason{reason="OOMKilled"}` | crashloop and leak |
| 2.4 | Memory vs limit | `container_memory_working_set_bytes` and `container_spec_memory_limit_bytes` | the leak's growth |
| 2.5 | SLO alerts by SLO | `count by (alertname, slo) (ALERTS{alertstate="firing",alertname=~"ErrorBudget.*"})` | did anything page |
| 2.6 | 5xx by code | `sum by (code) (rate(http_server_requests_total{...,code=~"5.."}[w]))` | the errors build |
| 2.7 | Latency and availability burn | `slo:sli_error:ratio_rate5m` / `_rate1h` | how close an alert got |
| 3.1 | ingest-api CPU | `sum by (pod) (rate(container_cpu_usage_seconds_total{container="ingest-api"}[w]))` | GC cost of the leak |
| 3.2 | In flight | `sum by (pod) (http_server_requests_in_flight{service="ingest-api"})` | slow holds requests |
| 4.1 | Restarts outside ingest-api | `increase(kube_pod_container_status_restarts_total{container!="ingest-api"}[w]) > 0` | must stay 0 |
| 4.2 | Canary lost | `increase(ep_canary_lost_total[5m])` | must stay 0 |
| 4.3 | Host CPU busy | `1 - avg(rate(node_cpu_seconds_total{mode="idle"}[w]))` | keep under ~70 % |

Verify in Grafana Explore before the first run:

```promql
count by (version) (ep_build_info{service="ingest-api"})
max(container_spec_memory_limit_bytes{namespace="ep-app",container="ingest-api"})
```

## 5. Run it

```bash
cd loadtests/k6/stage-7/I7
DRY_RUN=1 ./run.sh                                         # (a) the plan
MODES="slow" REPEATS=1 RESULTS_NAME=i7-trial ./run.sh      # (b) trial, ~13 min + one build, never quoted
./run.sh                                                   # (c) the experiment, ~4 h
BUILD=0 MODES="leak" ./run.sh                              # re-run one mode with the images already built
```

To watch during a run, in another terminal:

```bash
kubectl -n ep-app get pods -l app.kubernetes.io/name=ingest-api -w
tail -f .run/chaos/<run>/deploy-bad.log
make chaos-note TEXT="what I see"
```

Results go to `results/<name>/`:

- `summary.tsv`, one row per run:
  - the mode, the pipeline's result, what it detected and when (seconds after the upgrade started), rollback time, total time, upgrade time, bake result;
  - when the bad version first and last served;
  - when users could see it and by which check, and how many seconds each check (errors, latency, edge) was broken;
  - peak ratios and p99, minimum ready replicas, ingest-api restarts, the first OOM kill, peak memory;
  - MTTD, alerts by SLO, MTTR, k6 counts, the audit, budgets.
- `runs.tsv` (REFUSED_NOT_SETTLED marks a run skipped because the last one hadn't settled), `env.txt` (good version, resources, strategy, heap size), `build-<mode>.log`.
- `runs/<testid>.json` with `.k6.json`, `.deploy.json` (the pipeline's record), `.deploy.log`, `.row.json`, `.out` and `.log` next to it.

## 6. What this script changes on my machine

- **Docker:** it builds 5 ingest-api images (`BAD_MODE=<mode> scripts/k8s/images.sh ingest-api`) and pushes them to the **local k3d registry only**, tagged `<good tag>-bad-<mode>`. `images.sh` refuses to push bad builds anywhere else. They take some disk space until removed.
- **Helm:** each run upgrades the `ingest-api` release in ep-app to a bad image (one new Helm revision), then rolls it back. That's either the pipeline's `helm rollback`, or the runner's at the end of the run. Every run adds 2 Helm revisions to the release history.
- Revert: `helm rollback ingest-api <revision before>` on abort, Ctrl-C or error. If a run crashes, run `make chaos-revert-all`, then check `helm -n ep-app history ingest-api` and that the image tag has no `-bad-`.
- The pipeline runs its own light k6 load (5 req/s) during the deploy, next to the experiment's 300 events/s.
- One tenant (`chaos-...`) per run, and the chaos lock during each run.
- No sudo, sysctl or host changes.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-7/I7 - Bad deploy.json`](../../../../infra/observability/dashboards/stage-7/I7%20-%20Bad%20deploy.json). Import it (Dashboards -> New -> Import) and pick the in-cluster Prometheus as `ds`. Zoom to a run's window from `runs.tsv`.

Read it in this order:

1. Row 1: what did users get while the bad build was out?
2. Row 2: which layer stopped it (the rolling update, the bake, an alert, or nothing), and when?
3. Row 3: what did it cost in CPU and in-flight requests?
4. Row 4: was the run clean?
