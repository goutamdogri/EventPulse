# I1 Kill pods under load

Why this experiment and what I expect: see [notebook/stage-7/experiments/I1/Explanation.md](../../../../notebook/stage-7/experiments/I1/Explanation.md)

## 1. Run the cluster

There is no server to start by hand: everything runs in the local k3d cluster.

```bash
make k8s-up          # k3d cluster "eventpulse" (context k3d-eventpulse)
make k8s-deploy      # the whole platform (ep-app, ep-data, ep-observability)
make k8s-smoke       # one event through ingest, Kafka, ClickHouse, query API
make chaos-self-test # the chaos framework works on this cluster (once per cluster)
```

How I check it is ready before a run:

- `kubectl get pods -n ep-app` and `-n ep-data`: everything Running and Ready.
- Prometheus answers on `http://localhost:19090/-/ready` and Alertmanager on `:19093` (the chaos runner port-forwards them itself if they don't).
- No chaos lock: `kubectl -n default get configmap chaos-lock` should say NotFound.

Nothing is CPU-pinned. The k3d nodes, k6 (started by the chaos runner on the host) and my desktop share the 12 cores, which is why the dashboard has a host CPU validity panel.

## 2. Run configuration

The variable is **which component loses a pod**. Everything else stays the same for every run, and the chaos runner does each run:

| Phase | What happens |
| --- | --- |
| preflight | the steady state (below) has to hold for 120 s in a row, otherwise the run doesn't start |
| load | a fresh tenant gets 300 events/s through the edge (Envoy), k6 `ingest-stages.js`, for 5 min plus the recovery |
| kill | at 90 s one pod of the component is deleted, by force (SIGKILL, no grace period) |
| recovery | the runner waits until the steady state holds for 60 s, at most `recover_within` x 1.5 |
| audit | every 202 of the run's tenant must be in ClickHouse (`events_raw`), duplicates counted |

Steady state (the same in every file): 1 min ingest error ratio <= 0.1 %, the component's consumer-group lag under a limit, `ep_canary_lost_total` not increasing.

| Component (`COMPONENTS` name) | Experiment file | Pod killed | Replicas (local) | Lag checked | recover_within |
| --- | --- | --- | --- | --- | --- |
| `ingest-api` | `chaos/experiments/I1-pod-kill.yaml` | ep-app `app.kubernetes.io/name=ingest-api` | 2 (HPA min 2) | sink-clickhouse <= 5000 | 120 s |
| `sink-raw` | `I1-pod-kill-sink-raw.yaml` | ep-app `sink-clickhouse-raw` | 1 (KEDA) | sink-clickhouse <= 5000 | 120 s |
| `processor` | `I1-pod-kill-processor.yaml` | ep-app `processor` | 1 (KEDA) | processor <= 5000 | 180 s |
| `rule-engine` | `I1-pod-kill-rule-engine.yaml` | ep-app `rule-engine` | 1 (KEDA) | rule-engine <= 1000 | 120 s |
| `notifier` | `I1-pod-kill-notifier.yaml` | ep-app `notifier` | 1 (KEDA) | notifier <= 300 | 120 s |
| `kafka` | `I1-pod-kill-kafka.yaml` | ep-data `strimzi.io/pool-name=combined` (one of 3) | 3 | sink-clickhouse <= 5000 | 180 s |
| `redis` | `I1-pod-kill-redis.yaml` | ep-data, the **current** Redis primary | 2 + 3 Sentinels | sink-clickhouse <= 5000 | 120 s |
| `postgres` | `I1-pod-kill-postgres.yaml` | ep-data, the **current** core Postgres primary | 2 (manual failover) | sink-clickhouse <= 5000 | 180 s |

Before each Redis or Postgres run, `run.sh` looks up who is primary right now (Sentinel's `get-master-addr-by-name ep-main`, and the directory's `core_primary` marker). It writes a copy of the experiment file aimed at that pod into `results/<name>/specs/` and runs it with `chaos run <id> --file <copy>`. I need this because after a Redis failover the primary is the other pod.

Matrix: 8 components x 3 repeats = 24 runs. The order rotates each repeat, so no component always comes first after a quiet cluster. A run takes about 9.5 min (120 s preflight + 300 s load + about 90 s recovery + audit drain), so the whole thing is about 4 h.

| Env knob | Default | What it does |
| --- | --- | --- |
| `COMPONENTS` | all 8 above | which components, in this order for repeat 1 |
| `REPEATS` | 3 | runs per component |
| `KILL_MODE` | `force` | `force` = SIGKILL (a crash); `graceful` = SIGTERM and the pod's grace period |
| `GAP` | 30 | seconds between runs (the next preflight waits for a steady state anyway) |
| `RESULTS_NAME` | `i1-<date>` | results folder name |
| `EP_KUBE_CONTEXT` | `k3d-eventpulse` | kube context; the runner refuses anything not in `CHAOS_CONTEXTS` |
| `CHAOS_PREFLIGHT_S` | 120 | (chaos runner) how long the steady state must hold before a run |
| `DRY_RUN` | 0 | 1 = print the plan only |

## 3. Instrumentation needed

Nothing new in the services. All of these already exist (from the code and the Stage 7 rules; the stack was not up when I wrote this, so check them with the verify queries below).

- Server metrics (prom-client, ingest-api): `http_server_requests_total{service,route,method,code}`, `http_server_request_duration_seconds_bucket`.
- Consumer metrics (`packages/kafka-config/src/instrument.ts`): `ep_consumer_rebalances_total{group,reason}`.
- admin-api: `ep_pg_heartbeat_writes_total{result}` (heartbeat writes to the core primary).
- Canary (`tools/canary`): `ep_canary_lost_total`.
- kafka-exporter: `kafka_consumergroup_lag`, `kafka_brokers`.
- kube-state-metrics: `kube_deployment_status_replicas_available`, `kube_pod_status_ready`, `kube_statefulset_status_replicas_ready`, `kube_pod_container_status_restarts_total`.
- cAdvisor: `container_cpu_usage_seconds_total`, `container_memory_working_set_bytes`. node_exporter: `node_cpu_seconds_total`.
- Prometheus: `ALERTS`.
- k6: not pushed to Prometheus here. The chaos runner starts k6 itself and keeps its summary (`by_status`, latency, dropped iterations) in `.run/chaos/<run>/k6-load.json`, and `run.sh` copies it.

Code changes for I1 (tooling only):

- **ADDED BY I1** `chaos/runner/cli.ts`: `chaos run <id> --file <path>` (and `make chaos ... FILE=`) runs an experiment from another file with the same checks; the file's id must match.
- **ADDED BY I1** seven variant experiment files `chaos/experiments/I1-pod-kill-*.yaml`. `I1-pod-kill.yaml` is now 5 min with the kill at 90 s, and it uses the 1 min error ratio in its steady state. All of them add `ingest_5xx`, `data_ready` and `ready_by_pod` to their `record:` list.
- **ADDED BY I1** `loadtests/k6/analyze.py`: the `jsonrow` mode (one JSON object -> one summary.tsv row), brought over from the stage-6 branch.

## 4. Grafana panels

| # | Panel | Query ([w] = $__rate_interval) | What it shows |
| --- | --- | --- | --- |
| 1.1 | Ingest error ratio | `sum(rate(http_server_requests_total{service="ingest-api",route="/v1/events",method="POST",code=~"5.."}[w])) / sum(rate(...{code!~"4.."}[w]))` | server-side 5xx share |
| 1.2 | Ingest responses by code | `sum by (code) (rate(http_server_requests_total{...}[w]))` | 202 vs 503 vs 500, stacked |
| 1.3 | Ingest p99 | `histogram_quantile(0.99, sum by (le) (rate(http_server_request_duration_seconds_bucket{service="ingest-api"}[w])))` | latency spike during failover |
| 2.1 | Ready pods (ep-app) | `sum by (deployment) (kube_deployment_status_replicas_available{namespace="ep-app"})` | the gap until the replacement is Ready |
| 2.2 | Ready pods (ep-data) | `sum by (pod) (kube_pod_status_ready{namespace="ep-data",condition="true"})` | brokers, Redis, Postgres pods |
| 2.3 | Consumer lag | `sum by (consumergroup) (kafka_consumergroup_lag)` | climb and drain of the killed consumer's group |
| 2.4 | Rebalances | `sum by (group, reason) (increase(ep_consumer_rebalances_total[w]))` | rebalances caused by the kill |
| 2.5 | Kafka brokers | `max(kafka_brokers)` | 3 -> 2 -> 3 for a broker kill |
| 2.6 | Postgres core heartbeat | `sum by (result) (rate(ep_pg_heartbeat_writes_total[w]))` | gap in writes to the core primary |
| 2.7 | Alerts firing | `count by (alertname) (ALERTS{alertstate="firing",alertname!="Watchdog"})` | any page = refuted |
| 3.1 | CPU by namespace | `sum by (namespace) (rate(container_cpu_usage_seconds_total{namespace=~"ep-.*",container!=""}[w]))` | cores used |
| 3.2 | Memory by namespace | `sum by (namespace) (container_memory_working_set_bytes{...})` | working set |
| 4.1 | Container restarts | `increase(kube_pod_container_status_restarts_total{namespace=~"ep-.*"}[w]) > 0` | a second fault in the run |
| 4.2 | Canary lost | `increase(ep_canary_lost_total[5m])` | must stay 0 |
| 4.3 | Host CPU busy | `1 - avg(rate(node_cpu_seconds_total{mode="idle"}[w]))` | keep under ~70 % |

Verify in Grafana Explore before the first run (each should return series):

```promql
count by (code) (http_server_requests_total{service="ingest-api"})
count by (consumergroup) (kafka_consumergroup_lag)
```

## 5. Run it

```bash
cd loadtests/k6/stage-7/I1
DRY_RUN=1 ./run.sh                                               # (a) the plan, touches nothing
COMPONENTS="ingest-api" REPEATS=1 RESULTS_NAME=i1-trial ./run.sh  # (b) trial, ~10 min, never quoted
./run.sh                                                         # (c) the experiment, ~4 h
make chaos EXP=I1-pod-kill-processor                             # (d) one run by hand (no summary row)
KILL_MODE=graceful RESULTS_NAME=i1-graceful ./run.sh              # (e) optional: SIGTERM instead of SIGKILL
```

To watch during a run, in another terminal:

```bash
kubectl get pods -n ep-app -w
tail -f loadtests/k6/stage-7/I1/results/<name>/runs/<testid>.log
make chaos-note TEXT="what I see"            # add HUMAN=1 if I had to step in
```

Results go to `results/<name>/`:

- `summary.tsv`: one row per run with verdict, MTTR, pods-ready time, error window, peak lag and p99, k6 status counts, and the audit (accepted, stored, lost, duplicates).
- `runs.tsv`: start and end epochs, so I can zoom Grafana to each run.
- `env.txt`.
- `specs/`: the experiment copy each run used.
- `runs/<testid>.json`: the runner's full record. Next to it are `.k6.json`, `.row.json`, `.out` and `.log`.

The runner also keeps its own copy in `chaos/results/<id>/` and regenerates `docs/chaos-report.md`.

## 6. What this script changes on my machine

- It **deletes one pod per run** in ep-app or ep-data (`kubectl delete pod --force --grace-period=0`). There is nothing to restore: the Deployment, StatefulSet or Strimzi brings it back.
- A Redis kill makes Sentinel promote the replica. The old primary comes back as a replica, so the primary stays moved after the run. `run.sh` reads the current primary before every Redis run.
- Postgres failover is manual, so the killed core primary restarts in place and is still primary afterwards. Nothing is fenced.
- Each run creates a tenant (`chaos-...`) with an API key through the admin API. Its events stay in ClickHouse.
- It holds the chaos lock (`default/chaos-lock` ConfigMap) during each run. If a run crashes: `make chaos-revert-all`.
- No sudo, sysctl or tc.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-7/I1 - Kill pods under load.json`](../../../../infra/observability/dashboards/stage-7/I1%20-%20Kill%20pods%20under%20load.json). Import it in Grafana (Dashboards -> New -> Import) and pick the in-cluster Prometheus as `ds`. Then zoom to one run's window from `runs.tsv`.

Read it in this order:

1. Row 1: did ingest return errors, and for how long?
2. Row 2: how long until the pods were Ready, the lag drained and failover finished?
3. Row 3: was the cluster short of CPU or memory while it recovered?
4. Row 4: was the run clean (no extra restarts, no canary loss, host CPU under 70 %)?
