# I2 Kill and drain nodes

Why this experiment and what I expect: see [notebook/stage-7/experiments/I2/Explanation.md](../../../../notebook/stage-7/experiments/I2/Explanation.md)

## 1. Run the cluster

Everything runs in the local k3d cluster: 1 server and 2 agents, one per zone (z1, z2, z3), as set in `deploy/k3d/cluster.yaml`.

```bash
make k8s-up && make k8s-deploy
make k8s-smoke
make chaos-self-test NODES=1   # the node injectors work on this cluster (once per cluster)
```

Before a run I check:

- every pod in ep-app and ep-data is Running and Ready;
- `kubectl get nodes` shows all three nodes Ready and none `SchedulingDisabled`;
- there is no `default/chaos-lock`;
- `docker ps` lists `k3d-eventpulse-agent-0` and `-1` (the stop variant runs `docker stop` on one of them, without sudo).

Nothing is CPU-pinned. The three k3d nodes are containers on the same laptop, so "a node" here is a failure domain for scheduling, not separate hardware.

## 2. Run configuration

The variable is **how the node is lost**:

| Variant | Experiment file | Fault (at 2 min, for 6 min) | Revert |
| --- | --- | --- | --- |
| `drain` | `chaos/experiments/I2-node-drain.yaml` | `kubectl drain <node> --ignore-daemonsets --delete-emptydir-data --timeout=300s`: cordon, then evict every pod through the Eviction API (PDBs respected) | `kubectl uncordon` |
| `stop` | `chaos/experiments/I2-node-stop.yaml` | `docker stop <node>`: the node container dies with everything on it (a hard node loss / spot interruption) | `docker start` |

The node is **one agent node that runs a Kafka broker** (`NODE=auto`: the first such agent by name). The template's `of:` could pick the server node, which the injectors refuse. So `run.sh` writes a copy of the file with `node: <name>` into `results/<name>/specs/` and runs it with `chaos run <id> --file`. Before each run, `results/<name>/placement/<testid>.txt` records which ep-app / ep-data pods are on that node.

Each run, done by the chaos runner:

1. A 120 s preflight.
2. A fresh tenant at 300 events/s through Envoy for 12 min.
3. The fault at 2 min, reverted at 8 min.
4. The recovery wait: the steady state has to hold for 60 s, at most `recover_within` 600 s x 1.5. `recover_within` counts from the injection, so it includes the 6 min the node is gone.
5. The audit: every 202 of the run's tenant must be in ClickHouse.

The steady state is: 1 min ingest error ratio <= 0.1 %, sink-clickhouse and processor lag each <= 5000, and no canary loss.

Matrix: 2 variants x 3 repeats = 6 runs, with drain and stop alternating (the order rotates each repeat). A run takes about 17 min, so the whole thing is about 1 h 50 min.

| Env knob | Default | What it does |
| --- | --- | --- |
| `VARIANTS` | `drain stop` | which variants |
| `REPEATS` | 3 | runs per variant |
| `NODE` | `auto` | the agent node to hit |
| `GAP` | 60 | seconds between runs; `run.sh` also waits (up to 5 min) until the node is Ready and schedulable |
| `RESULTS_NAME` | `i2-<date>` | results folder |
| `EP_KUBE_CONTEXT` | `k3d-eventpulse` | kube context (must be in `CHAOS_CONTEXTS`) |
| `DRY_RUN` | 0 | 1 = print the plan only |

## 3. Instrumentation needed

Nothing new in the services. Everything below already exists (from the code and the Stage 7 rules):

- ingest-api (prom-client): `http_server_requests_total`, `http_server_request_duration_seconds_bucket`.
- Canary: `ep_canary_lost_total`.
- kafka-exporter: `kafka_consumergroup_lag`, `kafka_brokers`, `kafka_topic_partition_under_replicated_partition`.
- kube-state-metrics: `kube_node_status_condition`, `kube_node_spec_unschedulable`, `kube_pod_status_phase`, `kube_pod_status_ready`, `kube_deployment_status_replicas_available`, `kube_pod_container_status_restarts_total`.
- cAdvisor: `container_memory_working_set_bytes`. node_exporter: `node_cpu_seconds_total`.
- Prometheus: `ALERTS`.
- k6: its summary is kept by the chaos runner in `.run/chaos/<run>/k6-load.json` (not pushed to Prometheus).

Changes for I2 (tooling only):

- **ADDED BY I2** `chaos/experiments/I2-node-stop.yaml`, the hard-stop variant.
- `chaos/experiments/I2-node-drain.yaml` is now 12 min long with a 6 min fault. It uses the 1 min error ratio, `recover_within` 600 s, and records `node_ready`, `pending_pods`, `under_replicated`, `kafka_brokers`, `ingest_5xx` and `ready_by_pod`.
- It reuses `chaos run <id> --file` (added by I1) and `analyze.py jsonrow`.

## 4. Grafana panels

| # | Panel | Query ([w] = $__rate_interval) | What it shows |
| --- | --- | --- | --- |
| 1.1 | Ingest error ratio | `sum(rate(http_server_requests_total{...,code=~"5.."}[w])) / sum(rate(...{code!~"4.."}[w]))` | server-side 5xx share |
| 1.2 | Responses by code | `sum by (code) (rate(http_server_requests_total{...}[w]))` | 202 vs errors, stacked |
| 1.3 | Ingest p99 | `histogram_quantile(0.99, sum by (le) (rate(http_server_request_duration_seconds_bucket{service="ingest-api"}[w])))` | Kafka leader moves as latency |
| 2.1 | Node Ready | `sum by (node) (kube_node_status_condition{condition="Ready",status="true"})` | when the stopped node is seen as dead |
| 2.2 | Cordoned nodes | `sum by (node) (kube_node_spec_unschedulable)` | the drain window |
| 2.3 | Pending pods | `sum by (namespace) (kube_pod_status_phase{phase="Pending",namespace=~"ep-app\|ep-data"})` | pods that could not reschedule |
| 2.4 | Ready pods (ep-app) | `sum by (deployment) (kube_deployment_status_replicas_available{namespace="ep-app"})` | availability per workload |
| 2.5 | Ready pods (ep-data) | `sum by (pod) (kube_pod_status_ready{namespace="ep-data",condition="true"})` | stateful pods on the node |
| 2.6 | Brokers / under-replicated | `max(kafka_brokers)`, `sum(kafka_topic_partition_under_replicated_partition)` | Kafka's view of the loss |
| 2.7 | Consumer lag | `sum by (consumergroup) (kafka_consumergroup_lag)` | consumers or ClickHouse stalled |
| 2.8 | Alerts firing | `count by (alertname) (ALERTS{alertstate="firing",alertname!="Watchdog"})` | any page = refuted |
| 3.1 | CPU by node | `1 - avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[w]))` | load on the surviving nodes |
| 3.2 | Memory by namespace | `sum by (namespace) (container_memory_working_set_bytes{...})` | working set |
| 4.1 | Container restarts | `increase(kube_pod_container_status_restarts_total{namespace=~"ep-.*"}[w]) > 0` | second faults |
| 4.2 | Canary lost | `increase(ep_canary_lost_total[5m])` | must stay 0 |
| 4.3 | Host CPU busy | `1 - avg(rate(node_cpu_seconds_total{mode="idle"}[w]))` | keep under ~70 % |

Verify in Grafana Explore before the first run:

```promql
kube_node_status_condition{condition="Ready",status="true"}
count(kafka_topic_partition_under_replicated_partition)
```

## 5. Run it

```bash
cd loadtests/k6/stage-7/I2
DRY_RUN=1 ./run.sh                                         # (a) the plan
VARIANTS="drain" REPEATS=1 RESULTS_NAME=i2-trial ./run.sh  # (b) trial, ~17 min, never quoted
./run.sh                                                   # (c) the experiment, ~1 h 50 min
NODE=k3d-eventpulse-agent-1 RESULTS_NAME=i2-agent1 ./run.sh   # (d) the other agent, if placement matters
make chaos EXP=I2-node-drain                               # one run by hand (uses the template's of:, may hit the server and be refused)
```

To watch during a run, in another terminal:

```bash
kubectl get nodes -w
kubectl get pods -n ep-data -o wide -w
make chaos-note TEXT="what I see"     # HUMAN=1 if I had to act
```

Results go to `results/<name>/`:

- `summary.tsv`, one row per run: verdict, MTTR, node NotReady / back times, max Pending pods and when they cleared, under-replicated partitions, minimum brokers, error window, peak lag and p99, k6 counts, audit.
- `runs.tsv`, `env.txt`, `specs/`.
- `placement/<testid>.txt`: the pods on the node before the fault.
- `runs/<testid>.json` (the runner's full record) with `.k6.json`, `.row.json`, `.out` and `.log` next to it.

## 6. What this script changes on my machine

- **drain**: cordons one agent node and evicts its pods (`kubectl drain`). The runner uncordons it after 6 min, and on abort, Ctrl-C or error. If a run crashes: `make chaos-revert-all` (it uncordons nodes annotated `chaos.eventpulse/run`).
- **stop**: `docker stop k3d-eventpulse-agent-N`. The runner runs `docker start` after 6 min, or on abort or Ctrl-C. If the runner was killed: `docker start k3d-eventpulse-agent-N`.
- Pods move between nodes. After a drain, evicted stateless pods stay on the other nodes: the scheduler does not move them back.
- One tenant (`chaos-...`) per run, created through the admin API.
- The chaos lock (`default/chaos-lock`) during each run.
- No sudo, sysctl or tc.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-7/I2 - Kill and drain nodes.json`](../../../../infra/observability/dashboards/stage-7/I2%20-%20Kill%20and%20drain%20nodes.json). Import it (Dashboards -> New -> Import) and pick the in-cluster Prometheus as `ds`. Zoom to a run's window from `runs.tsv`, with the run's `placement/` file open next to it.

Read it in this order:

1. Row 1: did ingest return errors?
2. Row 2: when did the node die or get cordoned, what was stuck Pending, and what Kafka saw?
3. Row 3: were the surviving nodes short of CPU or memory?
4. Row 4: was the run clean?
