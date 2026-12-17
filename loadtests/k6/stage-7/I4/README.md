# I4 Network partition

Why this experiment and what I expect: see [notebook/stage-7/experiments/I4/Explanation.md](../../../../notebook/stage-7/experiments/I4/Explanation.md)

## 1. Run the cluster

Everything runs in the local k3d cluster:

```bash
make k8s-up && make k8s-deploy
make k8s-smoke
make chaos-self-test ONLY=net-partition   # the iptables injector works on this cluster (ephemeral debug containers)
```

Before a run I check:

- everything in ep-app and ep-data is Ready;
- there is no `default/chaos-lock`;
- Envoy's metrics are scraped. `envoy_http_downstream_rq_xx{envoy_http_conn_manager_prefix="edge"}` has to return series, because the steady state depends on it.

Nothing is CPU-pinned.

## 2. Run configuration

The variable is **which link is cut, and how**. iptables rules go in the source pods' network namespace, both ways, towards the destination's pods and Service ClusterIPs:

| Cell (`CELLS`) | Experiment file | Source pods | Destination | Mode |
| --- | --- | --- | --- | --- |
| `kafka-drop` | `chaos/experiments/I4-net-partition-kafka.yaml` | ep-app ingest-api (all) | Kafka brokers (`strimzi.io/pool-name=combined`) | DROP: packets vanish, connections hang until a timeout |
| `kafka-reject` | `I4-net-partition-kafka-reject.yaml` | ep-app ingest-api (all) | Kafka brokers | REJECT: refused at once (ICMP error) |
| `processor-pg` | `I4-net-partition-processor-pg.yaml` | ep-app processor | PgBouncer | DROP |
| `rule-engine-pg` | `I4-net-partition-rule-engine-pg.yaml` | ep-app rule-engine | PgBouncer | DROP |

Each run, done by the chaos runner:

1. A 60 s preflight.
2. A fresh tenant at 300 events/s through Envoy for 5 min.
3. The partition from 60 s to 240 s.
4. The recovery wait: the steady state has to hold 60 s, at most 300 s x 1.5. `recover_within` counts from the partition, so it includes the 3 min cut.
5. The audit.

The steady state is:

- **edge** 5xx ratio (1 min) <= 0.1 %. This is measured at Envoy, not in ingest-api: when ingest-api goes unready, Envoy answers the 503s itself.
- The cell's consumer lag: sink-clickhouse <= 5000, processor <= 5000, or rule-engine <= 1000.
- No canary loss.

The aborts are: the canary loses an event, or ingest-api memory goes above 90 % of its limit. The consumer cells also abort if ingest errors stay above 5 % for 60 s. The Kafka cells expect ErrorBudgetFastBurn; the consumer cells expect no alert.

Matrix: 4 cells x 3 repeats = 12 runs, with the order rotated each repeat. A run takes about 9.5 min, so the whole thing is about 2 h.

| Env knob | Default | What it does |
| --- | --- | --- |
| `CELLS` | `kafka-drop kafka-reject processor-pg rule-engine-pg` | which cells |
| `REPEATS` | 3 | runs per cell |
| `GAP` | 20 | seconds between runs |
| `CHAOS_PREFLIGHT_S` | 60 | the runner's preflight (its default is 120) |
| `RESULTS_NAME` | `i4-<date>` | results folder |
| `EP_KUBE_CONTEXT` | `k3d-eventpulse` | kube context |
| `DRY_RUN` | 0 | 1 = print the plan only |

## 3. Instrumentation needed

Nothing new in the services. These already exist:

- Envoy (edge): `envoy_http_downstream_rq_xx{envoy_http_conn_manager_prefix="edge",envoy_response_code_class}`, `envoy_cluster_upstream_rq_retry`.
- ingest-api (prom-client): `http_server_requests_total`, `http_server_request_duration_seconds_bucket`, `http_server_requests_in_flight`, `ep_http_503_total{reason}`, `ep_kafka_send_errors_total{type}`.
- processor: `ep_processor_checkpoints_total{outcome}`. All consumers: `ep_consumer_batch_duration_seconds`, `ep_consumer_rebalances_total`.
- kafka-exporter: `kafka_consumergroup_lag`. Canary: `ep_canary_lost_total`.
- kube-state-metrics: `kube_deployment_status_replicas_available`, `kube_pod_container_status_restarts_total`.
- cAdvisor: `container_memory_working_set_bytes`, `container_spec_memory_limit_bytes`, `container_cpu_usage_seconds_total`. node_exporter: `node_cpu_seconds_total`. Prometheus: `ALERTS`.
- k6: its summary is kept by the runner in `.run/chaos/<run>/k6-load.json`.

Changes for I4 (tooling only):

- **ADDED BY I4** `chaos/experiments/I4-net-partition-kafka-reject.yaml`, `I4-net-partition-processor-pg.yaml` and `I4-net-partition-rule-engine-pg.yaml`.
- `I4-net-partition-kafka.yaml` is now 300 events/s for 5 min with the cut at 60 s. Its steady state uses the edge error ratio, `recover_within` is 300 s, and it records edge responses by class, 503s by reason, send errors, ingest memory, checkpoints, batch p99, replicas and rebalances.

## 4. Grafana panels

| # | Panel | Query ([w] = $__rate_interval) | What it shows |
| --- | --- | --- | --- |
| 1.1 | Edge responses by class | `sum by (envoy_response_code_class) (rate(envoy_http_downstream_rq_xx{envoy_http_conn_manager_prefix="edge"}[w]))` | what clients get |
| 1.2 | Edge vs ingest error ratio | edge 5xx / edge total, and ingest 5xx / ingest non-4xx | the blind spot of the server-side SLI |
| 1.3 | Ingest p99 | `histogram_quantile(0.99, sum by (le) (rate(http_server_request_duration_seconds_bucket{service="ingest-api",route="/v1/events"}[w])))` | hanging (DROP) vs fast (REJECT) failures |
| 2.1 | ingest-api ready replicas | `sum(kube_deployment_status_replicas_available{deployment="ingest-api"})` | readiness reacting to the Kafka check |
| 2.2 | 503s and send errors | `sum by (reason) (rate(ep_http_503_total[w]))`, `sum by (type) (rate(ep_kafka_send_errors_total[w]))` | which policy answered |
| 2.3 | ingest-api memory | `sum by (pod) (container_memory_working_set_bytes{container="ingest-api"})` | bounded? |
| 2.4 | Processor checkpoints | `sum by (outcome) (rate(ep_processor_checkpoints_total[w]))` | errors while it keeps consuming |
| 2.5 | Consumer batch p99 | `histogram_quantile(0.99, sum by (le, service) (rate(ep_consumer_batch_duration_seconds_bucket[w])))` | rule-engine blocked on Postgres |
| 2.6 | Consumer lag | `sum by (consumergroup) (kafka_consumergroup_lag)` | backlog and its drain |
| 2.7 | Alerts firing | `count by (alertname) (ALERTS{alertstate="firing",alertname!="Watchdog"})` | expected vs missing pages |
| 2.8 | In flight | `sum by (service) (http_server_requests_in_flight{service="ingest-api"})` | requests waiting on timeouts |
| 3.1 | CPU by namespace | `sum by (namespace) (rate(container_cpu_usage_seconds_total{...}[w]))` | reconnect loops |
| 3.2 | Envoy retries | `sum by (envoy_cluster_name) (rate(envoy_cluster_upstream_rq_retry[w]))` | edge retrying ingest |
| 4.1 | Container restarts | `increase(kube_pod_container_status_restarts_total{namespace=~"ep-.*"}[w]) > 0` | probes reacting |
| 4.2 | Canary lost | `increase(ep_canary_lost_total[5m])` | must stay 0 |
| 4.3 | Host CPU busy | `1 - avg(rate(node_cpu_seconds_total{mode="idle"}[w]))` | keep under ~70 % |

Verify in Grafana Explore before the first run:

```promql
sum by (envoy_response_code_class) (rate(envoy_http_downstream_rq_xx{envoy_http_conn_manager_prefix="edge"}[1m]))
count by (outcome) (ep_processor_checkpoints_total)
```

## 5. Run it

```bash
cd loadtests/k6/stage-7/I4
DRY_RUN=1 ./run.sh                                            # (a) the plan
CELLS="kafka-drop" REPEATS=1 RESULTS_NAME=i4-trial ./run.sh   # (b) trial, ~9 min, never quoted
./run.sh                                                      # (c) the experiment, ~2 h
make chaos EXP=I4-net-partition-rule-engine-pg                # one run by hand (no summary row)
```

To watch during a run, in another terminal:

```bash
kubectl -n ep-app get pods -l app.kubernetes.io/name=ingest-api -w   # READY 0/1 during a Kafka partition
make chaos-note TEXT="what I see"
```

Results go to `results/<name>/`:

- `summary.tsv`, one row per run:
  - verdict, MTTD and the alert that fired, MTTR, and the recovery time after the heal (MTTR - 180 s);
  - the first sample with edge 503s, and the fault-window medians of edge 5xx/s and 2xx/s;
  - the minimum number of ready ingest replicas, and ingest memory (baseline and peak);
  - peak 503/s, send errors and in-flight;
  - processor checkpoint errors and ok per second, and the rule-engine batch p99;
  - restarts, peak lag and the peak edge error ratio;
  - alerts, k6 counts, the audit (lost, duplicates) and the budget used.
- `runs.tsv`, `env.txt`.
- `runs/<testid>.json` (the runner's full record) with `.k6.json`, `.row.json`, `.out` and `.log` next to it.

## 6. What this script changes on my machine

- It adds **iptables rules** (`OUTPUT -d <ip> -j DROP|REJECT` and `INPUT -s <ip> -j ...` for each destination IP) inside the network namespace of the source pods, through an ephemeral debug container (`--profile=netadmin`). Only the pods change, never the host.
- Revert: the same rules are deleted (`iptables -D ...`) when the 3 min are over, and on abort, Ctrl-C or error. The debug container also deletes them itself at its deadline (the run's length + 5 min). If a run crashes: `make chaos-revert-all`.
- Ephemeral containers stay listed on the pods until the pods are replaced.
- One tenant (`chaos-...`) per run. The chaos lock during each run.
- No sudo, sysctl or host iptables.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-7/I4 - Network partition.json`](../../../../infra/observability/dashboards/stage-7/I4%20-%20Network%20partition.json). Import it (Dashboards -> New -> Import) and pick the in-cluster Prometheus as `ds`. Zoom to a run's window from `runs.tsv`.

Read it in this order:

1. Row 1: what did clients get, how fast, and did the server-side SLI see it?
2. Row 2: which failure policy acted (readiness, breaker, checkpoint retry, blocked batch), and did memory and lag stay bounded?
3. Row 3: any cost in CPU?
4. Row 4: was the run clean?
