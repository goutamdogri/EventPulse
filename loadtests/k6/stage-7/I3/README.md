# I3 Network latency and loss

Why this experiment and what I expect: see [notebook/stage-7/experiments/I3/Explanation.md](../../../../notebook/stage-7/experiments/I3/Explanation.md)

## 1. Run the cluster

Everything runs in the local k3d cluster:

```bash
make k8s-up && make k8s-deploy
make k8s-smoke
make chaos-self-test ONLY=net-delay,net-loss   # the tc injectors work on this cluster (ephemeral debug containers)
```

Before a run I check:

- everything in ep-app and ep-data is Ready;
- there is no `default/chaos-lock`;
- ingest-api has its 2 replicas: both get the fault, so all ingest traffic is affected.

Nothing is CPU-pinned (k3d nodes, k6 and the desktop share the laptop).

## 2. Run configuration

The variables are **which dependency link** and **which network fault**. The fault is tc netem inside the source pods' network namespace, only towards the destination's pods and Service ClusterIPs. netem acts on egress, so it delays the requests the source sends, not the replies.

| Link (`LINKS`) | Source pods | Destination | Why this link |
| --- | --- | --- | --- |
| `kafka` | ep-app ingest-api (2) | ep-data `strimzi.io/pool-name=combined` | every produce (acks=all, one batch in flight per pod) |
| `redis` | ep-app ingest-api (2) | ep-data `eventpulse.io/group=redis-main` (primary and replica) | idempotency keys; 50 ms command timeout, fail-open |
| `postgres` | ep-app rule-engine (up to 2) | ep-data `app.kubernetes.io/name=pgbouncer` | rules, alerts, transitions, offsets per batch (ingest only reads Postgres for API keys behind a 30 s cache) |

| Fault (`FAULTS`) | netem |
| --- | --- |
| `delay50` | `delay 50ms 5ms` |
| `delay200` | `delay 200ms 20ms` |
| `loss1` | `loss 1%` |

The 9 files are `chaos/experiments/I3-net-delay-<link>.yaml` (200 ms, the catalog's original id), `I3-net-delay50-<link>.yaml` and `I3-net-loss-<link>.yaml`.

Each run, done by the chaos runner:

1. A 60 s preflight.
2. A fresh tenant at 300 events/s through Envoy for 5 min.
3. The fault from 60 s to 240 s.
4. The recovery wait: the steady state has to hold 60 s, at most 300 s x 1.5. `recover_within` counts from the injection, so it includes the 3 min fault.
5. The audit.

The steady state is: 1 min ingest error ratio <= 0.1 %, the link's consumer lag (sink-clickhouse <= 5000, or rule-engine <= 1000 for the Postgres link), and no canary loss. The error budget used is recorded for both ingest-availability and ingest-latency.

Matrix: 9 cells x 3 repeats = 27 runs, with the order rotated each repeat. A run takes about 9 min, so the whole thing is about 4 h 10 min.

| Env knob | Default | What it does |
| --- | --- | --- |
| `LINKS` | `kafka redis postgres` | which links |
| `FAULTS` | `delay50 delay200 loss1` | which faults |
| `REPEATS` | 3 | runs per cell |
| `GAP` | 20 | seconds between runs |
| `CHAOS_PREFLIGHT_S` | 60 | the runner's preflight (its own default is 120) |
| `RESULTS_NAME` | `i3-<date>` | results folder |
| `EP_KUBE_CONTEXT` | `k3d-eventpulse` | kube context |
| `DRY_RUN` | 0 | 1 = print the plan only |

## 3. Instrumentation needed

Nothing new in the services. These already exist:

- ingest-api (prom-client): `http_server_requests_total`, `http_server_request_duration_seconds_bucket` / `_count`, `http_server_requests_in_flight`.
- ingest-api Kafka path (`services/ingest-api/src/observability/kafka-metrics.ts`): `ep_kafka_send_seconds`, `ep_batcher_queue_wait_seconds`, `ep_batcher_rejected_total{reason}`, `ep_http_503_total{reason}`.
- ingest-api idempotency: `ep_idem_requests_total{result}` (`fail_open` among the results), `ep_idem_redis_errors_total{op}`.
- `packages/redis`: `ep_redis_command_duration_seconds`.
- `packages/metrics`: `ep_consumer_batch_duration_seconds{service,topic}`.
- kafka-exporter: `kafka_consumergroup_lag`. Canary: `ep_canary_lost_total`.
- cAdvisor: `container_cpu_usage_seconds_total`, `container_memory_working_set_bytes`. node_exporter: `node_cpu_seconds_total`. Prometheus: `ALERTS`.
- k6: its summary is kept by the runner in `.run/chaos/<run>/k6-load.json`.

Changes for I3 (tooling only):

- **ADDED BY I3** eight files `chaos/experiments/I3-net-{delay50,loss}-{kafka,redis,postgres}.yaml` and `I3-net-delay-{redis,postgres}.yaml`.
- `I3-net-delay-kafka.yaml` now has a 3 min fault at 60 s of 5 min, the 1 min error ratio, `expect.alerts: []` and `recover_within` 300 s. It also records the Kafka send p99, idempotency outcomes, Redis errors, 503s and rejections by reason, consumer batch p99 and 5xx.

## 4. Grafana panels

| # | Panel | Query ([w] = $__rate_interval) | What it shows |
| --- | --- | --- | --- |
| 1.1 | Ingest p50 / p99 | `histogram_quantile(0.5\|0.99, sum by (le) (rate(http_server_request_duration_seconds_bucket{service="ingest-api",route="/v1/events"}[w])))` | the latency the client sees |
| 1.2 | Ingest error ratio | `sum(rate(...{code=~"5.."}[w])) / sum(rate(...{code!~"4.."}[w]))` | slowness turned into errors? |
| 1.3 | Latency SLI | `sum(rate(..._bucket{le="0.05"}[w])) / sum(rate(..._count[w]))` | share under the 50 ms SLO threshold |
| 2.1 | Kafka send p99 | `histogram_quantile(0.99, sum by (le) (rate(ep_kafka_send_seconds_bucket[w])))` | the delay on the produce path |
| 2.2 | Batcher queue wait p99 | `histogram_quantile(0.99, sum by (le) (rate(ep_batcher_queue_wait_seconds_bucket[w])))` | queueing behind the batch in flight |
| 2.3 | 503s and rejections | `sum by (reason) (rate(ep_http_503_total[w]))`, `sum by (reason) (rate(ep_batcher_rejected_total[w]))` | bounds and breakers acting |
| 2.4 | Idempotency outcomes | `sum by (result) (rate(ep_idem_requests_total[w]))` | fail_open when Redis is too slow |
| 2.5 | Redis errors / command p99 | `sum by (op) (rate(ep_idem_redis_errors_total[w]))`, `histogram_quantile(0.99, ... ep_redis_command_duration_seconds_bucket ...)` | timeouts vs slow successes |
| 2.6 | Consumer batch p99 | `histogram_quantile(0.99, sum by (le, service) (rate(ep_consumer_batch_duration_seconds_bucket[w])))` | rule-engine slowed by Postgres |
| 2.7 | Consumer lag | `sum by (consumergroup) (kafka_consumergroup_lag)` | did slowness become backlog? |
| 2.8 | In flight | `sum by (service) (http_server_requests_in_flight{service="ingest-api"})` | Little's law check |
| 3.1 | CPU by namespace | `sum by (namespace) (rate(container_cpu_usage_seconds_total{...}[w]))` | cost of retries |
| 3.2 | Memory (ep-app) | `sum by (pod) (container_memory_working_set_bytes{namespace="ep-app",...})` | bounded queues stay bounded |
| 4.1 | Alerts firing | `count by (alertname) (ALERTS{alertstate="firing",alertname!="Watchdog"})` | any page = refuted |
| 4.2 | Canary lost | `increase(ep_canary_lost_total[5m])` | must stay 0 |
| 4.3 | Host CPU busy | `1 - avg(rate(node_cpu_seconds_total{mode="idle"}[w]))` | keep under ~70 % |

Verify in Grafana Explore before the first run:

```promql
count by (result) (ep_idem_requests_total)
count(ep_kafka_send_seconds_bucket)
```

## 5. Run it

```bash
cd loadtests/k6/stage-7/I3
DRY_RUN=1 ./run.sh                                                        # (a) the plan
LINKS="kafka" FAULTS="delay200" REPEATS=1 RESULTS_NAME=i3-trial ./run.sh  # (b) trial, ~9 min, never quoted
./run.sh                                                                  # (c) the experiment, ~4 h
LINKS="redis" RESULTS_NAME=i3-redis ./run.sh                              # (d) one link only (9 runs)
make chaos EXP=I3-net-delay50-redis                                       # one run by hand (no summary row)
```

To watch during a run, in another terminal:

```bash
kubectl -n ep-app get pods -l app.kubernetes.io/name=ingest-api   # the ephemeral debug containers appear on the pods
make chaos-note TEXT="what I see"
```

Results go to `results/<name>/`:

- `summary.tsv`, one row per run. It has the baseline (the minute before the fault) vs the fault window (60-180 s after it starts) medians of ingest p99, Kafka send p99 and rule-engine batch p99. It also has fail-open/s and Redis errors/s in the fault window, peak 503/s, rejections/s and in-flight, the error window, peak lag, alerts, k6 counts, the audit, and the availability and latency budget used.
- `runs.tsv`, `env.txt`.
- `runs/<testid>.json` (the runner's full record) with `.k6.json`, `.row.json`, `.out` and `.log` next to it.

## 6. What this script changes on my machine

- It adds a **tc qdisc** (prio + netem, with u32 filters for the destination IPs) inside the network namespace of the source pods, through an ephemeral debug container (`--profile=netadmin`). Only the pods change, never the host.
- Revert: `tc qdisc del dev eth0 root`, done by the runner when the 3 min are over, and on abort, Ctrl-C or error. The debug container also deletes it itself at its deadline (the run's length + 5 min). If a run crashes: `make chaos-revert-all`.
- Ephemeral containers stay listed on the pod (Kubernetes can't remove them) until the pod is replaced. They stop running after the deadline.
- One tenant (`chaos-...`) per run. The chaos lock during each run.
- No sudo, sysctl or host tc.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-7/I3 - Network latency and loss.json`](../../../../infra/observability/dashboards/stage-7/I3%20-%20Network%20latency%20and%20loss.json). Import it (Dashboards -> New -> Import) and pick the in-cluster Prometheus as `ds`. Zoom to a run's window from `runs.tsv`.

Read it in this order:

1. Row 1: did the fault show up as latency, as errors, or not at all?
2. Row 2: which mechanism carried it? (Kafka send time and queueing, Redis timeouts and fail-open, rule-engine batch time)
3. Row 3: any cost in CPU or memory?
4. Row 4: was the run clean?
