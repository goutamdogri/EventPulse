# I6 A slow, not dead, dependency

Why this experiment and what I expect: see [notebook/stage-7/experiments/I6/Explanation.md](../../../../notebook/stage-7/experiments/I6/Explanation.md)

## 1. Run the cluster

Everything runs in the local k3d cluster:

```bash
make k8s-up && make k8s-deploy
make k8s-smoke
make chaos-self-test ONLY=cpu-stress,io-throttle,stop-component
```

Before a run I check:

- everything in ep-app and ep-data is Ready;
- there is no `default/chaos-lock`;
- query-api's freshness prober is running: `ep_freshness_seconds_count{path="mv"}` must be growing (one probe every 5 s).

Nothing is CPU-pinned. The CPU cells load the whole laptop on purpose (see section 2).

## 2. Run configuration

The variable is **how the dependency fails**: slow (CPU or disk) or dead.

| Cell (`CELLS`) | Experiment file | Fault, 60 s -> 300 s |
| --- | --- | --- |
| `ch-cpu` | `chaos/experiments/I6-cpu-stress-clickhouse.yaml` | 8 busy loops in an ephemeral container of the ClickHouse pod |
| `ch-io` | `I6-io-throttle-clickhouse.yaml` | 4 loops writing and deleting 256 MiB with O_DIRECT on ClickHouse's volume |
| `ch-dead` | `I6-stop-clickhouse.yaml` | ClickHouse StatefulSet scaled to 0, then back (the comparison) |
| `redis-cpu` | `I6-cpu-stress-redis.yaml` | 8 busy loops in the pod of the **current** Redis main primary |

For `redis-cpu` the script asks Sentinel for the current primary and runs a copy of the file aimed at it (`chaos run --file`). The "dead Redis" comparison is I1's Redis kill.

**Locally:**

- The busy loops compete for the whole laptop's 12 cores: the app containers have no CPU limit, and the three k3d nodes share the host.
- The IO writers use the laptop's one disk, which every volume shares.

So the "slow" faults are not limited to the target, and the dashboard shows how far they spread.

Each run, done by the chaos runner:

1. A 60 s preflight.
2. A fresh tenant at 300 events/s through Envoy for 7 min.
3. The fault from 60 s to 300 s.
4. The recovery wait: the steady state has to hold for 60 s, at most 420 s x 1.5.
5. The audit.

The steady state:

- ingest 5xx ratio (1 min) <= 0.1 % and ingest p99 (1 min) <= 250 ms;
- **freshness bad ratio (1 min) <= 5 %**: probes not visible in the ClickHouse aggregate within 5 s;
- sink-clickhouse lag <= 5000;
- no canary loss.

The aborts are: ingest errors above 5 % for 60 s, canary loss, or sink lag above 200 000. The ClickHouse cells expect the ErrorBudgetFastBurn alert (for freshness); the Redis cell expects no alert.

Matrix: 4 cells x 3 repeats = 12 runs, with the order rotated each repeat. A run takes about 11 min, so the whole thing is about 2 h 20 min.

| Env knob | Default | What it does |
| --- | --- | --- |
| `CELLS` | `ch-cpu ch-io ch-dead redis-cpu` | which cells |
| `REPEATS` | 3 | runs per cell |
| `GAP` | 20 | seconds between runs |
| `CHAOS_PREFLIGHT_S` | 60 | the runner's preflight (its default is 120) |
| `RESULTS_NAME` | `i6-<date>` | results folder |
| `EP_KUBE_CONTEXT` | `k3d-eventpulse` | kube context |
| `DRY_RUN` | 0 | 1 = print the plan only |

## 3. Instrumentation needed

Nothing new. These already exist:

- query-api (freshness prober): `ep_freshness_seconds{path="mv"}`, `ep_freshness_probe_timeouts_total`.
- sink-clickhouse: `ep_ch_sink_insert_duration_seconds`, `ep_ch_sink_rows_inserted_total`, `ep_ch_sink_retries_total`, `ep_ch_sink_clickhouse_up`.
- ingest-api: `http_server_request_duration_seconds`, `http_server_requests_total`, `ep_idem_redis_latency_seconds{op}`, `ep_idem_redis_errors_total`, `ep_idem_requests_total{result}`.
- kafka-exporter: `kafka_consumergroup_lag`.
- kube-state-metrics: `kube_pod_status_ready`, `kube_pod_container_status_restarts_total`.
- cAdvisor: `container_cpu_usage_seconds_total`.
- node_exporter: `node_cpu_seconds_total`, `node_disk_io_time_seconds_total`.
- Prometheus: `ALERTS`. Canary: `ep_canary_lost_total`.

Changes for I6 (tooling only):

- **ADDED BY I6** `chaos/experiments/I6-io-throttle-clickhouse.yaml`, `I6-stop-clickhouse.yaml` and `I6-cpu-stress-redis.yaml`.
- `I6-cpu-stress-clickhouse.yaml` is now CPU only. It used to have CPU and IO together, which are now separate cells. It runs 8 loops for 4 min under 7 min of load, has latency and freshness in the steady state, and records insert p99, freshness, Redis latency, target CPU, readiness and alerts by SLO.

## 4. Grafana panels

| # | Panel | Query ([w] = $__rate_interval) | What it shows |
| --- | --- | --- | --- |
| 1.1 | Freshness p99 | `histogram_quantile(0.99, sum by (le) (rate(ep_freshness_seconds_bucket{path="mv"}[w])))` | how late events become queryable |
| 1.2 | Ingest p99 | `histogram_quantile(0.99, ... http_server_request_duration_seconds_bucket{service="ingest-api"} ...)` | the write path |
| 1.3 | Sink lag | `sum(kafka_consumergroup_lag{consumergroup="sink-clickhouse"})` | the backlog to ClickHouse |
| 2.1 | Target readiness | `sum by (pod) (kube_pod_status_ready{namespace="ep-data",condition="true",pod=~"clickhouse.*\|redis.*"})` | what the health checks say |
| 2.2 | ClickHouse up | `min(ep_ch_sink_clickhouse_up)` | the sink's view |
| 2.3 | Insert p99 | `histogram_quantile(0.99, sum by (le) (rate(ep_ch_sink_insert_duration_seconds_bucket[w])))` | ClickHouse slowness itself |
| 2.4 | Rows and retries | `sum(rate(ep_ch_sink_rows_inserted_total[w]))`, `sum(rate(ep_ch_sink_retries_total[w]))` | keeping up? |
| 2.5 | Redis p99 by op | `histogram_quantile(0.99, sum by (le, op) (rate(ep_idem_redis_latency_seconds_bucket[w])))` | Redis slowness as ingest sees it |
| 2.6 | Redis errors, idempotency | `sum(rate(ep_idem_redis_errors_total[w]))`, `sum by (result) (rate(ep_idem_requests_total[w]))` | timeouts and fail-open |
| 2.7 | Freshness bad ratio | the steady-state expression | the SLI, 1 min |
| 2.8 | SLO alerts by SLO | `count by (alertname, slo) (ALERTS{alertstate="firing",alertname=~"ErrorBudget.*"})` | detection |
| 3.1 | Target pod CPU | `sum by (pod, container) (rate(container_cpu_usage_seconds_total{namespace="ep-data",pod=~"clickhouse.*\|redis.*"}[w]))` | the loops vs the store |
| 3.2 | Disk IO time | `max by (instance, device) (rate(node_disk_io_time_seconds_total[w]))` | IO saturation |
| 4.1 | Container restarts | `increase(kube_pod_container_status_restarts_total{namespace=~"ep-.*"}[w]) > 0` | must stay 0 |
| 4.2 | Canary lost | `increase(ep_canary_lost_total[5m])` | must stay 0 |
| 4.3 | Host CPU busy | `1 - avg(rate(node_cpu_seconds_total{mode="idle"}[w]))` | how much of the laptop the CPU cells take |

Verify in Grafana Explore before the first run:

```promql
sum(rate(ep_freshness_seconds_count{path="mv"}[1m]))
histogram_quantile(0.99, sum by (le) (rate(ep_ch_sink_insert_duration_seconds_bucket[1m])))
```

## 5. Run it

```bash
cd loadtests/k6/stage-7/I6
DRY_RUN=1 ./run.sh                                         # (a) the plan
CELLS="ch-cpu" REPEATS=1 RESULTS_NAME=i6-trial ./run.sh    # (b) trial, ~11 min, never quoted
./run.sh                                                   # (c) the experiment, ~2 h 20 min
make chaos EXP=I6-stop-clickhouse                          # one run by hand (no summary row)
```

To watch during a run, in another terminal:

```bash
kubectl -n ep-data get pods -l app.kubernetes.io/name=clickhouse -w
make chaos-note TEXT="what I see"
```

Results go to `results/<name>/`:

- `summary.tsv`, one row per run:
  - verdict and the victim;
  - **when the fault became visible** and which steady-state check showed it;
  - MTTD and the alert, alerts by SLO, MTTR and recovery after the fault ended;
  - the minimum target readiness and ClickHouse up;
  - target CPU, ingest p99, Redis p99, insert p99 and freshness p99, each at baseline and in the fault;
  - rows/s, retries, Redis errors, peak freshness bad ratio, peak sink lag, restarts;
  - k6 counts, the audit, and the budget used for each SLO.
- `runs.tsv`, `env.txt` (cores, ClickHouse and Redis resources).
- `specs/` (the files as run).
- `runs/<testid>.json` with `.k6.json`, `.row.json`, `.out` and `.log` next to it.

## 6. What this script changes on my machine

- **ch-cpu / redis-cpu:** an ephemeral debug container (`--profile=general`) in the target pod runs 8 shell busy loops. They use up to 8 of the laptop's cores for 4 min. Revert: the loops are killed.
- **ch-io:** an ephemeral container (`--profile=sysadmin`) runs 4 `dd ... oflag=direct` loops writing and deleting 256 MiB files on ClickHouse's volume, which is the laptop disk. That uses up to 1 GiB of disk at a time and a lot of disk bandwidth for 4 min. Revert: the loops are killed and the files deleted.
- **ch-dead:** `kubectl patch` of `statefulset/clickhouse` to 0 replicas, then back to the replicas it had. The pod's volume is kept.
- Every revert also runs on abort, Ctrl-C or error, and the debug containers stop at their own deadline. If a run crashes: `make chaos-revert-all`.
- One tenant (`chaos-...`) per run. The chaos lock during each run.
- No sudo, sysctl, tc or host changes.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-7/I6 - Slow dependency.json`](../../../../infra/observability/dashboards/stage-7/I6%20-%20Slow%20dependency.json). Import it (Dashboards -> New -> Import) and pick the in-cluster Prometheus as `ds`. Zoom to a run's window from `runs.tsv`.

Read it in this order:

1. Row 1: what did each path's users feel?
2. Row 2: were the health checks green while the latency rose, and which number moved first?
3. Row 3: did the fault stay on its target, or did it load the whole laptop?
4. Row 4: was the run clean?
