# I11 Autoscaling consumers

Why this experiment and what I expect: see [notebook/stage-7/experiments/I11/Explanation.md](../../../../notebook/stage-7/experiments/I11/Explanation.md)

## 1. Run the cluster

Everything runs in the local k3d cluster:

```bash
make k8s-up && make k8s-deploy
make k8s-smoke
```

Before a run I check:

- everything in ep-app and ep-data is Ready, and there is no `default/chaos-lock`;
- the processor runs 1 replica, its ScaledObject is not paused, and it's on its normal settings: lagThreshold 75 000, polling 15 s, scale-down stabilization 300 s with one pod a minute;
- Prometheus answers on `localhost:19090`, because `run.sh` reads the processor lag from it before each run. If it doesn't, the lag part of the settle check is skipped.

Nothing is CPU-pinned.

## 2. Run configuration

The variable is **how the processor's KEDA autoscaling reacts to a backlog**. The chaos runner's load is constant (500 events/s), so the bursts of lag come from pausing the processor: the KEDA `paused-replicas: 0` annotation. While it's paused, nothing reads events.raw; when it resumes, KEDA sees the backlog.

| Cell (`CELLS`) | Experiment file | What it does | Its control |
| --- | --- | --- | --- |
| `flap-control` | `chaos/experiments/I11-flap-control.yaml` | lagThreshold 10 000, the normal scale-down; 4 pauses of 60 s | n/a |
| `flap-fast` | `I11-keda-flapping.yaml` (catalog) | the same + polling 5 s, cooldown 15 s, scale-down stabilization 0 s and -100 % every 15 s | flap-control |
| `drain-1` | `I11-drain-1.yaml` | one 4 min pause, then the processor held at 1 replica for 4 min | n/a |
| `drain-6` | `I11-drain-6.yaml` | the same backlog drained by 6 replicas (one per partition) | drain-1 |
| `drain-8` | `I11-drain-8.yaml` | the same backlog drained by 8 replicas, more than the 6 partitions | drain-6 |

Details:

- **Flap cells** (14 min of load): a Helm values override of the `processor` release from 30 s to 780 s, and pauses at 90, 270, 450 and 630 s. Each pause is ~30 000 events, so lagThreshold 10 000 asks for 3 pods. It's lowered in both cells; at the normal 75 000 a 60 s burst wouldn't scale anything.
- **What flap-fast changes:** with `minReplicaCount: 1`, `cooldownPeriod` only matters for scaling to zero, so the template's short cooldown alone would change nothing. The scale-down speed comes from the HPA behavior KEDA writes (`autoscaling.keda.behavior.scaleDown`), so flap-fast changes that too.
- **Drain cells** (12 min of load): a pause from 60 s to 300 s (~120 000 events), then at 305 s the `scale` injector sets `paused-replicas: N` for 4 min. KEDA holds exactly N replicas, and the chart's guard against `maxReplicaCount` above the partitions doesn't apply to the annotation.

Each run, done by the chaos runner:

1. A 60 s preflight.
2. A fresh tenant at 500 events/s through Envoy.
3. The injections.
4. The recovery wait: the steady state has to hold for 60 s, up to 600 s x 1.5.
5. The audit.

The steady state:

- ingest 5xx (1 min) <= 0.1 %;
- edge 5xx (1 min) <= 0.1 %;
- processor lag <= 5 000 (broken by every pause, on purpose);
- sink lag <= 50 000;
- no canary loss.

The aborts are: ingest errors above 5 % for 60 s, or canary loss. No alert is expected.

Before each run, `run.sh` waits (up to `SETTLE_S`, 900 s) until the processor is back to normal: Helm `deployed`, the normal ScaledObject, no paused annotation, 1 replica ready, and lag below 5 000. After drain-8 the normal scale-down takes 300 s + 7 x 60 s. Otherwise it marks the run `REFUSED_NOT_SETTLED`.

Matrix: 5 cells x 3 repeats = 15 runs, with the order rotated each repeat. That's about 4 h 15 min, plus the settle waits after scale-ups.

| Env knob | Default | What it does |
| --- | --- | --- |
| `CELLS` | `flap-control flap-fast drain-1 drain-6 drain-8` | which cells |
| `REPEATS` | 3 | runs per cell |
| `SETTLE_S` | 900 | max wait for the processor to be back at 1 replica |
| `GAP` | 20 | seconds between runs |
| `CHAOS_PREFLIGHT_S` | 60 | the runner's preflight |
| `PROM_URL` | `http://localhost:19090` | for the lag check before a run |
| `RESULTS_NAME` | `i11-<date>` | results folder |
| `EP_KUBE_CONTEXT` | `k3d-eventpulse` | kube context |
| `DRY_RUN` | 0 | 1 = print the plan only |

## 3. Instrumentation needed

Nothing new. These already exist:

- kube-state-metrics: `kube_deployment_status_replicas*`, `kube_horizontalpodautoscaler_status_desired_replicas` (KEDA's HPA `keda-hpa-processor`).
- kafka-exporter: `kafka_consumergroup_lag`.
- processor:
  - `ep_consumer_rebalances_total{group,reason}` and `ep_consumer_assigned_partitions{group}`;
  - `ep_processor_events_total`, `ep_processor_restore_total`, `ep_processor_replayed_events_total`.
- pgbouncer exporter: `pgbouncer_pools_client_waiting_connections`, `pgbouncer_pools_server_active_connections`.
- sink-clickhouse: `ep_ch_sink_insert_duration_seconds_bucket`.
- Others: `container_cpu_usage_seconds_total`, `ALERTS`, `ep_canary_lost_total`, `node_cpu_seconds_total`.

Changes for I11 (tooling only):

- **ADDED BY I11** `chaos/experiments/I11-flap-control.yaml`, `I11-drain-1.yaml`, `I11-drain-6.yaml` and `I11-drain-8.yaml`.
- `I11-keda-flapping.yaml` now:
  - adds lagThreshold 10 000 and the HPA scale-down behavior to its override;
  - pauses 4 times for 60 s instead of once for 2 min;
  - has the processor-lag and edge checks in the steady state;
  - records replicas, KEDA's desired replicas, lag, rebalances, partitions per pod, throughput, restores, CPU, PgBouncer and ClickHouse insert p99.

## 4. Grafana panels

| # | Panel | Query ([w] = $__rate_interval) | What it shows |
| --- | --- | --- | --- |
| 1.1 | Processor lag | `sum(kafka_consumergroup_lag{consumergroup="processor"})` | backlog and drain slope |
| 1.2 | Replicas vs KEDA's wish | `kube_deployment_status_replicas`, `kube_horizontalpodautoscaler_status_desired_replicas{horizontalpodautoscaler="keda-hpa-processor"}` | flapping |
| 1.3 | Throughput | `sum(rate(ep_processor_events_total[w]))` | drain speed, 6 vs 8 |
| 2.1 | Rebalances | `sum by (reason) (increase(ep_consumer_rebalances_total{group="processor"}[1m]))` | the cost of each scale event |
| 2.2 | Partitions per pod | `sum by (pod) (ep_consumer_assigned_partitions{group="processor"})` | idle consumers |
| 2.3 | Restores and replay | `sum(increase(ep_processor_restore_total[1m]))`, `sum(rate(ep_processor_replayed_events_total[w]))` | a new owner's start-up work |
| 2.4 | CPU by pod | `sum by (pod) (rate(container_cpu_usage_seconds_total{container="processor"}[w]))` | idle vs busy pods |
| 2.5 | SLO alerts by SLO | `count by (alertname, slo) (ALERTS{alertstate="firing",alertname=~"ErrorBudget.*"})` | freshness |
| 3.1 | PgBouncer | `sum(pgbouncer_pools_client_waiting_connections)`, `..._server_active_connections` | Postgres pressure |
| 3.2 | ClickHouse insert p99 | `histogram_quantile(0.99, ... ep_ch_sink_insert_duration_seconds_bucket ...)` | ClickHouse pressure |
| 3.3 | Sink lag | `sum(kafka_consumergroup_lag{consumergroup="sink-clickhouse"})` | the burst downstream |
| 4.1 | Ingest errors | 1 - 202 / non-4xx | must stay ~0 |
| 4.2 | Canary lost | `increase(ep_canary_lost_total[5m])` | must stay 0 |
| 4.3 | Host CPU busy | `1 - avg(rate(node_cpu_seconds_total{mode="idle"}[w]))` | the laptop |

Verify in Grafana Explore before the first run:

```promql
kube_horizontalpodautoscaler_status_desired_replicas{namespace="ep-app"}
sum by (pod) (ep_consumer_assigned_partitions{group="processor"})
```

## 5. Run it

```bash
cd loadtests/k6/stage-7/I11
DRY_RUN=1 ./run.sh                                             # (a) the plan
CELLS="flap-fast" REPEATS=1 RESULTS_NAME=i11-trial ./run.sh    # (b) trial, ~17 min, never quoted
./run.sh                                                       # (c) the experiment, ~4 h 30 min
```

To watch during a run, in another terminal:

```bash
kubectl -n ep-app get hpa keda-hpa-processor -w
make chaos-note TEXT="what I see"
```

Results go to `results/<name>/`:

- `summary.tsv`, one row per run:
  - peak replicas and KEDA's desired replicas;
  - scale events (all replica changes, the pauses included) and scale-downs while not paused;
  - rebalances (an estimate);
  - the drain time after each resume and its median and max;
  - peak lag and throughput, restores, peak replay;
  - the most pods with and without partitions, peak total CPU;
  - PgBouncer waiting and active peaks, ClickHouse insert p99, sink lag;
  - seconds each check was broken, MTTR, alerts by SLO, k6 counts, the audit, budgets.
- `runs.tsv` (REFUSED_NOT_SETTLED marks a run skipped because the processor hadn't settled), `env.txt` (the normal ScaledObject, resources, partitions).
- `runs/<testid>.json` with `.k6.json`, `.row.json`, `.out` and `.log` next to it.

## 6. What this script changes on my machine

- **Helm (flap cells):** upgrades the `processor` release in ep-app with `--reuse-values` plus the KEDA values, then `helm rollback` to the revision before.
- **KEDA annotation:** `autoscaling.keda.sh/paused-replicas` on the ScaledObject `processor`. It's set to 0 for each pause and to N in the drain cells, and removed (or put back to its value before) at the end of each.
- **Scale-ups:** up to 8 processor pods for 4 min in drain-8. Each restores checkpoints from Postgres and opens connections through PgBouncer.
- Revert: the annotation removed and `helm rollback processor <revision before>`, at the end and on abort, Ctrl-C or error. If a run crashes, run `make chaos-revert-all`, then check `kubectl -n ep-app get scaledobject processor -o yaml` for a leftover paused-replicas annotation.
- One tenant (`chaos-...`) per run, and the chaos lock during each run.
- No sudo, sysctl or iptables.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-7/I11 - Autoscaling consumers.json`](../../../../infra/observability/dashboards/stage-7/I11%20-%20Autoscaling%20consumers.json). Import it (Dashboards -> New -> Import) and pick the in-cluster Prometheus as `ds`. Zoom to a run's window from `runs.tsv`.

Read it in this order:

1. Row 1: how fast did each backlog go, and how did the replica count move?
2. Row 2: what did each scale event cost (rebalances, restores, idle pods)?
3. Row 3: did the stores feel it?
4. Row 4: was the run clean?

Compare flap-fast with flap-control, and drain-1, drain-6 and drain-8 with each other.
