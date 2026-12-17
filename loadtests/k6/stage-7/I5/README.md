# I5 Disk fill

Why this experiment and what I expect: see [notebook/stage-7/experiments/I5/Explanation.md](../../../../notebook/stage-7/experiments/I5/Explanation.md)

## 1. Run the cluster

Everything runs in the local k3d cluster:

```bash
make k8s-up && make k8s-deploy
make k8s-smoke
make chaos-self-test ONLY=disk-fill   # the injector can write and delete a file on a volume
```

Before a run I check:

- everything in ep-app and ep-data is Ready, there is no `default/chaos-lock`;
- **free space on docker's disk** (`df -h $(docker info -f '{{.DockerRootDir}}')`). The k3d nodes are docker containers and their local-path volumes are directories on that disk. kubelet evicts pods when it has less than 5 % free (`deploy/k3d/cluster.yaml`), so a run needs 5 % of the disk + the 1 GiB fill + 2 GiB margin free. On a 367 GiB disk that is about 21 GiB. `run.sh` refuses to start a run without it;
- no node reports DiskPressure: `kubectl get nodes -o jsonpath='{range .items[*]}{.metadata.name} {.status.conditions[?(@.type=="DiskPressure")].status}{"\n"}{end}'` must print False for every node.

Nothing is CPU-pinned.

## 2. Run configuration

The variable is **which data store's volume gets the file**:

| Target (`TARGETS`) | Experiment file | Pod / container | Path |
| --- | --- | --- | --- |
| `clickhouse` | `chaos/experiments/I5-disk-fill-clickhouse.yaml` | ep-data clickhouse / clickhouse | `/var/lib/clickhouse` |
| `kafka` | `I5-disk-fill-kafka.yaml` | one broker (`strimzi.io/pool-name=combined`) / kafka | `/var/lib/kafka/data-0` |
| `postgres` | `I5-disk-fill-postgres.yaml` | the **current** core primary / postgres | `/var/lib/postgresql/data` |

The core primary can move (I1, failovers), so for `postgres` the script reads the `core_primary` marker in pg-directory and runs a copy of the file aimed at that pod (`chaos run --file`).

The fill is a file of **fixed size, 1 GiB** (`size: 1Gi`). It is written at 60 s and deleted at 300 s. Locally the volumes have no size limit of their own, so `percent: 95` would mean 95 % of the laptop disk. A fixed size can't fill a volume locally; filling a sized volume to 95 % is a cloud run.

Each run, done by the chaos runner:

1. A 60 s preflight.
2. A fresh tenant at 300 events/s through Envoy for 6 min.
3. The fill from 60 s to 300 s.
4. The recovery wait (steady state for 60 s).
5. The audit.

The steady state is: ingest 5xx ratio (1 min) <= 0.1 %, sink-clickhouse lag <= 5000, no canary loss.

The runner aborts the run (and deletes the file) on any of these:

- the canary loses an event;
- any ep-data volume has less than 2 % free (if kubelet reports volume stats);
- the host filesystem has less than 2 % free;
- a node reports DiskPressure for 30 s.

`run.sh` adds its own **watchdog**: every 5 s it checks the free space on docker's disk. Below the eviction threshold + 1 GiB it stops the runner, which deletes the file.

Matrix: 3 targets x 3 repeats = 9 runs, with the order rotated each repeat. A run takes about 10 min, so the whole thing is about 1 h 35 min.

| Env knob | Default | What it does |
| --- | --- | --- |
| `TARGETS` | `clickhouse kafka postgres` | which targets |
| `REPEATS` | 3 | runs per target |
| `FILL_GB` | 1 | the fill size in the experiment files (used for the free-space check) |
| `EVICT_PCT` | 5 | kubelet's eviction threshold (`nodefs.available`) |
| `MARGIN_GB` | 2 | free space required above the threshold after the fill |
| `DOCKER_ROOT` | `docker info` root dir | the disk the volumes live on |
| `GAP` | 20 | seconds between runs |
| `CHAOS_PREFLIGHT_S` | 60 | the runner's preflight |
| `RESULTS_NAME` | `i5-<date>` | results folder |
| `EP_KUBE_CONTEXT` | `k3d-eventpulse` | kube context |
| `DRY_RUN` | 0 | 1 = print the plan only |

## 3. Instrumentation needed

Nothing new. These already exist:

- kubelet: `kubelet_volume_stats_used_bytes`, `kubelet_volume_stats_available_bytes`, `kubelet_volume_stats_capacity_bytes` (per PVC, if the volume plugin reports them).
- node_exporter: `node_filesystem_avail_bytes`, `node_filesystem_size_bytes`, `node_disk_written_bytes_total`, `node_disk_io_time_seconds_total`, `node_cpu_seconds_total`.
- kube-state-metrics: `kube_node_status_condition`, `kube_pod_status_reason`, `kube_pod_container_status_restarts_total`.
- ingest-api: `http_server_requests_total`, `http_server_request_duration_seconds_bucket`. kafka-exporter: `kafka_consumergroup_lag`. Canary: `ep_canary_lost_total`. Prometheus: `ALERTS`.
- k6: its summary is kept by the runner in `.run/chaos/<run>/k6-load.json`.

Changes for I5 (tooling only):

- **ADDED BY I5** `chaos/experiments/I5-disk-fill-kafka.yaml` and `I5-disk-fill-postgres.yaml`.
- `I5-disk-fill-clickhouse.yaml` is now a 1 GiB fill under 6 min of 300 events/s. It has the 1 min error ratio, the host-disk and DiskPressure aborts, and it records PVC used bytes, node free space, DiskPressure, evictions and ingest 5xx.

## 4. Grafana panels

| # | Panel | Query ([w] = $__rate_interval) | What it shows |
| --- | --- | --- | --- |
| 1.1 | Ingest responses by code | `sum by (code) (rate(http_server_requests_total{service="ingest-api",route="/v1/events",method="POST"}[w]))` | the pipeline still accepts |
| 1.2 | Ingest p99 | `histogram_quantile(0.99, ... http_server_request_duration_seconds_bucket ...)` | an IO bump at the fill |
| 1.3 | Consumer lag | `sum by (consumergroup) (kafka_consumergroup_lag)` | the sink still inserts |
| 2.1 | Volume used per PVC | `sum by (persistentvolumeclaim) (kubelet_volume_stats_used_bytes{namespace="ep-data"})` | does the per-volume metric see the fill? |
| 2.2 | Node filesystem free | `min by (instance) (node_filesystem_avail_bytes{mountpoint="/"})` | the 1 GiB drop on the shared disk |
| 2.3 | Node filesystem free (%) | avail / size at `/` | distance to the 5 % eviction threshold |
| 2.4 | DiskPressure | `sum by (node) (kube_node_status_condition{condition="DiskPressure",status="true"})` | kubelet's reaction |
| 2.5 | Evicted pods | `sum by (namespace) (kube_pod_status_reason{reason="Evicted",namespace=~"ep-.*"})` | must stay 0 |
| 2.6 | Alerts firing | `count by (alertname) (ALERTS{alertstate="firing",alertname!="Watchdog"})` | any disk alert? |
| 3.1 | Disk write throughput | `sum by (instance, device) (rate(node_disk_written_bytes_total[w]))` | the fill's writes |
| 3.2 | Disk IO time | `max by (instance, device) (rate(node_disk_io_time_seconds_total[w]))` | disk saturation |
| 4.1 | Container restarts | `increase(kube_pod_container_status_restarts_total{namespace=~"ep-.*"}[w]) > 0` | must stay 0 |
| 4.2 | Canary lost | `increase(ep_canary_lost_total[5m])` | must stay 0 |
| 4.3 | Host CPU busy | `1 - avg(rate(node_cpu_seconds_total{mode="idle"}[w]))` | keep under ~70 % |

Verify in Grafana Explore before the first run:

```promql
count by (persistentvolumeclaim) (kubelet_volume_stats_used_bytes{namespace="ep-data"})
min by (instance) (node_filesystem_avail_bytes{mountpoint="/"})
```

If the first query returns nothing, local-path volumes have no per-volume stats here. That is part of the result.

## 5. Run it

```bash
cd loadtests/k6/stage-7/I5
DRY_RUN=1 ./run.sh                                               # (a) the plan
TARGETS="clickhouse" REPEATS=1 RESULTS_NAME=i5-trial ./run.sh    # (b) trial, ~10 min, never quoted
./run.sh                                                         # (c) the experiment, ~1 h 35 min
make chaos EXP=I5-disk-fill-kafka                                # one run by hand (no guard, no watchdog, no row)
```

To watch during a run, in another terminal:

```bash
watch -n 5 df -h $(docker info -f '{{.DockerRootDir}}')
make chaos-note TEXT="what I see"
```

Results go to `results/<name>/`:

- `summary.tsv`, one row per run:
  - verdict, the victim pod, free host space before the run, MTTD and the alert, MTTR;
  - the drop in node free space during the fill (MB), whether any PVC metric exists, DiskPressure seen, evictions, restarts;
  - ingest p99 at baseline and during the fill, the error window, peak sink lag;
  - whether the watchdog tripped, k6 counts, the audit (lost, duplicates), the budget used.
- `runs.tsv` (REFUSED_DISK / REFUSED_PRESSURE / WATCHDOG mark runs that did not run normally), `env.txt` (disk size and use, DiskPressure, storage classes).
- `specs/` (the experiment files as run) and `runs/<testid>.json` with `.k6.json`, `.row.json`, `.out`, `.log` next to it.

## 6. What this script changes on my machine

- It writes **one 1 GiB file** (`chaos-fill-<run>`) onto the target's volume. That volume is a directory on the laptop's disk, so 1 GiB of host disk is used for 4 min. The file is written with `fallocate`, or `dd` if fallocate is not supported, from an ephemeral debug container (`--profile=sysadmin`) in the target pod.
- Revert: `rm -f` of the file at 300 s, and on abort, Ctrl-C, watchdog or error. The debug container also deletes it itself at its deadline. If a run crashes: `make chaos-revert-all`, then check for leftover `chaos-fill-*` files on the volumes.
- Ephemeral containers stay listed on the pods until the pods are replaced.
- One tenant (`chaos-...`) per run. The chaos lock during each run.
- No sudo, sysctl, tc or host changes.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-7/I5 - Disk fill.json`](../../../../infra/observability/dashboards/stage-7/I5%20-%20Disk%20fill.json). Import it (Dashboards -> New -> Import) and pick the in-cluster Prometheus as `ds`. Zoom to a run's window from `runs.tsv`.

Read it in this order:

1. Row 1: did the pipeline notice the fill at all?
2. Row 2: which disk metric saw the 1 GiB (per volume, per node, neither), how close the node got to DiskPressure, and did anything alert?
3. Row 3: what did the write cost the disk?
4. Row 4: was the run clean?
