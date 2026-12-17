# I12 Who watches the watchers

Why this experiment and what I expect: see [notebook/stage-7/experiments/I12/Explanation.md](../../../../notebook/stage-7/experiments/I12/Explanation.md)

## 1. Run the cluster

Everything runs in the local k3d cluster:

```bash
make k8s-up && make k8s-deploy
make k8s-smoke
make chaos-self-test ONLY=alert-misroute
```

Before a run I check:

- everything in ep-app, ep-data and ep-observability is Ready, and there is no `default/chaos-lock`;
- Prometheus (`kps-prometheus`) and Alertmanager (`kps-alertmanager`) are running, and the live Alertmanager config still routes pages to `pager`;
- the deadman (`ep-app/deadman`) hears the Watchdog: `ep_deadman_last_heartbeat_age_seconds` under 90 and `ep_deadman_alarm` 0;
- webhook-sim answers `GET /_received`.

`run.sh` reads the deadman and webhook-sim through the API server's service proxy (`kubectl get --raw /api/v1/namespaces/ep-app/services/...`). That needs neither a port-forward nor Prometheus. Nothing is CPU-pinned.

## 2. Run configuration

The variable is **which part of the alerting pipeline fails**. The pipeline is: Prometheus evaluates rules, Alertmanager routes, a receiver (webhook-sim locally) is told. The deadman checker watches the pipeline: Prometheus always fires `Watchdog`, Alertmanager sends it to the deadman every minute, and 3 min without one is an alarm (a POST to webhook-sim `/alerts/deadman`).

| Cell (`CELLS`) | Experiment file | Fault (from 2 min) |
| --- | --- | --- |
| `control` | `chaos/experiments/I12-control.yaml` | a no-op misroute (pager to pager): the same config reload, nothing broken |
| `prom-down-6m` | `I12-prometheus-down.yaml` (catalog) | Prometheus stopped (operator CR replicas 0) for 6 min |
| `prom-down-10m` | `I12-prometheus-down-10m.yaml` | Prometheus stopped for 10 min |
| `am-down` | `I12-alertmanager-down.yaml` | Alertmanager stopped for 6 min |
| `misroute` | `I12-alert-misroute.yaml` | every route to `pager` sent to `blackhole` for 6 min |

**The watcher.** While each run goes, `run.sh` does two things:

1. Every 10 s it reads the deadman's `/metrics` (alarm, heartbeat age, heartbeats) into `runs/<testid>.watch.tsv`.
2. Every 30 s it posts a **probe page** to Alertmanager's API: `alertname=I12ProbePage`, `severity=page`, a `slo` label unique per probe so each is its own group (delivered after the 30 s `group_wait`), active for 2 min.

After the run it reads webhook-sim's deliveries to `/alerts/page` and `/alerts/deadman`.

- **What the probe shows:** whether a page that reaches Alertmanager gets to a human, and how late. It goes around Prometheus, so it shows the Alertmanager → receiver leg.
- **What the Watchdog shows:** the Prometheus → Alertmanager → deadman path.

Each run, done by the chaos runner:

1. A 60 s preflight.
2. A fresh tenant at 100 events/s through Envoy for 12 min (16 min for prom-down-10m).
3. The fault from 2 min.
4. The recovery wait: the steady state has to hold for 60 s, up to 300 s x 1.5.
5. The audit.

The steady state:

- Prometheus up;
- Alertmanager up;
- ingest 5xx (1 min) <= 0.1 %;
- no canary loss.

While Prometheus is stopped, the runner can't evaluate anything. It tolerates that only for this injector. No alert is expected.

Before each run, `run.sh` waits (up to `SETTLE_S`) until the pipeline is whole: Prometheus and Alertmanager ready, the Alertmanager config the same as at the start (a hash of the secret), the deadman with a heartbeat under 90 s old and no alarm. Otherwise it marks the run `REFUSED_NOT_SETTLED`.

Matrix: 5 cells x 3 repeats = 15 runs, with the order rotated each repeat. That's about 4 h 30 min.

| Env knob | Default | What it does |
| --- | --- | --- |
| `CELLS` | `control prom-down-6m prom-down-10m am-down misroute` | which cells |
| `REPEATS` | 3 | runs per cell |
| `SETTLE_S` | 600 | max wait for the pipeline to be whole before a run |
| `GAP` | 20 | seconds between runs |
| `CHAOS_PREFLIGHT_S` | 60 | the runner's preflight |
| `RESULTS_NAME` | `i12-<date>` | results folder |
| `EP_KUBE_CONTEXT` | `k3d-eventpulse` | kube context |
| `DRY_RUN` | 0 | 1 = print the plan only |

## 3. Instrumentation needed

Nothing new. These already exist:

- deadman (tools/canary, MODE=deadman): `ep_deadman_last_heartbeat_age_seconds`, `ep_deadman_alarm`, `ep_deadman_heartbeats_total`, `ep_deadman_notifications_total`.
- webhook-sim: `GET /_received?path=...` (every delivery with its time and body).
- Alertmanager: `alertmanager_notifications_total`, `alertmanager_notifications_failed_total`, `alertmanager_alerts`.
- Prometheus: `ALERTS{alertname="Watchdog"}`, `up`, `prometheus_tsdb_head_series`, `process_resident_memory_bytes`.
- Others: `http_server_requests_total`, `ep_canary_lost_total`, `kube_pod_container_status_restarts_total`.

Changes for I12 (tooling only):

- **ADDED BY I12** `chaos/experiments/I12-control.yaml`, `I12-prometheus-down-10m.yaml`, `I12-alertmanager-down.yaml` and `I12-alert-misroute.yaml`.
- `I12-prometheus-down.yaml` is now the fault at 2 min for 6 min under 12 min of load. Alertmanager up and ingest errors are added to the steady state. It records the deadman's age, alarm and heartbeats, the Watchdog, Alertmanager's notifications and active alerts, Prometheus' head series and memory, and targets up.
- **ADDED BY I12** the watcher in `run.sh`. It reads the deadman and webhook-sim, and posts the probe pages.

## 4. Grafana panels

The panels come from Prometheus, so every one of them has a gap while Prometheus is stopped. That's the point of the experiment, and why the watcher's file exists.

| # | Panel | Query ([w] = $__rate_interval) | What it shows |
| --- | --- | --- | --- |
| 1.1 | Deadman heartbeat age | `max(ep_deadman_last_heartbeat_age_seconds)` vs 180 | the silence growing |
| 1.2 | Deadman alarm | `max(ep_deadman_alarm)` | the watcher of the watchers fired |
| 1.3 | Notifications sent | `sum by (integration) (increase(alertmanager_notifications_total[2m]))` | what Alertmanager sent |
| 2.1 | Targets up | `count(up == 1)` | Prometheus running |
| 2.2 | Watchdog firing | `count(ALERTS{alertname="Watchdog",alertstate="firing"})` | the heartbeat's source |
| 2.3 | Alerts held by Alertmanager | `sum(alertmanager_alerts{state="active"})` | alerts kept until endsAt |
| 2.4 | Heartbeats received | `sum(increase(ep_deadman_heartbeats_total[2m]))` | ~2 normally |
| 2.5 | Notification failures | `sum by (integration) (increase(alertmanager_notifications_failed_total[2m]))` | receivers unreachable |
| 3.1 | Head series | `max(prometheus_tsdb_head_series)` | cardinality |
| 3.2 | Prometheus memory | `max(process_resident_memory_bytes{job=~".*prometheus"})` | after restart |
| 3.3 | Prometheus and Alertmanager up | `max(up{job=~".*prometheus"})`, `max(up{job=~".*alertmanager"})` | back after the stop |
| 4.1 | Ingest errors | 1 - 202 / non-4xx | must stay ~0 |
| 4.2 | Canary lost | `increase(ep_canary_lost_total[10m])` | must stay 0 |
| 4.3 | Restarts | `increase(kube_pod_container_status_restarts_total{namespace=~"ep-observability\|ep-app"}[w]) > 0` | must stay 0 |

Verify before the first run:

```bash
kubectl get --raw /api/v1/namespaces/ep-app/services/deadman:8121/proxy/metrics | grep ^ep_deadman
kubectl get --raw "/api/v1/namespaces/ep-app/services/webhook-sim:8090/proxy/_received?path=/alerts/deadman" | jq .stats
```

## 5. Run it

```bash
cd loadtests/k6/stage-7/I12
DRY_RUN=1 ./run.sh                                               # (a) the plan
CELLS="prom-down-10m" REPEATS=1 RESULTS_NAME=i12-trial ./run.sh  # (b) trial, ~22 min, never quoted
./run.sh                                                         # (c) the experiment, ~4 h 30 min
```

To watch during a run, in another terminal:

```bash
watch -n 10 "kubectl get --raw /api/v1/namespaces/ep-app/services/deadman:8121/proxy/metrics | grep -E '^ep_deadman_(alarm|last)'"
make chaos-note TEXT="what I see"
```

Results go to `results/<name>/`:

- `summary.tsv`, one row per run:
  - the cell and fault length;
  - whether and when the deadman alarmed, the longest heartbeat silence and when it began;
  - samples where the deadman couldn't be read, deadman notices at webhook-sim;
  - probe pages posted, failed to post, delivered and lost, the ones in the fault window, their median and max delay;
  - Prometheus' head series, memory and longest data gap;
  - MTTR, alerts after the fault, k6 counts, the audit.
- `runs.tsv` (REFUSED_NOT_SETTLED marks a run skipped because the pipeline wasn't whole), `env.txt` (versions, deadman silence, the config hash).
- `runs/<testid>.json` with `.k6.json`, `.watch.tsv` / `.watch.json` (the watcher), `.pages.json` / `.deadman.json` (webhook-sim's deliveries), `.row.json`, `.out` and `.log` next to it.

## 6. What this script changes on my machine

- **Prometheus / Alertmanager stopped:** the chaos runner sets the operator CR's `spec.replicas` to 0 (`kps-prometheus` or `kps-alertmanager` in ep-observability), and back afterwards. While Prometheus is down, no metrics are collected for anything. That gap is permanent in its storage.
- **Alertmanager config:** for misroute and the control, the runner patches the secret `alertmanager-kps-alertmanager` (the operator reloads it). It puts the data from before back afterwards; a `helmfile apply` restores it too.
- **Probe pages:** `POST /api/v2/alerts` to Alertmanager through the API server proxy every 30 s. They're real pages with `severity=page`, delivered to webhook-sim's `/alerts/page`. Each one is active for 2 min.
- **webhook-sim:** only read (`GET /_received`), never cleared.
- Revert: the runner, at the end and on abort, Ctrl-C or error; the watcher is killed with it. If a run crashes, run `make chaos-revert-all`, then check `kubectl -n ep-observability get prometheus,alertmanager` (replicas 1) and that the live config routes to `pager`.
- One tenant (`chaos-...`) per run, and the chaos lock during each run.
- No sudo, sysctl or iptables.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-7/I12 - Who watches the watchers.json`](../../../../infra/observability/dashboards/stage-7/I12%20-%20Who%20watches%20the%20watchers.json). Import it (Dashboards -> New -> Import) and pick the in-cluster Prometheus as `ds`. Zoom to a run's window from `runs.tsv`.

Read it in this order:

1. Row 1: did the deadman notice, and when?
2. Row 2: which link broke, and what Alertmanager still did?
3. Row 3: how did Prometheus come back?
4. Row 4: was the data plane untouched?

For the time Prometheus was down, `summary.tsv` and the watcher's files are the evidence.
