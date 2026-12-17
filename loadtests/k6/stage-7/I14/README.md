# I14 Alert styles

Why this experiment and what I expect: see [notebook/stage-7/experiments/I14/Explanation.md](../../../../notebook/stage-7/experiments/I14/Explanation.md)

## 1. Run the cluster

Everything runs in the local k3d cluster:

```bash
make k8s-up && make k8s-deploy
make k8s-smoke                 # Prometheus is on localhost:19090 (the k3d port mapping), used by run.sh's settle checks
```

Before a run I check:

- everything in ep-app, ep-data and ep-observability is Ready, and there is no `default/chaos-lock`;
- no `chaos-cause-alerts` PrometheusRule is left from a crashed run;
- no page-level burn alert is firing;
- Prometheus answers on `localhost:19090`.

Nothing is CPU-pinned.

## 2. Run configuration

The variable is **what happens to the system**, while two styles of alerts watch it side by side:

- **Cause alerts:** the 6 rules in `chaos/alert-styles/cause.yaml` (CPU > 0.8 for 2 min, memory > 80 % of the limit, consumer lag > 10 000, a restart, CPU throttling > 25 %, replicas below desired). They're labelled `severity: none, style: cause`, so they fire into `ALERTS` but notify nobody.
- **Symptom alerts:** the SLO burn-rate alerts that already exist (`ErrorBudgetFastBurn`, `ErrorBudgetSlowBurn` pages, `ErrorBudgetBurnTicket`).

| Cell (`CELLS`) | Experiment file | What happens at 3 min |
| --- | --- | --- |
| `quiet` | `chaos/experiments/I14-alert-styles.yaml` (catalog) | nothing: every alert is noise |
| `cpu-busy` | `I14-alert-styles-cpu-busy.yaml` | 4 busy loops next to the processor pod for 6 min (spare cores: nobody should notice) |
| `lag-pause` | `I14-alert-styles-lag-pause.yaml` | the processor paused for 5 min: lag grows, the views go stale |
| `slow-ingest` | `I14-alert-styles-slow-ingest.yaml` | +100 ms (jitter 10 ms) from every ingest-api pod to the Kafka brokers for 12 min: every request slower than 50 ms |

Each run, done by the chaos runner:

1. A 60 s preflight.
2. A fresh tenant at 300 events/s through Envoy for 20 min.
3. The cause rules loaded at 30 s, and the fault at 3 min.
4. The recovery wait.
5. The audit.

The steady state is what users get, checked every 5 s:

- ingest 5xx (1 min) <= 0.1 %;
- latency-bad (> 50 ms, 1 min) <= 1 %;
- freshness-bad (> 5 s, 1 min) <= 1 %;
- no canary loss.

The aborts are: ingest errors above 5 % for 60 s, or canary loss. slow-ingest expects ErrorBudgetFastBurn; the others expect no alert.

**Burn windows carry over.** The 1 h, 6 h and 3 d windows remember earlier runs. Before each run, `run.sh` waits (up to `SETTLE_S`) until:
- no page-level burn alert is firing;
- the latency 5 min ratio is under 1 %;
- the cause rules are gone;
- the processor isn't paused.

Otherwise it marks the run `REFUSED_NOT_SETTLED`. Alerts already firing in the first minute of a run are recorded as `carried` and left out of the counts.

Matrix: 4 cells x 3 repeats = 12 runs, with the order rotated each repeat. A run takes about 26 min, so the whole thing is about 5 h 30 min, plus the settle waits.

| Env knob | Default | What it does |
| --- | --- | --- |
| `CELLS` | `quiet cpu-busy lag-pause slow-ingest` | which cells |
| `REPEATS` | 3 | runs per cell |
| `SETTLE_S` | 900 | max wait for the burn alerts to clear before a run |
| `GAP` | 20 | seconds between runs |
| `CHAOS_PREFLIGHT_S` | 60 | the runner's preflight |
| `PROM_URL` | `http://localhost:19090` | Prometheus for the settle checks |
| `RESULTS_NAME` | `i14-<date>` | results folder |
| `EP_KUBE_CONTEXT` | `k3d-eventpulse` | kube context |
| `DRY_RUN` | 0 | 1 = print the plan only |

## 3. Instrumentation needed

Nothing new. These already exist:

- Prometheus: `ALERTS` (with the cause rules' `style` label and the burn alerts' `slo` / `severity` labels), `prometheus_rule_group_rules`.
- The SLO recording rules: `slo:sli_error:ratio_rate5m` / `_rate1h` for ingest-latency, freshness and ingest-availability.
- ingest-api: `http_server_requests_total`, `http_server_request_duration_seconds_bucket`.
- Freshness probe: `ep_freshness_seconds_bucket{path="mv"}`, `ep_freshness_probe_timeouts_total`.
- What the cause rules read: `container_cpu_usage_seconds_total`, `container_memory_working_set_bytes`, `container_spec_memory_limit_bytes`, `kafka_consumergroup_lag`, `kube_pod_container_status_restarts_total`, `container_cpu_cfs_*`, `kube_deployment_*`.

Changes for I14 (tooling only):

- **ADDED BY I14** `chaos/experiments/I14-alert-styles-cpu-busy.yaml`, `I14-alert-styles-lag-pause.yaml` and `I14-alert-styles-slow-ingest.yaml`.
- `I14-alert-styles.yaml` is now 20 min with the rules at 30 s. Its steady state is the 1 min error, latency-bad and freshness-bad checks. It records alerts by style, pending alerts, the latency and freshness burn windows, ingest p99, processor CPU and lag.

## 4. Grafana panels

| # | Panel | Query ([w] = $__rate_interval) | What it shows |
| --- | --- | --- | --- |
| 1.1 | Cause alerts firing | `count by (alertname) (ALERTS{alertstate="firing",style="cause"})` | the cause style |
| 1.2 | Burn-rate alerts firing | `count by (alertname, slo) (ALERTS{alertstate="firing",alertname=~"ErrorBudget.*"})` | the symptom style |
| 1.3 | What users got | 1 min error, latency > 50 ms and freshness > 5 s ratios | the ground truth |
| 2.1 | Latency burn windows | `slo:sli_error:ratio_rate5m/_rate1h{slo="ingest-latency"}` vs 0.144 | when the page can fire |
| 2.2 | Freshness burn windows | the same for freshness | why lag-pause doesn't page |
| 2.3 | Alerts pending | `count by (alertname, style) (ALERTS{alertstate="pending"})` | conditions waiting out `for:` |
| 2.4 | Pod CPU | `topk(5, sum by (pod) (rate(container_cpu_usage_seconds_total{namespace="ep-app",container!=""}[w])))` vs 0.8 | the CPU cause |
| 2.5 | Consumer lag | `sum by (consumergroup) (kafka_consumergroup_lag)` vs 10 000 | the lag cause |
| 2.6 | Ingest p99 | `histogram_quantile(0.99, ...)` | the harm no cause sees |
| 3.1 | Memory vs limit | `container_memory_working_set_bytes / container_spec_memory_limit_bytes` | the memory cause |
| 3.2 | Host CPU busy | `1 - avg(rate(node_cpu_seconds_total{mode="idle"}[w]))` | the laptop |
| 4.1 | Canary lost | `increase(ep_canary_lost_total[5m])` | must stay 0 |
| 4.2 | Restarts | `increase(kube_pod_container_status_restarts_total{namespace=~"ep-.*"}[w]) > 0` | must stay 0 |
| 4.3 | Cause rules loaded | `sum(prometheus_rule_group_rules{rule_group=~".*chaos-cause-alerts.*"})` | loaded only during a run |

## 5. Run it

```bash
cd loadtests/k6/stage-7/I14
DRY_RUN=1 ./run.sh                                               # (a) the plan
CELLS="slow-ingest" REPEATS=1 RESULTS_NAME=i14-trial ./run.sh    # (b) trial, ~26 min, never quoted
./run.sh                                                         # (c) the experiment, ~5 h 30 min
```

To watch during a run, in another terminal:

```bash
make chaos-note TEXT="what I see"
```

Results go to `results/<name>/`:

- `summary.tsv`, one row per run:
  - alerts carried over from earlier runs;
  - the cause alerts that fired, how many, the first one after the fault, and their total firing minutes;
  - the pages and tickets, and the first page after the fault;
  - seconds of errors, latency-bad and freshness-bad, and whether users were hurt (>= 60 s in total);
  - the peaks of the burn windows, p99, processor CPU and lag;
  - k6 counts, the audit, budgets.
- `runs.tsv` (REFUSED_NOT_SETTLED marks a run skipped because burn alerts hadn't cleared), `env.txt` (the rules' version, the burn state at the start).
- `runs/<testid>.json` with `.k6.json`, `.row.json`, `.out` and `.log` next to it.

## 6. What this script changes on my machine

- **A PrometheusRule** `chaos-cause-alerts` in ep-observability from 30 s to the end of each run (the runner deletes it). Its alerts are `severity: none`, so Alertmanager routes them to the blackhole.
- **cpu-busy:** an ephemeral debug container with 4 busy loops in the processor pod for 6 min.
- **lag-pause:** the KEDA `paused-replicas: 0` annotation on the processor's ScaledObject for 5 min.
- **slow-ingest:** `tc netem delay 100ms 10ms` on the ingest-api pods' egress to the Kafka brokers, via an ephemeral container (`--profile=netadmin`), for 12 min. It's removed at the end, on abort or Ctrl-C.
- **A real page:** slow-ingest is expected to fire ErrorBudgetFastBurn (ingest-latency), which is delivered to webhook-sim's `/alerts/page` locally.
- Revert: the runner, at the end and on abort, Ctrl-C or error. If a run crashes, run `make chaos-revert-all`, then check `kubectl -n ep-observability get prometheusrule chaos-cause-alerts` is gone.
- One tenant (`chaos-...`) per run, and the chaos lock during each run.
- No sudo, sysctl or host iptables.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-7/I14 - Alert styles.json`](../../../../infra/observability/dashboards/stage-7/I14%20-%20Alert%20styles.json). Import it (Dashboards -> New -> Import) and pick the in-cluster Prometheus as `ds`. Zoom to a run's window from `runs.tsv`.

Read it in this order:

1. Row 1: which style fired, and were users hurt at that moment?
2. Row 2: why did it fire or not (the windows, the causes)?
3. Row 3: resources.
4. Row 4: was the run clean?

For each alert I ask: would a person woken by it have had something to do?
