# I13 Infrastructure drift

Why this experiment and what I expect: see [notebook/stage-7/experiments/I13/Explanation.md](../../../../notebook/stage-7/experiments/I13/Explanation.md)

## 1. Run the cluster

**Cloud only, and billed by the hour.** Everything runs against the `cloud-test` environment (AWS, ap-south-1, `deploy/terraform/envs/cloud-test`):

```bash
make cloud-up HOURS=4      # creates cloud-test, initialises Terraform (backend.hcl), deploys, smoke-tests; sets the expiry
# ... the runs ...
make cloud-down            # destroys it and runs the leak check
```

Before a run I check:

- `terraform -chdir=deploy/terraform/envs/cloud-test plan -detailed-exitcode` is clean (exit 0). `run.sh` checks it again before every run;
- the kube context `eventpulse-cloud-test` reaches the cluster, the canary runs, and there is no `default/chaos-lock`;
- my shell has AWS credentials (`aws sts get-caller-identity`) that may tag instances and run Terraform.

There's no k6 load: the canary sends events the whole time.

## 2. Run configuration

The variable is **what changes the infrastructure behind Terraform's back**, and what Terraform does about it.

| Cell (`CELLS`) | Experiment file | Fault (at 1 min of a 10 min run) |
| --- | --- | --- |
| `drift-server` | `chaos/experiments/I13-terraform-drift.yaml` (catalog) | tag `chaos-drift=<run>` added by hand to the k3s server (an `aws_instance` in the state) |
| `drift-agent` | `I13-terraform-drift-agent.yaml` | the same tag on a node made by an autoscaling group (Terraform manages the group, not its instances) |
| `interrupt-5s` | `I13-terraform-interrupt-5s.yaml` | `terraform apply -replace=module.spot.aws_launch_template.this` killed (SIGKILL) after 5 s |
| `interrupt-20s` | `I13-terraform-interrupt-20s.yaml` | the same, killed after 20 s |

**`run.sh` runs `terraform plan` around each run** (`-json -detailed-exitcode -lock-timeout=0s`; exit 0 = clean, 2 = changes, 1 = error):

| Plan | When | What it tells me |
| --- | --- | --- |
| before | right before the run | must be clean, else the run is skipped (`REFUSED_NOT_CLEAN`) |
| during | 1 min after the fault | what Terraform sees: drift, changes, a lock error |
| after | after the runner's revert | whether the revert left things clean |
| final | only if "after" wasn't clean, after `run.sh`'s repair | whether a force-unlock + apply fixed it |

The runner's reverts:
- **drift cells:** it removes the tag with the AWS CLI.
- **interrupt cells:** it runs `terraform apply` to completion. That fails if the lock is stale.

**The repair** (`FORCE_UNLOCK=1`, the default) is what a person would do by hand: `terraform force-unlock -force <lock id>` from the plan's error, then `terraform apply -auto-approve`. It's recorded in the row. `FORCE_UNLOCK=0` stops the script there instead.

`run.sh` also counts the environment's launch templates before and after each run: a leftover one is a leak.

The steady state is the ingest availability SLI (5 min) <= 0.1 % and no canary loss. No alert is expected.

Matrix: 4 cells x 3 repeats = 12 runs, with the order rotated each repeat. A run takes about 15 min, so the whole thing is about 3 h of cloud-test.

| Env knob | Default | What it does |
| --- | --- | --- |
| `CELLS` | `drift-server drift-agent interrupt-5s interrupt-20s` | which cells |
| `REPEATS` | 3 | runs per cell |
| `FORCE_UNLOCK` | 1 | 1 = repair a stale lock / unfinished apply and go on; 0 = stop |
| `GAP` | 30 | seconds between runs |
| `CHAOS_PREFLIGHT_S` | 60 | the runner's preflight |
| `RESULTS_NAME` | `i13-<date>` | results folder |
| `EP_KUBE_CONTEXT` | `eventpulse-cloud-test` | kube context |
| `DRY_RUN` | 0 | 1 = print the plan only |

## 3. Instrumentation needed

Nothing new in the services. Terraform's own output is the main record: the plan JSON (`resource_drift`, `change_summary`, error diagnostics with the lock ID). Prometheus (in the cloud cluster) gives the cluster's side: `slo:sli_error:ratio_rate5m`, `ep_canary_lost_total`, `kube_node_status_condition`, `kube_node_info`, `kube_pod_status_ready`, `node_cpu_seconds_total`, `node_memory_MemAvailable_bytes`, `kube_pod_container_status_restarts_total`, `ALERTS`.

Changes for I13:

- **ADDED BY I13** the `role` parameter of the `terraform-drift` injector (`chaos/injectors/terraform.ts`): `k3s-server` or `k3s-agent` picks which instance gets the tag. Without it the injector took whichever instance AWS listed first, so the result depended on luck. There's a parameter test in `chaos/injectors/injectors.spec.ts`.
- **ADDED BY I13** `chaos/experiments/I13-terraform-drift-agent.yaml`, `I13-terraform-interrupt-5s.yaml` and `I13-terraform-interrupt-20s.yaml`.
- `I13-terraform-drift.yaml` now uses the real region (ap-south-1) and `role: k3s-server`, has the canary check and abort, and records ready nodes.

## 4. Grafana panels

| # | Panel | Query ([w] = $__rate_interval) | What it shows |
| --- | --- | --- | --- |
| 1.1 | Ingest availability SLI | `slo:sli_error:ratio_rate5m{slo="ingest-availability"}` | users unaffected? |
| 1.2 | Canary lost | `increase(ep_canary_lost_total[5m])` | must stay 0 |
| 1.3 | Ready nodes | `sum(kube_node_status_condition{condition="Ready",status="true"})` | nodes kept |
| 2.1 | Nodes in the cluster | `count(kube_node_info)` | a node added or lost |
| 2.2 | Pods not ready | `sum by (namespace) (kube_pod_status_ready{namespace=~"ep-.*",condition="false"})` | workloads unaffected? |
| 3.1 | Node CPU busy | `1 - avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[w]))` | the nodes |
| 3.2 | Node memory available | `node_memory_MemAvailable_bytes` | the nodes |
| 4.1 | Restarts | `increase(kube_pod_container_status_restarts_total{namespace=~"ep-.*"}[w]) > 0` | must stay 0 |
| 4.2 | Firing alerts | `count by (alertname) (ALERTS{alertstate="firing",severity=~"page\|ticket"})` | none expected |

## 5. Run it

```bash
cd loadtests/k6/stage-7/I13
DRY_RUN=1 ./run.sh                                               # (a) the plan, free
CELLS="drift-server" REPEATS=1 RESULTS_NAME=i13-trial ./run.sh   # (b) trial, ~15 min, billed, never quoted
./run.sh                                                         # (c) the experiment, ~3 h, billed
```

To watch during a run, in another terminal:

```bash
aws ec2 describe-instances --region ap-south-1 --filters Name=tag-key,Values=chaos-drift --query 'Reservations[].Instances[].InstanceId'
make chaos-note TEXT="what I see"
```

Results go to `results/<name>/`:

- `summary.tsv`, one row per run:
  - the plan before;
  - the plan during: exit, drift seen and on which address, changes planned, lock error, how long it took;
  - the plan after: exit, lock error, changes; whether a person would have been needed;
  - unlocked, repaired, the repair's apply exit, the final plan;
  - launch templates before and after;
  - errors, what the injection and revert did, the runner's revert and human actions, canary loss.
- `runs.tsv` (REFUSED_NOT_CLEAN marks a run skipped because the plan before wasn't clean), `env.txt` (Terraform and AWS CLI versions, instances by role, launch templates).
- `runs/<testid>.json` with `.plan-{before,during,after,final}.jsonl`, `.plans.json`, `.unlock.log`, `.apply.log`, `.row.json`, `.out` and `.log` next to it.

## 6. What this script changes on my machine (and in AWS)

- **AWS tags:** `aws ec2 create-tags` / `delete-tags` of `chaos-drift` on one cloud-test instance (the runner).
- **Terraform apply:** `terraform apply -replace=module.spot.aws_launch_template.this` killed after 5 or 20 s (the runner). The launch template is deleted and created again; the spot group points at the new one. A kill can leave a stale lock file in the S3 state bucket and a half-done replacement.
- **Repair (FORCE_UNLOCK=1):** `terraform force-unlock -force <id>` and `terraform apply -auto-approve` on cloud-test. This changes real AWS resources to match the code.
- **Plans:** 3-4 `terraform plan` per run (read-only, each takes the state lock for a moment).
- **Cost:** cloud-test runs for the whole experiment. `make cloud-down` afterwards; the expiry set by `make cloud-up HOURS=...` is the safety net.
- One chaos lock during each run. No sudo, sysctl or iptables on the laptop.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-7/I13 - Infrastructure drift.json`](../../../../infra/observability/dashboards/stage-7/I13%20-%20Infrastructure%20drift.json). Import it into the cloud-test Grafana (Dashboards -> New -> Import) and pick its Prometheus as `ds`. Zoom to a run's window from `runs.tsv`.

Read it in this order:

1. `summary.tsv` first: what Terraform saw and what it took to get clean.
2. Row 1: did users notice?
3. Row 2: did a node or pod change?
4. Rows 3-4: was the run clean?
