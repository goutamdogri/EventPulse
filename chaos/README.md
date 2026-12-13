# chaos (Stage 7 step 10, S7-F10)

The chaos experiment suite. Each experiment states a hypothesis, the steady state it starts from, the faults and
when they are injected, the conditions that stop it early, and what is expected. A runner injects the faults,
aborts when it must, **always reverts**, and records the result. The report shows every experiment next to its
latest result and the predictions.

This plan builds the suite; running the PRD's experiments I1 to I14 is a game day of its own
([docs/runbooks/chaos-game-day.md](../docs/runbooks/chaos-game-day.md)).

```bash
make chaos-list                              # experiments, status, latest result
make chaos-validate                          # schema + injector checks + catalog complete + report current (CI)
make chaos EXP=I1-pod-kill DRY_RUN=1         # the plan of a run: schedule, scopes, checks; touches nothing
make chaos EXP=I1-pod-kill                   # one run
make chaos-note TEXT="restarted X by hand" HUMAN=1   # during a run: a human had to act
make chaos-revert-all                        # after a crashed run: undo everything it left
make chaos-self-test [NODES=1] [ONLY=net-delay,disk-fill] [KEEP=1]   # the framework against chaos-target
make chaos-report                            # docs/chaos-report.md
```

## Layout

| Path | What |
| --- | --- |
| `experiments/<id>.yaml` | One experiment. The I1–I14 files are the PRD catalog as templates (`status: not-run`). `self-test-*.yaml` are the runner's own tests. |
| `schema/experiment.schema.json` | The format (10.1). `chaos validate` adds checks the schema can't express: file name = id, faults inside the run, each injector's parameters, faults inside the blast radius. |
| `runner/` | The CLI (`cli.ts`), a run (`run.ts`), and the pure evaluation (`evaluate.ts`: steady state, aborts with `for`, MTTD, MTTR, budget, verdict). Also safety (`safety.ts`), the lock (`lock.ts`), Prometheus / Alertmanager access (`observe.ts`), the report (`report.ts`, golden-tested) and the self-tests (`selftest.ts`). |
| `injectors/` | One file per family; `registry.ts` lists them; `undo.ts` executes a revert. |
| `target/chart` | chaos-target: the throw-away pod the self-tests aim at (namespace `ep-chaos-test`). |
| `alert-styles/cause.yaml` | The cause-based alerts experiment I14 compares with the burn-rate alerts. |
| `results/<id>/<run>.json` | Every run (committed): verdict, MTTD, MTTR, budget, audit, timeline, alerts, samples, series snapshots, k8s events. |
| `predictions.md` | The three failures you expect to hurt most. Write it **before** running anything. |

## A run

1. **Refusals.** The runner refuses to start when:
   - the kube context is not on the allow-list (`CHAOS_CONTEXTS`, default `k3d-eventpulse,eventpulse-cloud-test`);
   - the experiment was not written for this environment, or an injector can't run in it;
   - a fault falls outside the blast radius (namespaces, `max_pods`, `max_nodes`, `cluster_wide`), or touches `kube-system`;
   - another run holds the lock (ConfigMap `default/chaos-lock`).
2. **Preflight.** The steady state must hold for `CHAOS_PREFLIGHT_S` (120) in a row.
3. **Load.** A run-scoped tenant gets k6 through the edge, as `make rollout-audit` does.
4. **Faults.** Every 5 s the runner checks the steady state, the abort conditions and Alertmanager's alerts. Each
   fault is injected at its `at`. Its revert is registered **before** the change and stored in the lock. A fault
   with a `duration` is reverted when that time is up.
5. **Revert.** Everything still applied is reverted, last first: at the end, on an abort, on Ctrl-C or SIGTERM, and
   on an error. Faults inside a pod (`tc`, `iptables`, a filled file, busy loops) run in an ephemeral debug container
   that reverts them itself at a deadline (the run's length + 5 min), so a SIGKILLed runner still leaves nothing
   behind for long. `chaos revert-all` replays the lock's reverts at any time.
6. **Recovery.** The runner waits until the steady state holds for `recover_window` (60 s), for at most
   `recover_within` × 1.5.
7. **Record.** The run records:
   - the audit: every 202 of the run's tenant is in ClickHouse;
   - the error budget consumed, from the SLO's own selectors in `deploy/observability/slo.yaml`;
   - MTTD: injection to the first expected alert, or to any page when none is expected;
   - MTTR: injection to the first sample after the last steady-state violation;
   - series snapshots, k8s events and the operator's notes.

   The result is written to `results/`, and the report is regenerated.

A verdict is **confirmed** when nothing contradicts the hypothesis. It is **refuted** when any of these happen:
- an expected alert is missing, or an unexpected page fires;
- recovery is too slow or never comes;
- acknowledged events are lost, or the audit doesn't drain.

It is **aborted** when an abort condition held, an injection failed, or the operator stopped the run.

## Injectors

All of them need only `kubectl`: no Chaos Mesh, no extra operator. Chaos Mesh is optional and not used; the reason
is in [docs/plans/stage-7-server-build-plan.md](../docs/plans/stage-7-server-build-plan.md), step 10.7.

| Injector | How | Revert |
| --- | --- | --- |
| `pod-kill` | `kubectl delete pod` (graceful, or `force: true`) | none: the controller replaces it |
| `node-drain` | `kubectl drain` (PDBs respected) | uncordon |
| `node-stop` | k3d: `docker stop` the node container; cloud: EC2 stop, or `mode: terminate` (spot) | docker start / EC2 start |
| `net-delay`, `net-loss` | `tc netem` in the pod's network namespace (ephemeral container, `--profile=netadmin`). With `to`, only towards those pods and their Services' ClusterIPs. | `tc qdisc del` (and at the deadline) |
| `net-partition` | `iptables` DROP or REJECT both ways towards `to` | rules deleted |
| `disk-fill` | `fallocate` on the target container's volume (`--profile=sysadmin --target`), by size or up to a percentage, capped by `max_size` | file deleted |
| `cpu-stress` | busy loops next to the pod | killed |
| `io-throttle` | O_DIRECT write loops on the volume (IO contention) | killed, files deleted |
| `values-override` | `helm upgrade --reuse-values --set …` | `helm rollback` to the revision before |
| `metric-label` | `METRICS_TENANT_LABELS=on`, high `TENANT_LABEL_MAX` | `helm rollback` |
| `deploy-bad` | a BAD_MODE ingest-api build (7b) through `scripts/k8s/deploy.sh` | `helm rollback` (unless the pipeline already did) |
| `scale`, `pause-consumer` | replicas; KEDA-scaled: `autoscaling.keda.sh/paused-replicas` | replicas / annotation before |
| `stop-component` | Prometheus / Alertmanager operator CR `replicas: 0`, or a Deployment / StatefulSet | replicas before |
| `alert-misroute` | the live Alertmanager config with pages routed to `blackhole` | secret data before |
| `alert-style` | `alert-styles/<style>.yaml` as a PrometheusRule | deleted |
| `terraform-drift`, `terraform-interrupt` | cloud only: a hand-made tag; an apply killed midway | tag removed / apply completed |

The debug image is `CHAOS_DEBUG_IMAGE` (default `nicolaka/netshoot:v0.13`): it is pulled by the nodes on first use.
