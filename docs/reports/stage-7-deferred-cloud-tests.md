# Stage 7: what is left to run (the checklist for the run session)

Stage 7 was built on a laptop that could not run the whole system under load. Everything is built, and verified as far
as unit tests, renders, linters and the small integration suites reach. What remains are **runs**. This file lists
them in the order to do them, with the command, what passing looks like, and where to record the result.

The plan's Appendix A (cloud-only tests) is part 3, copied as it was at the close-out
([docs/plans/stage-7-server-build-plan.md](../plans/stage-7-server-build-plan.md#appendix-a-deferred-cloud-only-tests-run-in-the-later-cloud-session)).

## 1. Exit criteria (PRD section 12) at the close-out

| Exit criterion | Built | Proved so far | Still to run (section) |
| --- | --- | --- | --- |
| One-command local deployment; one-command cloud create and destroy, with budget alarms and a clean leak check | `make k8s-up` / `k8s-down`; `make cloud-up` / `cloud-down`, budgets, `cloud-leak-check` (8a, 8b) | `make k8s-up` + smoke on k3d (3a, 3b); Terraform `validate`, `tflint`, `terraform test` with mocks; script tests | `k8s-up` from a clean machine (2.1); every cloud run (3) |
| Zero-failure rolling deploy under load, verified by the audit | `make rollout-audit`, `rollout-config-check` R1-R8, negative control (9) | config check on every environment (CI) | 2.3; again in the cloud (3) |
| Graceful shutdown proven for API and consumers | `packages/lifecycle`, preStop, grace periods (1b, 3b) | `tests/lifecycle`: SIGTERM under load, handover of every consumer (1b) | stamped report and G34 (2.2) |
| HPA and KEDA working; the I11 pathologies understood and documented | HPA, KEDA, render guard, `docs/design/autoscaling.md` (6a-6c) | HPA scale-up / down and KEDA lag tests on k3d (6a, 6b: scale-up partly over target, see 6b.3) | I11 (2.6); HPA with real nodes (3) |
| Dashboards, traces and logs cover the whole path; one trace follows an event end to end | standard metrics, OTel through Kafka headers, Loki, Stage 7 dashboards (2a-2c) | `observability-int`: trace e2e, dashboards no-data (2b, 2c) | in `make test-all` (2.2) |
| SLOs and burn-rate alerts defined and unit tested; each paging alert fired in chaos tests | `slo.yaml`, generated rules, routing, canary (4a, 4b) | `promtool test rules`, routing tests, runbook check (CI) | each page fired by a chaos run (2.6) |
| Experiments I1-I14 recorded with hypotheses, MTTD, MTTR and fixes | 14 templates, runner, injectors, report (10) | runner unit tests, validation of every template | the self-test (2.5), then the game days (2.6) |
| Runbooks for each paging alert | `docs/runbooks/*.md`, `make slo-check` | runbook check (CI) | none |
| A blameless postmortem | template, tools, process (11) | tool unit tests | the first real failure (2.7) |
| Repo tagged `stage-7-complete` | | | after everything above (2.8) |

## 2. Runs, in order

Each one is "local or a big machine". The laptop could not run them; a cloud VM with 16 vCPU / 32 GB running k3d is
enough. Keep [docs/postmortems/working-notes.md](../postmortems/working-notes.md) open the whole time: write a line
whenever something fails or surprises you.

### 2.1 The cluster from a clean machine

```bash
make k8s-down; make k8s-up && make k8s-status && make k8s-smoke
```

Passing means the cluster comes up with one command, the smoke passes, and no pod restarts. Record the time and RAM
in `docs/design/deployment.md` (RAM measured on k3d).

### 2.2 `make test-all`, then the guarantees

```bash
make test-all
```

This runs the compose suites plus the Stage 7 suites that run locally: lifecycle, observability, edge, rules
multi-engine, config docs, metrics lint. It refreshes every stamped report in `docs/generated/test-reports/`, which
have been stale since step 7a. Run `make autoscaling-int` separately on k3d (about 40 min). After it passes:

1. Check these suites passed and wrote their reports:
   - `lifecycle-e2e` (new: G34, G35);
   - `rules-e2e` (G36: the `partitioned` cases, which passed on 2026-12-07 under their old ids `S7-F4.*`).
2. Move the claims of section 4 into `docs/delivery-guarantees.md`:
   - add `'lifecycle-e2e'` to `REQUIRED_SUITES` in `tools/guarantee-check/src/cli-config.ts`;
   - add a row for it in "How this is checked".
3. `make guarantees` must be green.
4. Remove `CD_ALLOW_STALE_GUARANTEES` (plan 7b.4).
5. Commit the reports.

### 2.3 Rolling deploy under load (step 9)

```bash
make rollout-audit-all   # about 2 h on k3d
```

`rollout-audit-all` runs every set below. Any one alone is `make rollout-audit COMPONENT=... ACTION=... RUNS=...`.

| Run | Passing means |
| --- | --- |
| `COMPONENT=ingest-api`, 5 runs | 5 consecutive clean API rollouts |
| `COMPONENT=consumers`, 3 runs | 3 clean consumer rollouts |
| `COMPONENT=all`, 3 runs | 3 clean all-component rollouts |
| `ACTION=delete-pod` (API, consumers) | a deleted pod costs no request |
| `ACTION=negative` | the negative control fails as expected |

- Record the results in `docs/reports/stage-7-rolling-deploy.md` (generated) and tick plan 9.4.
- **The first unclean run is the postmortem candidate (2.7).** Note its time.

### 2.4 Deploy and rollback drill (step 7b)

```bash
make k8s-deploy VERSION=<new tag>
make rollback-drill    # every bad mode
```

- Passing means every bad build is detected and rolled back in under 2 minutes.
- Record the detect and rollback times in plan 7b.4. `docs/generated/rollback-drill.json` is written.

### 2.5 Chaos framework self-test (step 10)

```bash
make chaos-self-test
```

- Passing means the abort fires and the target recovers. Tick plan 10.6, box 1.

### 2.6 Game days (the PRD's I1-I14)

Run them per [docs/runbooks/chaos-game-day.md](../runbooks/chaos-game-day.md). For each experiment:

1. Write the prediction (`chaos/predictions.md`).
2. Set `status: ready`.
3. Run `make chaos EXP=<id>`.
4. Then `make chaos-report`.

Passing means:

- every paging alert fired in at least one run (the SLO exit criterion);
- MTTD and MTTR recorded;
- the I11 pathologies described in `docs/design/autoscaling.md`.

Some experiments must also run in the cloud (part 3).

### 2.7 The postmortem (step 11.2)

Its subject is the first real failure from 2.3-2.6. Write it from the incident's window:

```bash
make incident-timeline FROM=<start-15m> TO=<end+15m> SAVE=.run/incident.md
make incident-budget SLO=<slo> FROM=... TO=...
```

1. Copy `docs/postmortems/TEMPLATE.md` and fill it with those numbers.
2. `make incident-actions FILE=...` (dry run). `CREATE=1` opens the GitHub issues, and only with your go-ahead.
3. Verify each action item.
4. `make postmortem-check` must pass.
5. Add the summary to `notebook/ops-notes.md` (the last self-test question).
6. Tick plan 11.4.

### 2.8 Close-out

1. CI green on the branch.
2. `make rollout-audit COMPONENT=all` once more.
3. Tick plan 12.4.
4. Tag `stage-7-complete` after the commit is approved.

## 3. Cloud-only tests (the plan's Appendix A)

| Done | Test | Why it needs the cloud | Built in |
| --- | --- | --- | --- |
| [ ] | `terraform plan` / `apply` / `destroy` of `cloud-test` and `demo` against AWS; no drift on a second plan | real provider | 8a, 8b |
| [ ] | Leak check after destroy finds nothing (including CSI volumes and LBs) | real account | 8b |
| [ ] | Budget alarm at $10 actually notifies; hard-cap action and Lambda stop tagged instances (rehearsal: `cap_dry_run` + `aws sns publish`, envs/account README) | real billing | 8b |
| [ ] | Auto-destroy workflow destroys an expired env (`make cloud-up HOURS=1`, wait for the hourly run) | real env | 8b |
| [ ] | GitHub OIDC roles: plan on a pull request, create / destroy from `cloud-env.yml`, the runner's temporary API rule opened and closed | real account + GitHub | 8b |
| [ ] | `make cloud-up` estimate vs the billed cost per hour (`make cloud-cost-report` the next day) | real bills | 8b |
| [ ] | Cost per session and per million events (Stage 8 preview) | real bills | 8b |
| [ ] | `deploy.yml` to `cloud-test` with smoke, bake and rollback | real cluster | 7b |
| [ ] | Rolling deploy under load in the cloud (S7-F5 again: real network, real DNS and LB timings): `make rollout-audit-all ENV=cloud-test EP_KUBE_CONTEXT=... EDGE_URL= PROM_URL=` | timings differ | 9 |
| [ ] | HPA scale-up times with real nodes; spot node interruption via the termination handler | real nodes | 6a, 8a |
| [ ] | Envoy behind the cloud edge (NodePort / LB), TLS listener | real edge | 5 |
| [ ] | Chaos re-runs where cloud behaves differently: I1, I2, I3, I5, I8, I11, I13 (per the stage-order decision) | real nodes, disks, network | 10 |

Also on GitHub, from plan 7a.4 and 7b.4:

- [ ] a full CI run on a pull request;
- [ ] `PUSH=1 make ci-gate-drill`;
- [ ] cache effectiveness;
- [ ] images in GHCR from a push to `main`;
- [ ] branch protection on `ci-ok`;
- [ ] the first `deploy` runs;
- [ ] the dev job's runtime and disk;
- [ ] the `cloud-test` environment and its secrets.

## 4. Guarantees to add after their tests pass (G34-G36)

Drafted at the close-out from tests that already exist and passed when they were built. Per the plan, they go into
`docs/delivery-guarantees.md` only once `make test-all` has passed them again and stamped their reports (2.2).

### G34 Graceful shutdown

- Claim: a SIGTERM never costs an acknowledged event or a half-finished request.
  - ingest-api under load answers every request with 202 (and the event is stored) or 503 `shutting_down`, resets no
    connection, and exits 0 within its deadline.
  - Every consumer (sink-clickhouse, processor, rule-engine, notifier) finishes and commits what it processed, leaves
    its group, and exits 0. The survivor takes over its partitions and every event is processed once.
- Conditions: the shutdown deadline (25 s) inside the grace period (40 s, the chart guardrail); one replica stopped at
  a time.
- Mechanism:
  - `packages/lifecycle`: readiness false first, `Connection: close`, idle connections closed, ordered shutdown
    phases with a deadline;
  - the micro-batcher drained before the producer disconnects;
  - consumers commit and the processor checkpoints before leaving the group;
  - `preStop` covers endpoint propagation ([ADR 0030](../adr/0030-probe-policy.md),
    [deployment.md](../design/deployment.md#why-zero-downtime-needs-several-cooperating-settings-step-9)).
- Proved by: [test: G34.sigterm-ingest] [test: G34.handover-sink] [test: G34.handover-processor] [test: G34.handover-rule-engine] [test: G34.handover-notifier]
- Not guaranteed:
  - a SIGKILL (OOM, a grace period shorter than the deadline): uncommitted records are re-read, so duplicates within
    G2, never loss;
  - requests that arrive at a pod Envoy still routes to after `preStop` (the rolling-deploy audit measures these).

### G35 Liveness never depends on a dependency

- Claim: cutting Postgres (PgBouncer) or ClickHouse never fails a liveness probe. `/healthz` stays 200 on every
  service. `/readyz` turns 503 only on the services that cannot work without that dependency, and every one is ready
  again once it is back, with nothing restarted.
- Conditions: the probes as rendered by the charts (the guardrail refuses a liveness path other than `/healthz`).
- Mechanism: `/healthz` does no I/O. Readiness checks that need I/O run in the background and `/readyz` reads their
  cached result ([ADR 0030](../adr/0030-probe-policy.md), [ops notes](../../notebook/ops-notes.md)).
- Proved by: [test: G35.liveness-pg] [test: G35.liveness-ch]
- Not guaranteed: a wedged event loop (that is what liveness exists for: the pod restarts); dependencies cut for
  longer than a test runs (the same mechanism, not measured).

### G36 The partition-parallel rule engine fires each transition once

- Claim: with 1 or 3 rule engines on 6 partitions, every alert transition and action is produced exactly once.
  Killing or stopping engines mid-stream causes no double fire and no missed fire. A paused owner's held write is
  fenced after its partitions move.
- Conditions: the claim table and its generation per partition (step 6c); `aggregates.out` keyed by tenant.
- Mechanism: per-partition ownership claimed with a compare-and-set that bumps a generation; every transition write
  checks the generation in the same transaction, so a zombie's write is rolled back
  ([ADR 0032](../adr/0032-partition-parallel-rule-engine.md)).
- Proved by: [test: G36.fence-cas] [test: G36.golden-1] [test: G36.golden-3] [test: G36.rebalance] [test: G36.zombie]
- Not guaranteed: order of transitions across tenants on different partitions (nothing depends on it).

### Operational claims proved by run reports, not test ids

`tools/guarantee-check` accepts only test ids, so these stay as reports linked from the plan's requirement coverage,
not G-claims:

- rolling deploy under load (`docs/reports/stage-7-rolling-deploy.md`, 2.3);
- automatic rollback (`docs/generated/rollback-drill.json`, 2.4);
- consumer replicas never above partitions (`helm unittest` render failure, CI);
- every page has a runbook and the burn-rate rules behave (`make slo-check`, `promtool test rules`, CI);
- every cloud resource is tagged and the budget alarms exist (`terraform test`, CI).
