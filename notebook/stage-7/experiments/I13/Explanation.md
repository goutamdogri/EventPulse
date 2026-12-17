# I13 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to know what my Terraform setup does when reality and the code disagree:

- whether a hand-made change is caught by `terraform plan`, and whether that depends on what was changed (a managed instance vs a node of an autoscaling group);
- what a killed apply leaves behind: a lock, partial state, broken or orphaned resources;
- what it takes, in steps a person has to do, to get back to a clean plan.

Then I can say how far "the code is the truth" holds for cloud-test, what a drift check would and wouldn't catch, and what belongs in the runbook for an interrupted apply.

## Hypothesis

Manual changes cause drift that Terraform reverts or breaks on; an interrupted apply leaves partial state; a forgotten destroy leaks cost.

The mechanism I think is behind it:

- **Drift:** plan refreshes managed resources and proposes to undo hand changes. It sees nothing it doesn't manage.
- **Interrupted apply:** a SIGKILL leaves the S3 lock and whatever part of the replacement had already happened.

The forgotten destroy isn't tested here (the budget alarm's job).

## Predictions (written before the run)

cloud-test has about 40 resources in its state (budget 16, network 11, storage 6, cluster 4, two node groups 2 each, tags 1). Refreshing them at Terraform's default parallelism of 10 takes ~10-25 s, and a full plan ~20-60 s. The launch template has no `create_before_destroy`, so `-replace` destroys it first.

1. **drift-server: seen, and reverted cleanly.**
   - The plan during exits 2 with 1 `resource_drift` on `module.cluster.aws_instance.server` and an in-place update (`0+/1~/0-`) that removes the tag.
   - After the runner deletes the tag, the plan after is clean (exit 0). No person needed, no repair.
   - Nothing in the cluster changes: ready nodes and the SLI stay flat.
2. **drift-agent: not seen at all.** The plan during exits 0 with no drift, because the node is the autoscaling group's, not Terraform's. After the revert it's still clean. The hand change existed for 10 min, and no plan would have told anyone.
3. **interrupt-5s: a stale lock, nothing else.**
   - At 5 s Terraform is still refreshing, so no resource has changed yet. But SIGKILL leaves the S3 lock.
   - The plan during exits 1 with a lock error in all 3 runs. The runner's revert (`terraform apply`) fails on the same lock, so the run records a revert failure / human action.
   - The plan after has a lock error (`human_needed` true). The repair (force-unlock + apply) has nothing left to change, and the final plan is clean.
   - Launch templates: the same count before and after.
4. **interrupt-20s: a stale lock, and sometimes a half-done replacement.**
   - At 20 s the refresh is probably done, and the kill lands around the destroy/create of the template.
   - I predict a lock error in the plan during in all 3 runs. After the force-unlock, the apply finishes the replacement (`changes_after` with 1 add in the runs where the old template was already destroyed).
   - In at most 1 of 3 runs, a template created right before the kill isn't in the state. The repair creates another, so the template count after is one more than before: an orphan.
   - I'm only about 50 % sure where the kill lands. If the refresh takes longer than 20 s, this cell looks like interrupt-5s.
5. **All cells:** no effect on the running system (the SLI flat, ready nodes unchanged, canary lost 0). Tags and launch templates don't touch running instances, and nothing scales during the 10 min.

## Setup (planned)

| Item | Value |
| --- | --- |
| Environment | cloud-test (AWS ap-south-1, `deploy/terraform/envs/cloud-test`), made by `make cloud-up`; k3s server = `module.cluster.aws_instance.server`, stateful and spot nodes from autoscaling groups with launch templates (`module.{stateful,spot}`), state in S3 with `use_lockfile = true` |
| Fault | at 1 min of a 10 min run: tag `chaos-drift` on the server or on an agent node (aws CLI); or `terraform apply -replace=module.spot.aws_launch_template.this` SIGKILLed after 5 or 20 s |
| Cells | drift-server, drift-agent, interrupt-5s, interrupt-20s |
| Plans | `terraform plan -json -detailed-exitcode -lock-timeout=0s` before (must be clean), 1 min after the fault, after the runner's revert, and after run.sh's repair (force-unlock + apply) when needed |
| Load | none from k6; the canary sends events throughout |
| Steady state | ingest availability SLI (5 min) <= 0.1 %, no canary loss; recover_within 600 s |
| Matrix | 4 cells x 3 repeats = 12 runs, rotated, ~15 min a run, ~3 h of cloud-test |
| Dashboard | [I13 - Infrastructure drift.json](../../../../infra/observability/dashboards/stage-7/I13%20-%20Infrastructure%20drift.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. `loadtests/k6/stage-7/I13/run.sh` runs the chaos runner once per (cell, repeat) after a clean plan, with plans during and after it. It flattens the plans, the repair and the runner's record into a `summary.tsv` row.
2. Every run is measured. There are no probe runs.
3. For each cell I report, over 3 repeats:
   - the plan during: exit, drift, changes, lock error;
   - the plan after: exit and what a person had to do;
   - whether the repair worked;
   - launch templates before and after;
   - any effect on the cluster (ready nodes, SLI, canary).
4. Discard criteria, decided now:
   - a plan before that isn't clean (skipped as REFUSED_NOT_CLEAN);
   - an AWS API error unrelated to the fault (throttling, credentials);
   - the injection itself failing (no instance with that role, terraform not initialised);
   - something else changing the environment during the run (a scale event of a group, an instance refresh).
5. A run counts against the hypothesis if:
   - drift-server's plan doesn't show the drift;
   - an interrupt leaves neither a lock nor any change to finish.

   I'll also note it if drift-agent's change shows in a plan (that would mean Terraform manages more than I think), and any orphan resource after the repair.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
