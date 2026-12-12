# Runbook: a chaos game day (S7-F10)

How to run the experiments in `chaos/experiments/` safely. The suite (runner, injectors, recording) is described in
[chaos/README.md](../../chaos/README.md); the results go to [docs/chaos-report.md](../chaos-report.md).

## Before the day

1. **Predictions first.** Fill in `chaos/predictions.md` (the three failures you expect to hurt most, with MTTD and
   MTTR guesses and the reasoning) and commit it. Do this before any run.
2. **The framework works.** `make chaos-self-test` passes on this cluster. Add `NODES=1` once per cluster to cover
   the node injectors.
3. **Review each experiment you will run** for this environment:
   - targets and selectors exist (`kubectl get pods -l …`);
   - rates fit the machine;
   - Helm value paths are valid (`helm template` with the override);
   - the abort conditions are the ones you would act on by hand.

   Then set `status: ready` and check it with `make chaos-validate`.
4. **Dry run.** `make chaos EXP=<id> DRY_RUN=1` shows the schedule, each fault's scope and the checks. Read it.
5. **Pick a window.**
   - Local: nothing else heavy runs on the laptop: the load, the recovery and the audit drain need head-room.
   - Cloud: the environment's `expires_at` must leave the run + 1 h (`make cloud-extend`).

## Roles (even when one person plays them all)

- **Operator:** starts and stops runs, the only one who types `make chaos`.
- **Observer:** watches the dashboards (SLO, Kafka, the component under test) and Alertmanager, and writes what they
  see with `make chaos-note TEXT="…"`.
- **Human action:** anything someone had to do to recover: `make chaos-note TEXT="…" HUMAN=1`. The report has a
  column for it; a "no" there is part of the hypothesis.

## During a run

- One experiment at a time: the lock (`default/chaos-lock`) refuses a second.
- **Stop at once** (Ctrl-C) if you see anything the abort conditions don't cover: real users, a namespace outside
  the blast radius degrading, the laptop swapping. Ctrl-C reverts every fault, last first.
- Don't "help" the system recover during a run unless you record it as human action: the MTTR would lie.
- The runner records what it measures; record what you *see* (which dashboard showed the cause first, what was
  confusing) as notes.

## If the runner crashed or a revert failed

The run prints `SOME REVERTS FAILED`, or the runner was killed:

1. `make chaos-revert-all`: replays every revert the lock still holds, then sweeps leftovers by label
   (`chaos.eventpulse/run`): rules, cordoned nodes. It is idempotent: run it again after fixing a cause.
2. Faults inside pods revert themselves at their deadline (the run's length + 5 min). You can also delete the pod,
   or wait for the deadline.
3. A `values-override` that could not be rolled back: `helm history <release> -n <ns>`, then
   `helm rollback <release> <revision>` (the revision before the description "chaos run …").
4. A node stopped on k3d: `docker start k3d-eventpulse-agent-<n>`. In the cloud: `aws ec2 start-instances`.
5. Check the steady state by hand (SLO dashboard green, lag back, `make k8s-smoke`) before the next run.

## After each run

- `make chaos-report` (also done after every `make chaos`); commit `chaos/results/<id>/<run>.json` and the report.
- A refuted hypothesis is a finding, not a failure. Write the fix into the experiment file's `fixes:` (what +
  commit), rerun the experiment after the fix, and keep both runs.
- A run that burned more than 5 % of an error budget, or lost an acknowledged event, gets a postmortem
  (`docs/runbooks/incident-response.md`, step 11).

## Never

- A context not on the allow-list (the runner refuses; don't widen `CHAOS_CONTEXTS` to make a run start).
- `kube-system`, or a node of the control plane (refused).
- Two experiments at once, or an experiment during a deploy (`make k8s-deploy`) or a rollout audit.
- The cloud `demo` environment while someone is looking at it.
