# Runbook: roll back a release (S7-F7)

When: a deploy made things worse and the pipeline did not roll it back by itself. Examples: the bake passed but a
problem showed up later (a memory leak, see the `leak` mode of the rollback drill), a deploy done by hand without
`make k8s-deploy`, or the automatic rollback failed. CD rolls back automatically when the rollout stalls or the smoke
or bake fails (`scripts/k8s/deploy.sh`, design in [ci-cd.md](../design/ci-cd.md)).

Rollback means **the previous digest**. Image tags are immutable (`sha-<git sha>`), deploys pin digests, and nothing
ever deploys `latest`, so the previous revision of a release runs exactly the bytes it ran before.

## 1. Decide quickly

- Did the problem start with a deploy? Compare the deploy annotations on the dashboards (tag `deploy`) with the
  start of the symptom, and `count by (service, version) (ep_build_info)` in Prometheus: which version each pod runs.
- When in doubt, roll back first and investigate after: a rollback is cheap and safe (expand / contract, below).

## 2. Roll back

Contexts: `k3d-eventpulse` locally; the cloud context in the cloud (`CLOUD_TEST_KUBE_CONTEXT`).

```bash
# what changed and when: every release of ep-app with its revision, chart and image tag
helm --kube-context k3d-eventpulse list -n ep-app
helm --kube-context k3d-eventpulse history ingest-api -n ep-app
```

**One service** (most cases):

```bash
helm --kube-context k3d-eventpulse rollback ingest-api -n ep-app --wait --timeout 5m          # to the previous revision
helm --kube-context k3d-eventpulse rollback ingest-api 7 -n ep-app --wait --timeout 5m        # to revision 7
```

**The whole release** (every service a deploy changed): either roll each release back to the revision it had before
the deploy (the deploy's `releases-before.json` in `.run/k8s/deploy/<run>/` or the workflow artifact lists them), or
deploy the previous version again, pinned by its digests. The second is what to do when many releases changed:

```bash
make k8s-deploy VERSION=sha-<previous>        # resolves the previous version's digests, smoke + bake as usual
```

In CI: run the `deploy` workflow by hand (`workflow_dispatch`) with `version` = the previous version (the last green
deployment of the environment is on the repository's Deployments page, its payload holds the digests).

**A release stuck mid-way** (a cancelled job left `helm status` at `pending-upgrade`, and Helm answers "another
operation (install/upgrade/rollback) is in progress"): delete the stuck revision's record, then roll back as above.
The pods are untouched; only Helm's bookkeeping of the interrupted revision goes.

```bash
kubectl --context k3d-eventpulse -n ep-app get secret -l owner=helm,name=ingest-api,status=pending-upgrade
kubectl --context k3d-eventpulse -n ep-app delete secret -l owner=helm,name=ingest-api,status=pending-upgrade
helm --kube-context k3d-eventpulse rollback ingest-api -n ep-app --wait --timeout 5m
```

Old pods keep serving while new ones are not Ready (`maxUnavailable: 0` + readiness), so a stalled rollout is not
an outage; do not delete the old ReplicaSet by hand.

## 3. Migrations: no down-migrations, ever

Every schema change is **expand / contract** (plan, cross-cutting decision "Schema and DB changes during rollouts"):

- a release may only **add**: new tables, new nullable or defaulted columns, new indexes (concurrently), new optional
  Avro fields with defaults (the registry's compatibility policy enforces it, S3-F7);
- a **removal** (drop a column, a table, a field) ships one release **after** the last release that used it.

So the previous version always works against the current schema, and a rollback never needs a down-migration:
`helm rollback` re-runs no migration Job (the `ep-jobs` hooks are `pre-install,pre-upgrade` only) and the new tables or
columns simply stay unused. ClickHouse migrations (`clickhouse/migrations`) follow the same rule.

If a release broke the rule (it dropped or renamed something the previous version needs), a rollback will not help:
roll **forward** with a fix that restores what was removed, and record it in a postmortem.

## 4. Verify

```bash
make k8s-smoke                                  # end to end through the edge
make k8s-status                                 # pods ready, restarts, lag
```

- `ep_build_info` reports the previous version on every pod; the burn-rate alerts resolve; the canary's
  `ep_canary_lost_total` does not grow.
- Annotate Grafana (the script does it automatically; by hand: Dashboards, Ctrl+click on the graph) with "rollback
  of <version>: <reason>".

## 5. After

- Keep the bad version out of the pipeline: the next green `ci` run on `main` deploys again. Revert the commit (or fix
  forward) before merging anything else.
- Record the rollback: the workflow run, the deploy record (`.run/k8s/deploy/<run>/deploy.json` or the artifact),
  time to detect, time to roll back. If customers noticed, write a postmortem (S7-F11).

## Escalation

The release owner first; if the rollback itself fails (Helm errors, pods of the previous version crash), page the
on-call platform owner: the cluster or the data plane may be the problem, not the release.
