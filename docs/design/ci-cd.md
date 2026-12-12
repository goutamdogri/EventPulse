# CI/CD (Stage 7, S7-F7)

Step 7a builds the continuous integration below. Step 7b adds deployment, smoke test and rollback on top of it
(`.github/workflows/deploy.yml`, `scripts/k8s/deploy.sh`) and extends this document.

## Principle: every job is a make target

`.github/workflows/ci.yml` only installs tools and calls make. Each gate runs on a laptop exactly as CI runs it.

| CI job | Make target | Needs | Fails on |
| --- | --- | --- | --- |
| `lint` | `make ci-lint` | Node, shellcheck, Docker (actionlint image) | an oxlint error, `console.*` in service code, a type error in any workspace project, a shellcheck warning in `scripts/`, `deploy/`, `infra/`, a workflow problem (actionlint), a stale `services/*/CONFIG.md` |
| `unit` | `make test` | Node | a failing unit test |
| `integration` (×3) | `make ci-integration SUITE=redis\|postgres\|lifecycle` | Docker | a failing suite (list below) |
| `schema-check` | `node tools/schema-check/src/cli.ts check` + `fixtures` | Docker | an incompatible schema version; a fixture the policy judges wrongly |
| `rules` | `make ci-rules` | Node, Docker | stale `slo.generated.yml` / `docs/slo.md`, a page without a complete runbook, `promtool check` / `promtool test`, an Alertmanager route that goes to the wrong receiver |
| `charts` | `make ci-charts` | helm (+ unittest plugin), helmfile, kubeconform, trivy, Docker | `helm lint` (values schema), `helm unittest` (the guardrails: liveness on `/healthz`, preStop, PDB, partitions ≥ max replicas ...), kubeconform of the 4 environments, a CRITICAL `trivy config` finding, a secret in `deploy/`, `envoy --mode validate` |
| `terraform` | `make terraform-check` | terraform, tflint, trivy | `fmt -check`, `validate`, tflint, `terraform test` (mock providers), a CRITICAL `trivy config` finding |
| `images` (×16) | `scripts/k8s/images.sh`, `images-check.sh`, `images-scan.sh`, `images-sbom.sh` | Docker buildx, trivy, syft | over its size budget, root user, a start that needs a writable root filesystem, a fixable CRITICAL CVE or a baked-in secret without a dated exception in `.trivyignore.yaml` |
| `guarantees` | `make guarantees` | Node | a claim of `docs/delivery-guarantees.md` without a passing test in a current stamped report |

`make ci-local` runs every job that needs no infrastructure (lint, unit, rules, charts, terraform).

### Integration suites in CI

`scripts/ci/integration.sh` starts the same compose files as the developer loop (runtime group, Toxiproxy, the
3-broker Kafka project). A generated override drops the `cpuset` pins of the dev machine's 12 cores, because a runner
has 4. It writes throw-away env files where they are missing (`scripts/ci/env.sh`; never overwrites a developer's
files), migrates the test databases (core, shards, directory, ClickHouse), bootstraps the shard directory, registers
the schemas, creates the Toxiproxy proxies, then runs one suite:

| Suite | Contents |
| --- | --- |
| `redis` | `packages/ratelimit` (Lua vs oracle, lease, usage), limiter-bench smoke, `packages/cache` (L2, Toxiproxy cut), `packages/redis-ring` |
| `postgres` | admin-api (writes, outbox, SSRF guard), partition-maint, shard schema parity, `packages/shard-router` |
| `lifecycle` | `tests/lifecycle` (S7-F1): liveness independent of dependencies, SIGTERM under load, consumer handover |

Kafka runs 3 brokers, not the single broker the plan suggested: the topics are created with RF 3 by `kafka-init`, and
a second Kafka definition for CI would drift. A 16 GB runner has room for runtime + Kafka.

The long suites (stream-e2e, correctness, rules-e2e, sharding-int, migration-int, isolation-e2e,
observability-int, the k3d suites) stay local. Their Vitest reports are stamped with the commit and a hash of the
whole source tree, committed, and job `guarantees` fails when a stamp does not match the tree (policy since Stage 3).
`observability-int` stays local because it needs the whole running pipeline plus Prometheus, Grafana and Tempo
(`make up`).

**Note:** the stamps are refreshed once per stage (`make test-all` in the close-out step). Between steps the
`guarantees` job is red on purpose: it reports exactly which suites need a fresh run.

## Path filters and the one required check

Job `changes` (dorny/paths-filter) decides which areas a pull request touches. Each job runs only when its area
changed. A push to `main`, a manual run, or a change to `ci.yml`, `mise.toml` or the `Makefile` runs everything.

A job skipped by its filter reports "skipped", which GitHub's required checks would accept for that job. But a
required check that never starts blocks the merge forever. So branch protection requires **one** check: **`ci-ok`**.
It runs last (`if: always()`) and is green only when every job passed or was skipped.

### Branch protection for `main` (repository settings → Branches)

- Require a pull request before merging.
- Require status checks to pass: **`ci-ok`** (only this one). Require branches to be up to date.
- Do not allow bypassing the above settings.
- `concurrency` in the workflow cancels a run when a newer commit arrives on the same pull request or branch.

## Images: tags, registry, provenance, SBOM

- Tag: `sha-<12-char commit>` (immutable; `scripts/k8s/images.sh`). `:local` is for compose only and is never pushed
  from CI (`LOCAL_TAG=0`). `latest` is never built.
- Pull requests build, check, scan and SBOM every image, but push nothing.
- On `main` the same build is pushed (layers from the GitHub Actions cache, so nothing is rebuilt) to
  `ghcr.io/<owner>/eventpulse/<image>:sha-<sha>` with a SLSA provenance attestation (`PROVENANCE=1`:
  `--provenance=mode=max`). The push writes the digest. Job `publish` merges the digests into the artifact
  `image-digests` (`{"ingest-api": "ghcr.io/...@sha256:..."}`). Step 7b deploys by digest, not by tag.
- SBOM: SPDX JSON from syft, uploaded per image as `image-<name>-reports` (with the trivy report and the build log),
  kept for 30 days.
- Layer cache: `type=gha`, one scope per image (`CACHE_FROM` / `CACHE_TO` of `images.sh`). The pnpm store is a
  BuildKit cache mount and is not kept between runners.

## Tools

The pins of `mise.toml` are installed with `jdx/mise-action` (only the tools a job needs). Node comes from
`actions/setup-node` with `.nvmrc`; pnpm from `pnpm/action-setup` (`packageManager` in `package.json`). Docker images
used as tools are pinned in the Makefile and scripts: `prom/prometheus:v3.15.0` (promtool),
`prom/alertmanager:v0.35.0` (amtool), `rhysd/actionlint:1.7.7`, and the Envoy image of `deploy/helm/envoy/values.yaml`.

## Terraform in CI

`make terraform-check` checks every root and module under `deploy/terraform` (step 8a) without credentials:

- `fmt`;
- `init -backend=false` + `validate`;
- `tflint` with the AWS ruleset (every taggable resource must set the standard tags);
- `terraform test` with a mock AWS provider (tags, no NAT gateway, spot agents, the API never open to the internet,
  expiry on burst environments, IMDSv2, encryption, least-privilege roles);
- `trivy config` (no CRITICAL);
- a policy grep (no NAT gateway or EKS cluster).

`terraform plan` of `cloud-test` against the real S3 backend runs only when two repository variables are set:
`AWS_PLAN_ROLE_ARN` (the read-only OIDC role of `deploy/terraform/envs/account`) and `TF_STATE_BUCKET` (the
bootstrap bucket), plus optionally `AWS_REGION` (default `ap-south-1`). Its session values are placeholders: a plan
creates nothing. Without them the job prints a notice and skips the plan. No long-lived cloud keys are stored in the
repository.

The same job runs the cost-control tests of step 8b: the budget cap Lambda's unit tests, and the `scripts/cloud`
bats tests against a fake AWS CLI.

## Cloud environments (`cloud-env.yml`, step 8b)

`workflow_dispatch` with `create` / `destroy` / `leak-check` runs `scripts/cloud/{create,destroy,leak-check}.sh`
(the same as `make cloud-up` / `cloud-down` / `cloud-leak-check`). It runs in the GitHub environment of the same name
(required reviewers) and uses the deploy role (`AWS_ROLE_ARN`) through OIDC. An hourly schedule runs
`scripts/cloud/auto-destroy.sh`: it destroys a cloud-test past its `expires_at` (from the state or the instances'
tags). The run fails, and GitHub emails, when a destroy fails, the leak check finds something, or orphans exist.

A hosted runner has a new address every run, while the k3s API and the edge are open only to `operator_cidrs`.
`scripts/cloud/runner-access.sh open` adds rules for the runner's /32, tagged with the run id; `close` runs in an
`if: always()` step. `deploy.yml`'s cloud-test job does the same and reads the kubeconfig from SSM.

## Gate drill (step 7a test)

`make ci-gate-drill` breaks each gate on purpose and checks two things. First, the unbroken tree passes that gate (a
negative control). Second, after the break the gate's own command fails with the expected message, which proves it
failed for the right reason and not because a tool or dependency is missing. It restores only the files it touched.

| Gate | Break | Expected failure |
| --- | --- | --- |
| lint | `console.log` in `services/ingest-api/src/config.ts` | `no-console` |
| typecheck | a string assigned to a `number` in `packages/hashring` | `TS2322` |
| unit | a failing spec in `packages/hashring` | `ci-gate-drill.spec.ts` failed |
| schema | `events.raw-value` v3 with a required field without default | `FAIL events.raw-value (FULL_TRANSITIVE)` |
| charts | ingest-api liveness probe on `/readyz` | `the liveness probe must be /healthz` |
| rules | an SLO target changed without `make slo-gen` | `STALE deploy/observability/rules/slo.generated.yml` |
| terraform | a badly formatted `.tf` file | `FAIL fmt` |
| images | lodash 4.17.11 (CVE-2019-10744, CRITICAL, fixed in 4.17.12) baked into the ingest-api image | `CVE-2019-10744` |

`PUSH=1 make ci-gate-drill` does the same on GitHub: one branch `ci-drill/<gate>` per gate, each with a draft pull
request, so the real job fails. `PUSH=1 CLEANUP=1` closes the pull requests and deletes the branches. Results are in
the plan's step 7a implementation notes.

## Continuous deployment (step 7b)

`.github/workflows/deploy.yml` deploys, smoke-tests, bakes and rolls back. The logic is in `scripts/k8s/deploy.sh`
(`make k8s-deploy`), so a laptop runs the same deploy as CI. The workflow only prepares the runner, finds the
versions and records the deploy.

| Trigger | Environment | Cluster |
| --- | --- | --- |
| `ci` concluded `success` for a push to `main` (`workflow_run`) | `dev` | an ephemeral k3d cluster in the runner (`values-ci`), created and deleted with the job |
| `workflow_dispatch` (environment, version, previous, force_fail) | `dev` or `cloud-test` | `cloud-test`: the cluster `cloud-env.yml` creates (step 8b), kubeconfig from the environment secret `CLOUD_TEST_KUBECONFIG`, required reviewers on the GitHub environment |

The `gate` job decides. Until the Stage 7 close-out the `guarantees` job of `ci` is red (stale reports), so no `ci`
run on `main` is green. The repository variable `CD_ALLOW_STALE_GUARANTEES=true` lets a run whose only failed job is
`guarantees` deploy anyway. It is off by default; remove it after the close-out.

### What one deploy does (`scripts/k8s/deploy.sh`)

1. **Preflight.** It resolves the digest of every image of the version: from CI's `image-digests` artifact, or
   `scripts/k8s/digests.sh` against the registry. A version CI never pushed fails here, before anything changes.
2. **Previous version (dev).** It creates the cluster and installs the whole system at the previous released version
   (`scripts/k8s/up.sh`, which also smoke-tests it). The previous version is the last GitHub deployment of the
   environment whose latest status is `success`; its payload holds the version and the digests. On the first deploy
   there is no previous version: the new version is installed directly and there is nothing to roll back to.
3. **Load and baseline.** k6 sends `LOAD_RPS` (20) events per second through Envoy for the whole deploy. After
   `BASELINE_S` (60 s) the script records the previous version's ingest p99 and 5xx ratio.
4. **Upgrade.** `helmfile apply` at the new version, pinned by digest (`EP_IMAGE_DIGESTS` sets each chart's
   `image.digests`; the image becomes `<repo>:<tag>@sha256:...`). Helm's timeout is `ROLLOUT_TIMEOUT_S` (300). A
   watcher records the first sign of a bad rollout: a new pod crash-looping or restarting, or not Ready after
   `NOTREADY_S`. Old pods keep serving meanwhile (`maxUnavailable: 0` + readiness).
5. **Smoke** through the edge (`scripts/k8s/smoke.sh`).
6. **Bake.** For `BAKE_S` (180 s), Prometheus is checked every 15 s. The bake fails when two samples in a row fail,
   or when the whole window fails at the end. The checks:

   | Check | Fails when |
   | --- | --- |
   | Paging alerts | `ErrorBudgetFastBurn`, `AcknowledgedEventLost` or `CanaryStalled` firing |
   | Canary | `increase(ep_canary_lost_total)` > 0 |
   | Errors | 5xx ratio of any API > `BAKE_MAX_ERROR_RATIO` (1%) |
   | Latency | ingest p99 > `BAKE_MAX_P99_MS` (250 ms), or > baseline + `BAKE_MAX_P99_INCREASE_MS` (40 ms) |
   | Restarts | any container restart in `ep-app` |
   | Version | a service still reports another version in `ep_build_info` 60 s into the bake |

   A short bake cannot catch everything. The fast-burn alert needs minutes of errors, and a slow leak passes (see the
   drill below). The direct ratio and latency checks catch what a 3-minute window can.
7. **Smoke again**, then the deploy succeeds.
8. **Rollback** on any failure in steps 4 to 7. Every `ep-app` release the upgrade changed is rolled back with
   `helm rollback` to its revision before the deploy, all in parallel. The previous digests come back with the
   previous revisions. Then the smoke test runs again. The run fails either way: exit 1 = rolled back, exit 2 = the
   rollback failed or there was nothing to roll back to. Migrations are never reversed (expand / contract:
   [runbook](../runbooks/rollback.md)).

Every run leaves `.run/k8s/deploy/<stamp>-<env>/` (a workflow artifact in CI):

- `deploy.json`: phases, times, the check that failed, and how long detection and rollback took.
- `bake.json`: every Prometheus sample, plus ingest heap at the end. This is the report that needs no Grafana.
- `baseline.json`, the k6 summary and log, the Helm output, and the smoke summaries.
- Pod events and logs, on failure.

A local run also appends to `docs/generated/deploys.json`. The workflow exposes `result`, `deploy_s` and
`rollback_s` as outputs, writes a summary table, and reports the deploy frequency (successful deployments in the
last 7 days). Grafana gets an annotation for each deploy and rollback (tags `deploy` / `rollback`, the environment
and the version). The running version is `ep_build_info{version}` on every pod, so no pushgateway is needed.

### Registry access

Images are in GHCR (`ghcr.io/<owner>/eventpulse/<name>`).

- **CI (dev).** The k3d nodes pull with the job's own token, through `--registry-config` (`K3D_ARGS`). The token
  dies with the job, and so does the cluster.
- **cloud-test.** The nodes need pull access of their own: a public package, or the pull secret step 8a creates.
- **Locally.** Everything comes from the k3d registry (`localhost:5005`).

### Rollback drill (Test plan "deploy a deliberately bad version")

`make rollback-drill MODE=<mode>|all` builds a bad ingest-api from the same source and deploys it under load through
`deploy.sh`, changing only the ingest-api release. It then checks what caught it, how fast, and that the rollback
finished within 2 minutes. Results go to `docs/generated/rollback-drill.json`.

How a bad build is made:

- The Dockerfile's `bad` target with the `BAD_MODE` build arg sets `EP_BAD_MODE`, which
  `services/ingest-api/src/common/bad-mode.ts` reads.
- The tag is `...-bad-<mode>`. `images.sh` refuses to push it anywhere except the k3d registry.
- Release images come from the `release` target and contain no trace of it.

| Mode | The bad build | Expected |
| --- | --- | --- |
| `crashloop` | exits at start | never takes traffic (no failed k6 request); the rollout watcher and Helm's timeout catch it; rolled back |
| `notready` | `/readyz` never ready | the same |
| `slow` | +80 ms per ingest request | the bake's latency check against the baseline; rolled back |
| `errors` | 5% of ingest requests answer 500 | the bake's error-ratio check; rolled back |
| `leak` | keeps 2 KB per ingest request | **escapes** a 3-minute bake (the deploy succeeds; the heap at the end is in `bake.json`); the drill rolls it back itself. Used later by I7 |

`FORCE_FAIL=1 make k8s-deploy` (and the workflow's `force_fail` input) fails the bake on purpose, which proves the
rollback path on a good build.
