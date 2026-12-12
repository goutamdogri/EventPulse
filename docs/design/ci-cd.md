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

Until step 8a adds `deploy/terraform`, `make terraform-check` prints a notice and passes. After that, it checks every
root and module without credentials. `terraform plan` against the real S3 backend runs only when the repository
variable `AWS_ROLE_ARN` names an OIDC role (`aws-actions/configure-aws-credentials`). Without it the job prints a
notice and skips the plan. No long-lived cloud keys are stored in the repository.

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
