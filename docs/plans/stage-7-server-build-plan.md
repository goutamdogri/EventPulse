# Stage 7 Server Build Plan: Infrastructure and Operations

*Source: `PRDs/EventPulse Stage 7 Infrastructure and Operations.md`. Scope: build everything Stage 7 asks for so that all eleven requirements, S7-F1 to S7-F11, are delivered: production-grade images with real health endpoints and graceful shutdown, full observability (metrics, traces through Kafka, structured logs, dashboards), Helm charts that deploy the whole system to local k3d with one command, SLOs with multi-window burn-rate alerts and a runbook per page, Envoy in front of the APIs, HPA and KEDA autoscaling, a CI/CD pipeline with smoke test and automatic rollback, a Terraform cloud environment with budget alarms, tags and a leak check, a zero-failure rolling deploy under load, a chaos experiment framework and the postmortem process. The break-it experiments I1 to I14 are out of scope: this plan builds the tools, knobs and metrics they need (Appendix B) but does not run them.*

*Local first, cloud ready: everything is built and verified on a laptop (k3d, about 14 GB of RAM). Every cloud part is written in full (Terraform, cloud Helm values, the cloud deploy job), verified locally as far as possible (`terraform validate`, `terraform test` with mocked providers, `helm template` with the cloud values), and the tests that can only run in the cloud are listed in Appendix A, not dropped.*

---

## 0. How to use this plan

- There are **eleven requirements and twenty build steps** (plus Step 0 for foundations and a close-out step). Each requirement is owned by exactly one step or one group of sub-steps (`1a`/`1b`, `2a`/`2b`/`2c`, `3a`/`3b`, `4a`/`4b`, `6a`/`6b`/`6c`, `7a`/`7b`, `8a`/`8b`). The owning step(s) deliver the requirement *completely*: code, manifests, config, metrics, tests and docs. A later step may *reuse* or *extend* earlier work; it says so in an "Extends" line.
- Steps are **ordered by dependency and by PRD section 6**, not by requirement number: productionize, observability first, Helm and k3d, SLOs, Envoy, autoscaling, CI/CD, Terraform, rolling deploy, chaos framework, postmortem.
- Every step ends with a **"Done when"** checklist. Don't start the next step until every box is ticked.
- Every step gets an **"Implementation notes"** section, filled in while building: where the build differs from the plan, and why.
- Commit at the end of each step only after the user says so (project rule), same style as before (for example `S7 step 2b: OpenTelemetry traces across Kafka`).
- Run each step's own unit, integration and e2e suites per step. Run `make test-all` and `make guarantees` **once, in the close-out step**.
- **One codebase, environment differences only in Helm values and Terraform**, never in application code or chart templates. `values-local.yaml`, `values-ci.yaml`, `values-cloud.yaml`, `values-demo.yaml`.
- **Compose keeps working.** The Stage 0-6 suites (`make test-all`, `make up`) keep running against compose. Kubernetes is the new deployment target, not a replacement for the developer loop. A change that breaks compose is a regression.
- **Realism caveat:** a k3d cluster on one laptop shares one CPU, one disk and one kernel. Every generated report this stage writes has a `caveat` field saying so, and says which numbers must be measured again in the cloud (Appendix A).

| Step | Requirement | One-line summary |
| --- | --- | --- |
| 0 | (foundations) | Tool versions, repo layout, ports, RAM budget, Makefile section, ADR/guarantee numbering |
| 1a | S7-F1 | Small non-root images for every service and tool, one shared multi-stage Dockerfile, size budget, vulnerability scan, compose stack running the images |
| 1b | S7-F1 | Config only from the environment (validated, fail fast), shallow `/healthz` and real `/readyz` everywhere, readiness flips on SIGTERM, graceful shutdown for the API and every consumer, heap sized to the memory limit |
| 2a | S7-F8 | Structured JSON logs (`packages/logger`), standard RED metrics on every HTTP service, consumer metrics, a cardinality guard |
| 2b | S7-F8 | OpenTelemetry tracing (`packages/telemetry`), context through Kafka headers and the outbox, OTel Collector with tail sampling, Tempo, end-to-end trace test |
| 2c | S7-F8 | Dashboards: service RED, resource USE, Kafka and consumers, pipeline overview, exemplars and log-trace links; Loki for logs |
| 3a | S7-F2 | Cluster bootstrap and data plane: k3d cluster script, operators (Strimzi, KEDA, kube-prometheus-stack), `ep-data` chart (Kafka, Postgres fleet, PgBouncer, Redis, ClickHouse, Schema Registry), stateful ADR |
| 3b | S7-F2 | Application charts: `ep-service` library chart, one chart per service, migration and bootstrap Jobs, secrets, per-environment values, helmfile, one-command `make k8s-up` / `k8s-down`, smoke test |
| 4a | S7-F9 | SLIs and SLOs: `slo.yaml`, the SLI metrics (freshness, delivery, latency buckets), the canary that checks "no acknowledged event lost", recording rules and generated multi-window burn-rate alerts, `promtool` tests |
| 4b | S7-F9 | Alert routing and quality: Alertmanager routes (page / ticket), the watchdog, a runbook for every page, cause-based alerts demoted, `docs/slo.md` with the error budget policy |
| 5 | S7-F6 | Envoy in front of ingest, query and admin APIs: keepalive, timeouts, connection limits, active health checks, outlier detection, safe retries only, HTTP/2, buffer limits, Envoy metrics |
| 6a | S7-F4 | HPA for the stateless APIs on CPU with tuned behavior; metrics-server; HPA tests |
| 6b | S7-F4 | KEDA on Kafka lag for sink roles, processor and notifier; sink roles split into separate Deployments; max replicas bounded by partitions (enforced at render time); autoscaling tests |
| 6c | S7-F4 | Rule engine made partition-parallel (tenant-partitioned `aggregates.out`, per-partition ownership with fencing) so KEDA can scale it; tests that two engines never double-fire |
| 7a | S7-F7 | CI: lint, unit and integration tests, chart and manifest checks, Terraform checks, schema check, image build, vulnerability scan, SBOM, push to the registry |
| 7b | S7-F7 | CD: deploy to a dev environment (ephemeral k3d in the runner; cloud-test on demand), smoke test, SLO bake check, automatic rollback, rollback drill |
| 8a | S7-F3 | Terraform: remote state bootstrap (bucket with locking), modules network, cluster (k3s), nodes (spot), storage, tags; environment `cloud-test` and `demo` |
| 8b | S7-F3 | Cost controls and lifecycle: budget alarms at $10 / $25 / $50, hard cap action, one-command create and destroy, pre-destroy cleanup of cluster-created resources, tag-based leak check, local verification with `terraform test` |
| 9 | S7-F5 | Rolling deployment under load with zero failed requests and no lost acknowledged events: `tools/rollout-audit`, PDBs, surge settings, consumer rollout behavior, fixed until clean |
| 10 | S7-F10 | Chaos framework: experiments as code (`chaos/`), steady-state checks, abort conditions, fault injectors, MTTD / MTTR recording, chaos report generator; framework self-tests (no experiments run) |
| 11 | S7-F11 | Incident tooling and the postmortem: blameless template, timeline exporter, error-budget calculator, action item tracking; one postmortem for a failure caused during this build |
| 12 | (close-out) | Guarantees G34+, ADRs, runbooks, architecture and deployment diagrams, ops notes, Appendix A list, `make test-all`, `make guarantees`, tag `stage-7-complete` |

### Target repo layout after Stage 7

```
deploy/
  docker/Dockerfile.node                 # one multi-stage Dockerfile for every Node service and tool (1a)
  docker/Dockerfile.envoy                # pinned Envoy with our config baked in (5)
  compose/docker-compose.apps.yml        # the services as containers, against the existing compose data plane (1a)
  k3d/cluster.yaml                       # k3d cluster config: nodes, registry, port mappings (3a)
  helm/
    ep-service/                          # library chart: Deployment, Service, probes, PDB, HPA, ScaledObject,
                                         #   ServiceMonitor, ConfigMap, NetworkPolicy, heap sizing (3b)
    ingest-api/ query-api/ admin-api/ outbox-relay/ sink-clickhouse/ processor/ rule-engine/ notifier/
    partition-maint/ tenant-migrator/ webhook-sim/ canary/ envoy/   # thin per-service charts (3b, 4a, 5)
    ep-jobs/                             # migrations, schema registration, directory seed, shard bootstrap (3b)
    ep-data/                             # Kafka (Strimzi CRs), Postgres fleet, PgBouncer, Redis, ClickHouse, registry (3a)
    ep-observability/                    # values for kube-prometheus-stack, OTel Collector, Tempo, Loki; PrometheusRules,
                                         #   dashboards as ConfigMaps (2c, 3a, 4a, 4b)
    values-local.yaml values-ci.yaml values-cloud.yaml values-demo.yaml   # per environment (3b)
  helmfile.yaml.gotmpl                   # every release, ordered, per environment (3b)
  terraform/
    bootstrap/                           # state bucket + lock (8a)
    modules/{network,cluster,nodes,storage,budget,tags}/   (8a, 8b)
    envs/{cloud-test,demo}/              (8a, 8b)
    tests/                               # terraform test files with mock providers (8b)
deploy/observability/
  slo.yaml                               # the SLO source of truth (4a)
  rules/                                 # generated + hand-written rules, one source for compose and k8s (4a, 4b)
  tests/                                 # promtool unit tests (4a, 4b)
  dashboards/stage-7/                    # dashboard JSON (2c)
  otel/collector.yaml                    # OTel Collector config (2b)
  alertmanager/                          # routes and receivers (4b)
packages/logger/                         # structured JSON logging (2a)
packages/telemetry/                      # OTel SDK setup, Kafka and outbox propagation helpers (2b)
packages/lifecycle/                      # health state, shutdown orchestration, server drain (1b)
tools/slo-gen/                           # slo.yaml -> recording rules + burn-rate alerts + docs table (4a)
tools/canary/                            # continuous "no acknowledged event lost" prober (4a)
tools/rollout-audit/                     # rolling deploy under load + pipeline audit -> report (9)
tools/incident/                          # timeline exporter, error-budget calculator (11)
chaos/                                   # experiments as code, injectors, abort checks, runner, report (10)
.github/workflows/{ci.yml,deploy.yml,cloud-env.yml}   (7a, 7b, 8b)
scripts/k8s/{up.sh,down.sh,secrets.sh,images.sh,smoke.sh}   (3a, 3b)
scripts/cloud/{create.sh,destroy.sh,leak-check.sh}           (8b)
docs/slo.md  docs/runbooks/*.md  docs/postmortems/  docs/chaos-report.md  docs/adr/0028..*.md
docs/design/deployment.md  docs/design/observability.md
notebook/ops-notes.md
```

Notes:

- The PRD writes `deploy/observability/` for dashboards, rules and OTel config. Today these live in `infra/compose/prometheus/` and `infra/observability/dashboards/`. Stage 7 rules and dashboards go in `deploy/observability/`, and **both** compose Prometheus and the k8s PrometheusRule CRs are built from that one source (no copy that drifts). Older stage rule files move there in step 4a (compose mounts the new path).
- Next free numbers: ADR `0028`, guarantee `G34`.
- New ports (check they are free in step 0): Envoy `:8080` (HTTP) and `:9901` (admin, local only), OTel Collector `:4317/:4318`, Tempo `:3200`, Loki `:3100`, Alertmanager `:9093`, canary `:8120`, the k3d registry `:5005`, the k3d ingress mapping `:18080`.

### Cross-cutting decisions made up front (each recorded in the step that owns it)

| Decision | Choice | Why | Owner |
| --- | --- | --- | --- |
| Base image | Build on `node:24-bookworm-slim` with pnpm, run on `gcr.io/distroless/nodejs24-debian12:nonroot` (uid 65532). One Dockerfile with `ARG SERVICE`, using `pnpm deploy --prod` to get only the service's production dependencies | `@confluentinc/kafka-javascript` ships glibc binaries (musl/alpine is a fight); distroless has no shell or package manager, small attack surface, non-root by default | 1a |
| `preStop` without a shell | Kubernetes native `lifecycle.preStop.sleep` (needs Kubernetes >= 1.30; k3s version pinned accordingly), not `exec: sleep` | Distroless has no `sleep` binary; the PRD's `exec sleep 8` would fail silently and drop requests | 1b, 3b |
| Health semantics | `/healthz` = event loop alive, no I/O, ever. `/readyz` = "send me traffic / count me as available": false during startup, false as soon as SIGTERM arrives, false when a dependency this instance cannot work without is down (Kafka for ingest, the group join for consumers) | A dependency-checking liveness probe turns a database blip into a restart storm (PRD pitfall) | 1b |
| Config | Only environment variables. `--env-file-if-exists` stays for local runs; containers never need a file. Every service validates its config at startup and exits with a list of every bad variable | 12-factor; ConfigMaps and Secrets map 1:1 to env | 1b |
| Metric names | New standard on every HTTP service: `http_server_requests_total{service,route,method,code}`, `http_server_request_duration_seconds{service,route,method}` (buckets include 0.05). Old names stay until the close-out so Stage 0-6 dashboards keep working, then are removed in one commit with their dashboards updated | The PRD's burn-rate example and the SLOs need one name for every service | 2a |
| Cardinality | No `tenant_id`, `event_id`, `endpoint`, `api_key` or raw URL label on any metric scraped by default. Per-tenant views already built in Stage 5/6 move behind a top-N gauge or an opt-in `METRICS_TENANT_LABELS=true` | PRD pitfall; a tenant label on a hot metric explodes Prometheus memory | 2a |
| Tracing | OpenTelemetry Node SDK; `traceparent` / `tracestate` in Kafka record headers and in outbox rows; per-message consume span parented to the producer's context; one batch insert span with span links to every message it carries. Head sampling at the edge (`OTEL_TRACES_SAMPLER_ARG`: 100% in local values, 1% in cloud values), tail sampling in the Collector keeps errors, slow traces and forced traces (`x-ep-trace: 1`) | A batch has many parents; links are the OTel way to model it. The forced flag makes the "one trace end to end" test deterministic | 2b |
| Tracing backend | Tempo (single binary, local storage) behind the OTel Collector | Small footprint, native Grafana trace-to-logs/metrics links | 2b |
| Logs | JSON lines via `pino` in `packages/logger`, with `service`, `version`, `trace_id`, `span_id`, `request_id`, `tenant_id` (log fields are fine, labels are not). No per-request logs on the hot path; errors and sampled slow requests only. Loki + promtail-equivalent (Grafana Alloy) collects pod logs | PRD: structured, correlated, not per request | 2a, 2c |
| Where stateful systems run | In the cluster, in the `ep-data` namespace: Kafka through **Strimzi** (KRaft, 3 brokers), Postgres fleet and PgBouncer as plain **StatefulSets** reusing the Stage 6 init scripts and fenced failover, Redis (Sentinel group, rings) as StatefulSets, ClickHouse as a single-replica StatefulSet. Each system also has an `external: true` mode in values that points to compose or a VM instead | Chaos needs pods to delete; Strimzi is the standard; a Postgres operator would replace the Stage 6 failover we built and want to keep. The external mode is the escape hatch if 14 GB of RAM does not fit | 3a |
| Local topology | `values-local.yaml` = reduced Stage 6 topology: core Postgres + replica, shards s2, s3 (s4 spare off), directory, 3 Kafka brokers at small heap, limiter ring 2 nodes, cache ring 2 nodes, one Sentinel group (1 primary, 1 replica, 3 sentinels), one ClickHouse. RAM budget in step 0 | Fit the laptop without changing any template | 0, 3a |
| One command | `make k8s-up` = `scripts/k8s/up.sh`: create the k3d cluster (if missing), install operators, build and push images, `helmfile -e local apply`, wait, smoke test. `make k8s-down` deletes the cluster | PRD S7-F2 | 3b |
| Load balancer | **Envoy** (standalone Deployment with our own static bootstrap + STRICT_DNS on headless Services), not NGINX Ingress | The community ingress-nginx controller was retired (maintenance ended March 2026); Envoy's knobs (outlier detection, retry predicates, per-try timeouts, circuit breakers) are exactly what the PRD wants tuned, and the same config file runs in compose and k8s | 5 |
| Ingest retries at the proxy | Retry only `connect-failure`, `refused-stream`, `reset-before-request`; and only when the request carries `Idempotency-Key` (route match on header presence). Never retry on 5xx or timeout | A retry after the upstream may have produced to Kafka is only safe with the key; the idempotency layer then answers the duplicate | 5 |
| Autoscaling signals | APIs: HPA on CPU (ingest is CPU bound in Node). Consumers: KEDA Kafka lag; `maxReplicaCount` computed from `kafka.partitions` in values, render fails if a scaler exceeds it. Singletons (outbox-relay, partition-maint, tenant-migrator) never scale: 2 replicas (active + standby) | PRD S7-F4; maximum useful consumers = partitions | 6a, 6b |
| Rule engine scaling | `aggregates.out` gets an explicit partition = `murmur2(tenant) mod P` (key unchanged); the engine drops the global advisory-lock leader and becomes a normal group member that owns whole partitions; ownership fenced by a per-partition generation in `rule_engine_offsets` | Today one leader holds every partition, so KEDA could only ever add standbys. All of a tenant's windows land in one partition, so one owner sees every partial for an alert | 6c |
| Image tags | Immutable `sha-<git sha>`; deploys reference the digest. `latest` is never deployed | Rollback means "previous digest", reproducible | 7a |
| Registry | Local: the k3d registry (`k3d-ep-registry.localhost:5005`). CI and cloud: GHCR | Free; no cloud spend | 3a, 7a |
| Dev environment for CD | An ephemeral k3d cluster inside the GitHub runner (`values-ci.yaml`, smaller still), created and destroyed per run. `cloud-test` deploy is a manual `workflow_dispatch` | A real deploy, smoke test and rollback in every pipeline run at zero cost | 7b |
| Cloud | **AWS** by default (EC2 spot, S3 state with native lock file, AWS Budgets with actions). Recorded in an ADR; the modules keep the provider-specific parts inside `modules/*` so another cloud means new modules, not new envs | Spot + budgets + tagging API cover every PRD cost control; change the ADR before step 8a if you prefer another provider | 8a |
| Cluster in the cloud | k3s on EC2 (1 on-demand small server node, spot agent nodes in an Auto Scaling group with capacity-rebalance), not EKS | The PRD notes self-managed k3s on spot is usually cheaper than a managed control plane; same distribution as local k3d | 8a |
| Schema and DB changes during rollouts | Expand / contract: a release may only add (columns, tables, optional Avro fields); removal ships one release later. Migrations run as a Helm `pre-upgrade` hook Job before new pods start | Old and new pods run side by side during a rolling update | 3b, 9 |

---

## Step 0: Foundations

**Purpose:** the PRD prerequisites table. No requirement is delivered here; every later step depends on it.

### 0.1 Tools (pinned in `mise.toml`, checked by `make tools-check`)

| Tool | Use | Pin |
| --- | --- | --- |
| Docker + buildx | images | existing |
| k3d | local cluster | latest stable, k3s image with Kubernetes >= 1.30 (needed for `preStop.sleep`) |
| kubectl, helm (v4; charts apiVersion v2), helmfile, helm-diff, helm-unittest plugin | deploy | pinned |
| kubeconform (+ CRD schemas for Strimzi, KEDA, Prometheus Operator) | manifest schema validation | pinned |
| chart-testing (`ct`) | chart lint in CI | pinned |
| terraform (>= 1.10, for S3 native locking and `terraform test` mocks), tflint, trivy (image + config scan), syft (SBOM) | IaC, scanning | pinned |
| promtool (inside the Prometheus image, already used) | rule checks | existing |
| k6 | load | existing |

`make tools-check` prints every tool, its version, and fails on a missing or too-old one. `make tools-install` installs
mise if needed, then every pin (`mise install --locked`).

### 0.2 RAM budget for local k3d (`docs/design/deployment.md`, first table)

Measure, don't guess: bring up the compose stack, record each container's working set (`docker stats`), and write the target requests/limits for k3d. Target total for `values-local.yaml` **≤ 10 GB** of limits (leaves ~4 GB for the OS, browser and editor). Initial estimate to refine:

| Group | Estimate |
| --- | --- |
| k3s server + agent overhead | 0.8 GB |
| Kafka (3 brokers, 384 MB heap each) + Strimzi operator + Schema Registry | 2.3 GB |
| Postgres (core, replica, s2, s3, directory) + PgBouncer | 1.8 GB |
| Redis (Sentinel group, 2 limiter, 2 cache) | 0.6 GB |
| ClickHouse | 1.5 GB |
| Apps (ingest ×2, others ×1, Envoy) | 1.6 GB |
| Observability (Prometheus, Grafana, Alertmanager, operator, kube-state-metrics, OTel Collector, Tempo, Loki, Alloy) | 1.6 GB |

If the measured total does not fit, the first fallback is `ep-data` `external: true` for ClickHouse and the Postgres shards (they stay in compose; the cluster reaches them via the k3d host gateway). Record which mode was used in every generated report.

### 0.3 Repo, Makefile, numbering

- Create the directories of the target layout (empty `README.md` in each where useful).
- Makefile section `# --- Stage 7 ---`: `tools-check`, `images`, `k8s-up`, `k8s-down`, `k8s-status`, plus per-step targets added later.
- Confirm free host ports listed above; record them in `infra/README.md`.
- `docs/adr/README.md`: reserve 0028+ (the steps list which ones).

### 0.4 Done when

- [ ] `make tools-check` passes on the laptop.
- [ ] RAM budget measured and written; local topology decided.
- [ ] Ports confirmed free; directories exist; Makefile section in place.

### 0.5 Implementation notes (where the build differs from the plan above)

- **Pins live in `mise.toml` (the repo already had it for node and pnpm), checksums in `mise.lock`.** Every tool
  mise can manage is pinned there, including the ones the laptop already had (kubectl 1.37.2, helm 4.3.1, k6 2.4.0,
  jq 1.8.1) so a fresh clone or CI gets the same versions. chart-testing has no registry short name:
  `"aqua:helm/chart-testing"`. `mise.lock` (from `mise lock --platform linux-x64`) holds the URL and SHA-256 of every
  download; `mise install --locked` refuses anything not in it. Bump: edit the pin, `mise lock`, `mise install`.
  - mise 2026.11.14 itself is installed into `~/.local/bin` by `scripts/install-tools.sh` (`make tools-install`),
    checked against the release's `SHASUMS256.txt`. The script then runs `mise trust` + `mise install --locked`,
    copies ct's default config into `~/.ct`, installs the buildx plugin and, with `PLUGINS=1`, the Helm plugins.
  - `scripts/tools-check.sh` (`make tools-check`): every pin installed (`mise ls --current --missing`), plus what
    mise does not manage: docker >= 27, buildx >= 0.20, the promtool image; Helm plugins are reported.
  - The Makefile puts the mise shims first on `PATH` (`export PATH := …/mise/shims:$(PATH)`), so every target uses the
    pins without `mise activate`; interactive shells need `eval "$(mise activate bash)"` in `~/.bashrc`.
  - CI still uses `setup-node` + `.nvmrc` (same Node 24.21.0); step 7a moves it to `jdx/mise-action`.
- **Helm 4, not Helm 3.** The laptop has Helm 4.3.1. Charts stay `apiVersion: v2`, which Helm 3.15+ also reads.
  Helm 4 verifies plugin signatures, so `helm-diff` / `helm-unittest` install with `--verify=false` (step 3b).
  Check helmfile's Helm 4 support in 3a before relying on `helmfile diff`.
- **trivy pinned at 0.76.2.** Releases older than 0.69.2 are gone from GitHub (removed after the March 2026 incident);
  0.77.0 is 4 days old, so the pin is the newest release older than two weeks.
- **buildx is missing** (Ubuntu's `docker.io` 29.1 package ships without it). `make tools-install` puts the pinned
  plugin in `~/.docker/cli-plugins`, no sudo. Step 1a needs it (BuildKit cache mounts).
- **promtool stays in the Prometheus image** (as Stage 6 used it); `tools-check` checks the image is present.
- **RAM budget: requests, not "≤ 10 GB of limits".** Measured (run `01dbe0c4`): compose containers 3.9 GB, Node
  services 1.8 GB at ~100 accepted events/s (the per-tenant limiter 429'd 80% of the offered 500/s, so this is a
  floor). The machine has 15.1 GB, ~7.5 GB of it used outside EventPulse, so ~10 GB is available. The local k3d
  topology comes to ~8.8 GB of working set and 8.7 GB of requests (limits 15.7 GB, overcommitted). It fits only if
  compose and k3d never run together; `k8s-up` and `up` will refuse each other (3b). k3d nodes report the whole
  machine as allocatable, so the namespace `ResourceQuota`s are the real guard. Details and the cut order:
  [docs/design/deployment.md](../design/deployment.md).
- **`ep-data` `external: true` is not a RAM fallback.** On one machine the external system still runs (in compose).
  It stays as a feature for a second machine or a VM; the RAM fallbacks are values switches (Kafka heap, logs and
  tracing backends off, ingest ×1).
- **Ports:** compose already uses :3000 (Grafana) and :9090 (Prometheus), so the k3d cluster maps Grafana to
  :13000, Prometheus to :19090, Alertmanager to :19093, and its API to a fixed :6550. Everything else in the plan's
  port list was free.
- **Makefile:** step 0 adds `tools-check`, `tools-install` and `mem-sample` (`scripts/mem-sample.sh`, reused in 3a and
  6 to re-measure). `images`, `k8s-up`, `k8s-down` and `k8s-status` arrive with the steps that build them (1a, 3b)
  rather than as targets that fail.
- **Directories:** `deploy/README.md` maps every subdirectory to its step; the empty subdirectories themselves are
  created by their steps (git does not keep empty directories).
- ADR numbers 0028-0034 reserved in `docs/adr/README.md`.
- **Installed 2026-12-06** with mise: all 17 pins (`make tools-check` passes, a second `make tools-install` skips
  everything). A first pass on 2026-12-05 used a hand-written installer with pins in `deploy/tools.env`; it was
  replaced by mise.toml (the standard route) and its binaries removed from `~/.local/bin`. The scripts are
  shellcheck-clean.

---

## Step 1a: Images for every service (S7-F1, part 1)

**Owns:** S7-F1 "every service is containerized with a small non-root image". Image layer of the Test plan ("size, non-root user, vulnerability scan").

### 1a.1 What to build

- **`deploy/docker/Dockerfile.node`**, multi-stage, `ARG SERVICE` (a workspace path such as `services/ingest-api` or `tools/canary`):
  1. `deps`: `node:24-bookworm-slim`, corepack-enabled pnpm, `pnpm fetch` on the lock file only (cache layer that survives source changes).
  2. `build`: copy the workspace, `pnpm install --offline --frozen-lockfile`, `pnpm --filter <pkg>... build` (the service and its workspace deps), then `pnpm --filter <pkg> deploy --prod /out` (a self-contained folder with only production deps; native `@confluentinc/kafka-javascript` binaries included).
  3. `runtime`: `gcr.io/distroless/nodejs24-debian12:nonroot`, `COPY --from=build /out /app`, `WORKDIR /app`, `USER 65532:65532`, `ENTRYPOINT ["/nodejs/bin/node", "dist/main.js"]` (per-service entry from a build arg), `ENV NODE_ENV=production`.
  - OCI labels: `org.opencontainers.image.revision`, `.version`, `.source`, `.created`; the app reads `SERVICE_VERSION` from an env set by the chart (= image tag).
  - No `.env` copied into the image, no dev dependencies, no source maps unless `SOURCEMAPS=1`.
- **`.dockerignore`**: `node_modules`, `dist`, `.run`, `loadtests/results`, `docs/generated`, `.git`, every `.env*`, `tmp`.
- **Services and tools that get an image:** ingest-api, query-api, admin-api, outbox-relay, sink-clickhouse, processor, rule-engine, notifier, partition-maint, tenant-migrator, tools/webhook-sim, tools/pg-migrate, tools/ch-migrate, tools/schema-check (registration job), tools/audit, plus the new tools/canary (4a) and tools/rollout-audit (9) when they exist. The Nest services build with `nest build` inside the same pattern.
- **`scripts/k8s/images.sh`** (`make images`): builds all images with buildx and a shared cache, tags `sha-<git sha>` (+ `-dirty` when the tree is dirty), optionally pushes (`PUSH=1`, `REGISTRY=...`). Prints a table: image, size, user, build time.
- **Image budget** (`deploy/docker/budget.json`): max compressed size per image (start: 180 MB for services with librdkafka, 120 MB for the rest; tighten once measured). `make images-check` fails when an image exceeds its budget, runs as root (`docker inspect` `.Config.User`), or has a writable path it needs (the runtime must work with `readOnlyRootFilesystem: true` + an `emptyDir` at `/tmp`).
- **Vulnerability scan:** `make images-scan` runs `trivy image --severity CRITICAL --exit-code 1 --ignore-unfixed` on every image; accepted exceptions live in `.trivyignore` with a reason and an expiry date each.
- **`deploy/compose/docker-compose.apps.yml`**: the services as containers, on the existing compose network, against the existing data plane (env from each service's `.env` converted to container hostnames). `make apps-up-containers` runs it. This proves the images work before Kubernetes and gives a container-based dev path. The `make up` process-based path stays the default for the test suites.

### 1a.2 Tests

- `make images` builds every image from a clean cache and from a warm cache (warm rebuild after a one-line source change must not reinstall dependencies; record both times).
- `make images-check`: every image within budget, non-root, starts with a read-only root filesystem (run each with `--read-only --tmpfs /tmp` and `--help`/config-error mode: it must exit with the config validation message, not a permission error).
- `make images-scan`: no CRITICAL findings without a dated exception.
- Compose with containers: `make apps-up-containers`, then the existing `make audit RATE=200 DURATION=30s` reconciles; `docker compose ... ps` shows all healthy.

### 1a.3 Done when

- [x] Every service and job tool has an image built from the one Dockerfile.
- [x] Size budget, non-root and read-only root filesystem checks pass for all images.
- [x] Trivy: no critical findings (or dated exceptions).
- [x] The full pipeline runs as containers in compose and the audit reconciles.

### 1a.4 Implementation notes

- **Runtime base: distroless `cc-debian13:nonroot` + the Node 24.21.0 binary** from the official image, not
  `distroless/nodejs24-debian12`, which ships Node 24.14.0. The containers run the same Node as development
  (`.nvmrc`, `mise.toml`). No shell, no package manager, user 65532. Both base images are pinned by digest in
  `deploy/docker/Dockerfile.node`. Node runs as PID 1 without an init; the services' own SIGTERM handlers work
  (every container exits 0 within 5 s of `docker compose stop`, the consumers leave their groups).
- **One fixed entrypoint.** The build writes `/app/entrypoint.mjs`, which imports `/app/<SERVICE>/<ENTRY>`, so every image
  has `ENTRYPOINT ["/nodejs/bin/node", "/app/entrypoint.mjs"]` and the container arguments arrive as
  `process.argv[2..]`. Services run `dist/main.js`, tools run `src/cli.ts` (type stripping, no build step).
- **Layout mirrors the repo** (`/app/services/<name>`, `/app/schemas`, `/app/db`, `/app/clickhouse/{migrations,queries}`,
  `/app/infra/compose/redis/rings.json`), so repo-relative paths keep working. Where a path is computed from a
  package's own location (inside `node_modules` in the image), the image sets the existing override:
  `SCHEMAS_DIR`, `CH_QUERIES_DIR`, `CH_MIGRATIONS_DIR`, `REDIS_RINGS_FILE` (the read-only seed: a ring's first
  membership, then it follows the directory).
- **Install layer survives source changes.** A `manifests` stage keeps only the `package.json` files, and the offline
  `pnpm install` depends on nothing else. The pnpm store and metadata are BuildKit cache mounts. `pnpm deploy` checks the lock file
  against pnpm's supply-chain policy and needs the metadata cache, so deploy runs `--prefer-offline`, not `--offline`.
- **`.gitignore` files are kept out of the build context.** `pnpm deploy` packs each workspace dependency with the
  publish rules, and the root and per-package `.gitignore` files list `dist/`: the first image had each package's
  `main` file only (`ERR_MODULE_NOT_FOUND: dist/errors.js`).
- **Images: 15.** The 10 services plus the jobs pg-migrate, ch-migrate, schema-check, shard-migrator (the directory
  bootstrap of `make up`, a job in 3b) and webhook-sim. **`tools/audit` has no image:** it is a host harness (it
  runs k6, reads `.run/` and `loadtests/results/`); the in-cluster audit is step 9's job. One file,
  `deploy/docker/images.json`, holds the list, the entry, the size budget and the read-only smoke start of each
  image, so there is no separate `budget.json`.
- **pg-migrate:** `node-pg-migrate` and `pg` moved from devDependencies to dependencies (the image is `--prod`), and
  the CLI gained a `core` set (`db/migrations` on `DATABASE_URL_DIRECT`, table `pgmigrations`, the same history as
  `make migrate`). All three migration sets can now run as one job image (3b).
- **`PG_HOST_MAP` (packages/pg `withCredentials`).** The directory stores shard DSNs as the host saw them
  (`localhost:6432`). A process elsewhere (a compose container, a pod reading a directory seeded from the host)
  translates host:port (`localhost:6432=pgbouncer:6432`), the same idea as `REDIS_NAT_MAP`. Empty: no change.
  Unit-tested.
- **Sizes (compressed, gzip of `docker save`, on cc-debian13):** services 75.4-80.8 MB (librdkafka is ~43 MB of
  each), tools 58.7-60.8 MB. Budgets tightened from 180/120 to **100 MB / 80 MB**.
- **Smoke start in `images-check`:** `--read-only`, a `/tmp` tmpfs, `--cap-drop ALL`, `no-new-privileges`,
  `--network none`. Every service prints its config validation error, and every tool prints its usage line
  (webhook-sim starts listening). None of them hit a permission error.
- **Trivy:** no CRITICAL (fixable) vulnerability and no secret in any image; `.trivyignore.yaml` (native
  `expired_at` per entry) is empty.
  - The first base, `cc-debian12`, had libssl3 CVE-2026-84782 (HIGH), and its newest digest on 2026-12-06 still had
    it. Nothing links libssl (node and the librdkafka binding carry their own OpenSSL: `ldd`), but the runtime moved
    to `cc-debian13`, which scans clean. Binaries built on bookworm (glibc 2.36) run on its newer glibc. Images grew
    ~1.6 MB.
  - The HIGH findings left (not the gate) are all tar (CVE-2026-1402xx), from `@confluentinc/kafka-javascript`'s
    install-time downloader (`@mapbox/node-pre-gyp`), not loaded at runtime. No OS package findings.
- **Compose with containers:** `deploy/compose/docker-compose.apps.yml` + `deploy/compose/apps-env.sh`.
  - Each service's `.env` is rewritten to compose names into `.run/containers/<name>.env` (mode 600). An empty value
    in a `.env` means "the code default", so it is dropped and the container default applies.
  - `make apps-up-containers` is `make up` with `APPS=containers`: the same data plane, migrations and seeds, then
    the containers, on the same host ports, so Prometheus and `make audit` work unchanged. Host processes and
    containers refuse to run together.
  - webhook-sim shares the notifier's network namespace, so the tenants' `localhost:8090` webhook URLs still resolve.
  - Like `make up`, only services with a `services/<name>/.env` start: 7 on this laptop. rule-engine, notifier and
    tenant-migrator have no `.env`, but their images pass the checks.
- **Audit through the containers:**
  - `649febac` (query-api running): NOT RECONCILED, B and D off by 6: query-api's freshness-probe events (other
    traffic). Step 0's host run `01dbe0c4` showed the same. `4ad5e21d` (query-api stopped) reconciled.
  - J was skipped in every run. Reading the committed range back failed in ClickHouse ("Field value too long").
- **Two audit fixes (`tools/audit`):**
  - **J:** the read-back looked event ids up 5000 at a time. A query parameter is one HTTP form field, capped by
    ClickHouse's `http_max_field_value_size` (128 KiB); 5000 UUIDs were ~195 KiB. Now 1000 per query
    (`LOOKUP_CHUNK`, ~40 KiB). M ran again too: it needs the run's tenants, which come from the same read-back.
  - **B/D, other traffic:** the audit counts the events of other tenants that the API received between the two
    snapshots and that are stored under FINAL (`otherTraffic`: the prober, later the canary), subtracts them in B and
    D, and names them in the report ("other traffic during the run"). A counting bug or a lost response has no stored
    row of another tenant behind it, so B still fails. 3 new unit tests (35 in the suite).
  - **`1ef3e9f0`** (200/s, 30 s, all 7 containers, query-api and its prober running): **RECONCILED**, every check
    A-M OK.
    - B: 3199 == 3206 acked - 7 other traffic (`__probe` 7).
    - J: committed 3206 = first copies stored 3206, missing 0.
    - M: 9 windows equal.
    - No findings.
- **Build times:**
  - Warm, after a one-line change in `services/processor/src`: 19 s. `pnpm fetch` and `pnpm install` were CACHED; only
    the copy, the build and the deploy ran.
  - All 15 images after a runtime-stage-only change: 228 s.
  - Cold (`NO_CACHE=1`, every layer rebuilt; the pnpm store cache mount kept, so nothing is downloaded again):
    1371 s, 66-131 s per image (the Nest APIs are the slowest). A full `docker builder prune` was not run: it would
    also wipe other projects' build cache.
- **pnpm 12 segfault.** pnpm 12 is a native executable (`@pnpm/exe.linux-x64`). In the first cold build, `pnpm fetch`
  segfaulted (exit 139, 0.3 s in) on the 6th image after 5 clean runs; 30 `pnpm --version` runs in a row did not
  reproduce it. The Dockerfile's `pnpm-retry` wrapper reruns a pnpm command, at most 3 times, only when it died from
  a signal (exit >= 128), and logs each retry; real errors fail at once. The next cold build needed no retry.
- **New Makefile targets:** `images`, `images-check`, `images-scan`, `apps-up-containers`, `apps-down-containers`,
  `apps-ps-containers`. Scripts: `scripts/k8s/images.sh`, `images-check.sh`, `images-scan.sh`.

---

## Step 1b: Config, health endpoints and graceful shutdown (S7-F1, part 2)

**Owns:** the rest of S7-F1: "separate liveness and readiness endpoints, configuration through environment, and graceful shutdown"; the Graceful shutdown row of the Test plan; the heap sizing rule of PRD section 5.

### 1b.1 `packages/lifecycle` (new, shared)

One small package so ten services behave the same:

- `HealthState`: `starting | ready | draining | stopped` plus named readiness checks (`register('kafka', fn, {critical: true})`). `/healthz` returns 200 while the event loop runs (no checks, no awaits on I/O). `/readyz` returns 200 only in `ready` with every critical check passing; body lists each check, so `kubectl describe` and humans see why.
- `Shutdown` orchestrator: ordered, time-boxed phases with names and per-phase timeouts, logs and a metric per phase (`ep_shutdown_phase_seconds{phase}`), a global deadline below `terminationGracePeriodSeconds` (`SHUTDOWN_DEADLINE_MS`), hard exit with a non-zero code if the deadline passes. Handles SIGTERM and SIGINT once (a second signal = immediate exit).
- `drainHttpServer(server)`: `server.close()` (stop accepting), `Connection: close` on responses while draining so keep-alive clients reconnect elsewhere, `closeIdleConnections()`, then `closeAllConnections()` at the phase deadline. `keepAliveTimeout` > Envoy's upstream idle timeout (step 5) and `headersTimeout` > `keepAliveTimeout`.
- Startup hook: `/readyz` stays false until the service's own "started" checks pass (consumer joined its group and got an assignment or confirmed none is due; producer connected; schemas fetched).

### 1b.2 Per service

| Service | Readiness (critical) | Shutdown sequence |
| --- | --- | --- |
| ingest-api (Nest) | Kafka producer connected; limiter Redis only under `LIMITER_FAILURE_POLICY=closed` (Stage 5 rule kept); NOT Postgres, NOT the registry after start | SIGTERM → readiness false → wait `SHUTDOWN_READINESS_DELAY_MS` (only when not on k8s; on k8s the `preStop.sleep` does this) → stop accepting → flush the micro-batcher and wait for broker acks (`SHUTDOWN_DRAIN_TIMEOUT_MS`, existing) → requests still queued get 503 `shutting_down` (existing) → producer disconnect → exit 0 |
| query-api, admin-api (Nest) | ClickHouse / Postgres reachable via a cached check (refresh every 2 s, never in the request path) | readiness false → drain HTTP → close pools → exit |
| sink-clickhouse (each role) | joined group, ClickHouse answers (existing rule kept) | stop fetching → flush every buffered batch → commit → leave group → exit (existing, moved onto `Shutdown`) |
| processor | joined group, checkpoints readable | stop fetching → finish batch → final checkpoint on revoke → leave group |
| rule-engine, notifier | joined group (6c changes the engine's model; this step covers today's model) | stop fetching → finish in-flight evaluations / deliveries (notifier: bounded by its delivery timeout) → commit → leave |
| outbox-relay, partition-maint, tenant-migrator | Postgres reachable; leader or standby both ready | stop the loop → finish the in-flight batch → release the advisory lock → exit |
| webhook-sim | listening | drain HTTP |

- Nest services: `enableShutdownHooks()` stays; the readiness flip must happen **before** Nest's shutdown hooks start (register a SIGTERM listener first that sets `draining`, then lets Nest continue). Verify the order with a test.
- **Config through environment:** each `config.ts` already reads env; add a uniform `loadConfig()` result that collects *all* errors and exits 78 (`EX_CONFIG`) listing them. Remove any read of files other than mounted secrets (`*_FILE` variables supported for secrets: `DATABASE_PASSWORD_FILE` etc., so k8s Secrets can be mounted as files). `start:prod` uses `--env-file-if-exists=.env` so containers need no file. Document every variable per service in its README (generated table from the config schema so docs cannot drift).
- **Heap:** every service reads `NODE_OPTIONS=--max-old-space-size=<n>` from its environment; the chart (3b) sets `n = 75%` of the memory limit. A startup log line prints heap limit vs cgroup memory limit and warns when heap > 85% of the limit.
- **Kafka consumer settings for clean leaves:** `partition.assignment.strategy=cooperative-sticky` where the library supports it in our mode, `session.timeout.ms` and `max.poll.interval.ms` reviewed per service, explicit `consumer.disconnect()` after the final commit. Record the values in each service README.

### 1b.3 Tests

- **Unit (`packages/lifecycle`):** state transitions; `/healthz` never awaits a check (inject a hanging check: `/healthz` still answers in < 10 ms); phase timeouts; deadline exit code; second signal.
- **Per service integration** (`tests/lifecycle/`, new suite, runs against compose):
  - Liveness independence: cut Postgres / Kafka / Redis via Toxiproxy → `/healthz` stays 200 on every service; `/readyz` goes false only for the services whose critical check depends on it.
  - **SIGTERM under load (Test plan row):** k6 at a constant rate against one ingest-api, send SIGTERM mid-run: every request either 202 (and later found in ClickHouse by the audit) or 503 `shutting_down`; zero connection resets; batcher flushed (log + `ep_shutdown_phase_seconds{phase="flush"}`); exit code 0 within the deadline.
  - For each consumer: produce a steady stream, SIGTERM one instance of two: the survivor gets the partitions after one rebalance, the stopped one logs "left group", committed offsets = processed offsets (no reprocessing beyond the last uncommitted batch), audit reconciles, duplicate counter unchanged or within the documented bound.
  - Config: start every image with an empty environment → exit 78 with the full list of missing variables.
- Graceful shutdown is re-tested in Kubernetes in step 9 (endpoint propagation is a cluster concern).

### 1b.4 Done when

- [x] Every service has a shallow `/healthz` and a real `/readyz`, both documented.
- [x] Readiness flips to false as the first action of shutdown on every service.
- [x] SIGTERM-under-load test passes for ingest-api and every consumer; audit reconciles.
- [x] Every service starts from environment only and fails fast with a full config error list.
- [x] Heap limit is derived from memory limit and logged at startup.
- [x] `notebook/ops-notes.md`: why a liveness probe must not check the database (PRD reading task).

### 1b.5 Implementation notes

- **`packages/lifecycle`** (16 unit tests). It holds:
  - `Lifecycle`: the states, named checks, ordered time-boxed phases, the global deadline and the second-signal exit;
  - `hardenHttpServer` and `drainHttpServer`;
  - `configError`, `collectConfigErrors`, `loadConfigOrExit` (exit 78) and `applySecretFiles` (`X_FILE`);
  - `heapReport` and `logHeap`.

  How checks work:
  - A check is either synchronous state, read on every `/readyz`, or registered with `refreshMs` (I/O, run in the
    background with a timeout; `/readyz` reads the cached result). Nothing is awaited in the probe's request.
  - A failing check always has a detail: a bare `false` from a ping reads "check returned false".
- **Wired into all 10 services and webhook-sim.** The per-service readiness checks and shutdown phases are in each
  service README.
  - Several old `/readyz` handlers ran `SELECT 1` or a ClickHouse ping inside the request (outbox-relay, rule-engine,
    notifier, partition-maint, tenant-migrator, query-api, admin-api, sink-clickhouse); those checks now run in the
    background every 2 s.
  - Consumers keep the HTTP server up to the last phase, so probes see the 503 and `/metrics` can be scraped while
    they flush.
- **Nest services: `enableShutdownHooks()` was removed (the plan said it stays).** A readiness delay cannot be put
  between our flip and Nest's own signal handler, so the lifecycle owns SIGTERM and calls `app.close()` as a phase.
  Nest's hooks still run inside it (the batcher drain, producer disconnect).
  - `/healthz` and `/readyz` are served by an Express middleware in front of Nest's router. The old controllers are
    removed.
  - The `/readyz` body changed to the lifecycle shape (`status`, `state`, `checks`). The contract only describes what
    readiness covers, and the scripts only read the status code. One e2e assertion of the exact body was updated.
- **ingest-api phases**:
  - `flush`: stop accepting new connections, then flush the micro-batcher at once and wait for the acks;
  - `drain_http`: the in-flight requests finish with their 202;
  - `close_app`: `app.close()`.

  The first version drained HTTP before flushing, so shutdown waited for the batcher's `BATCH_MAX_WAIT_MS` timer. The
  Stage 2 `shutdown.e2e-spec` caught it.
- **HTTP drain without resets (found by the SIGTERM test).** `http.Server.close()` closes every idle keep-alive
  connection at once (since Node 19), and one request written on such a connection in that instant was reset
  (ECONNRESET). `drainHttpServer` now works like this:
  - it closes only the listening socket (`net.Server.close`);
  - requests on existing connections are answered with `Connection: close`;
  - idle connections close after 250 ms without a request, and everything left closes at the deadline.

  The irreducible race (an idle connection closed while a client writes on it) is what readiness plus the preStop
  delay remove behind a load balancer (step 9 re-tests it in Kubernetes).
- **Exit takes ~2 s after real Kafka traffic.** The phases finish in ~0.6 s, then `process.exit(0)` waits ~2 s for
  librdkafka's native teardown, with every client already disconnected. It is independent of the batch settings and
  inside the 25 s deadline. Nest used to re-raise SIGTERM and die by signal, which hid this.
  `shutdown.e2e-spec` now asserts what it meant: every queued request answered within 1.5 s, then exit 0 (not killed
  by a signal) within 10 s.
- **Config: every error at once, exit 78.**
  - The env helpers of 9 packages (kafka-config, redis, cache, config-invalidator, shard-router, pg, ratelimit,
    clickhouse, tenant-auth) and every service `config.ts` call `configError()` instead of `throw`. Outside a
    collection it still throws, so the 686 existing unit tests passed unchanged.
  - `loadConfigOrExit` collects everything, prints the list and exits 78.
  - `FaultConfigError` and `RingConfigError` keep their own classes (tests match on them); the collector reports them
    as the error that stopped the load.
  - Nest services load once in `main.ts` (`preloadConfig`); the config module reuses it.
- **`X_FILE` for any variable.** It is generic rather than `DATABASE_PASSWORD_FILE`: the services take whole URLs, so
  `DATABASE_URL_FILE` is the Kubernetes Secret mount. Setting both `X` and `X_FILE` is an error.
- **`--env-file-if-exists=.env`** in every `start:prod` / `start:pinned`. `make up` still passes `--env-file=.env`
  (the file exists there).
- **Generated config docs** (`tools/config-docs`, `make config-docs`, `make config-docs-check` for CI, 5 unit tests):
  `services/<name>/CONFIG.md` is generated from what each built `loadConfig` really reads.
  - Discovery: an empty recording environment inside `collectConfigErrors`. When an error names a required variable,
    the next round fills it with a placeholder, so no read after it is missed (admin-api went from 4 discovered
    variables to 48).
  - Descriptions, from these sources:
    - the variable comments of the service `config.ts`;
    - its `.env.example`;
    - the packages' headers;
    - a short conventions list (`PORT`, `LOG_ENABLED`, the registry URL).
  - About 140 missing descriptions were written, each where the variable is read. All 577 variable reads across the
    10 services are documented; the check fails on a stale file or a variable without a description.
- **Heap:** `logHeap` prints the V8 heap limit against the cgroup memory limit (v2, then v1) at startup and warns above
  85% with the `--max-old-space-size` to use. The chart sets 75% in 3b.
- **Kafka consumers:**
  - Every consumer already disconnected explicitly after its final flush, commit or checkpoint.
  - Eager round-robin assignment is kept (sink, processor, rule-engine; the notifier uses the library default).
  - Not cooperative-sticky: the revoke handlers flush, commit and checkpoint assuming a full revocation. That would be
    a redesign with Stage 4 and 6 risk, not a setting.
  - Session timeouts are recorded in the READMEs.
- **Integration suite `tests/lifecycle`** (`pnpm --filter @eventpulse/lifecycle-tests test:e2e`, test databases only):
  - `liveness.e2e-spec` (2 tests), six services through Toxiproxy:
    - PgBouncer cut: `/readyz` 503 only on admin-api and outbox-relay.
    - ClickHouse cut: 503 only on query-api and sink-clickhouse.
    - `/healthz` stays 200, under 250 ms, on all six; all ready again after.
  - `sigterm-ingest.e2e-spec`, 300 req/s with SIGTERM at 2.5 s, 3 runs:
    - outcomes per run: 751 x 202, 10-25 x 503 `shutting_down`, 1 refused new connection;
    - 0 resets, every 202 in the Kafka log;
    - exit 0 within 0.5-0.6 s of the signal.
  - `consumer-handover.e2e-spec` (4 tests), SIGTERM one instance of two mid-stream:
    - sink-clickhouse: 4000 produced = 4000 stored as stored and under FINAL (no duplicate), group fully committed,
      the survivor owns all 6 partitions;
    - processor: the survivor owns every partition, group committed;
    - rule-engine: the leader exits 0 after `stop_engine` and `release_lock`, the standby takes the lock;
    - notifier: exits 0 after `stop_consumers`, the survivor stays ready.
  - Not covered:
    - The liveness matrix does not include partition-maint, tenant-migrator, rule-engine and notifier (their checks
      are the same background `SELECT 1` pattern).
    - Kafka is not cut there (no Kafka proxy). ingest-api's Kafka readiness is covered by the Stage 2
      `events-kafka-down` suite.
- **Exit 78 from every image** is now part of `make images-check` (`smoke.exit: 78` for the 10 services): each image
  started with an empty environment lists all its configuration errors and exits 78.

---

## Step 2a: Structured logs and standard metrics (S7-F8, part 1)

**Owns:** "Prometheus metrics ... and structured logs for every service" of S7-F8; label cardinality control.

### 2a.1 `packages/logger`

- pino, JSON to stdout, one line per event. Base fields: `ts`, `level`, `service`, `version`, `pod` (from `HOSTNAME`), `msg`. Context fields added automatically from AsyncLocalStorage: `trace_id`, `span_id` (from 2b), `request_id`, `tenant_id`.
- Levels from `LOG_LEVEL` (replaces the boolean `LOG_ENABLED`; `LOG_ENABLED=true` maps to `info` for compatibility). Redaction list (`authorization`, `x-api-key`, `*.secret`, `password`, webhook bodies).
- Hot-path policy: no log per request or per message at `info`. Errors always; slow requests above `LOG_SLOW_MS` sampled by `LOG_SAMPLE_RATE`; per-batch summaries for consumers at `debug`.
- Replace every `console.log/error` and the `log = (s) => ...` helpers in services, and the Nest logger via a pino-backed `LoggerService`. A lint rule (oxlint `no-console` in `services/**/src`, excluding CLIs) keeps it that way.
- Pretty output only with `LOG_PRETTY=1` (local terminal).

### 2a.2 Standard metrics

- **HTTP RED (every HTTP service, including the health/debug ports of consumers):** `http_server_requests_total{service,route,method,code}`, `http_server_request_duration_seconds{service,route,method}` with buckets `0.001 … 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5` (0.05 must be a bucket: the latency SLO is "under 50 ms"), `http_server_requests_in_flight{service}`. `route` is the route template (`/v1/events`), never the raw path. Health and metrics routes are excluded from the request counters (separate `route="/healthz"` series would distort RED).
- **Consumers (every Kafka consumer):** `ep_consumer_records_total{service,topic,outcome}`, `ep_consumer_batch_duration_seconds{service,topic}`, `ep_consumer_lag{service,topic,partition}` (from the client's own view; the exporter's view stays for KEDA), `ep_consumer_rebalances_total{service,reason}`, `ep_consumer_assigned_partitions{service}`.
- **Producers:** `ep_producer_records_total{service,topic,outcome}`, `ep_producer_ack_duration_seconds{service,topic}`.
- **Process:** default Node metrics (`collectDefaultMetrics` already), plus `ep_build_info{service,version,revision}` = 1 (dashboards and deploy annotations join on it).
- Labels `service` and `version` come from env (`SERVICE_NAME`, `SERVICE_VERSION`); in k8s, `namespace`/`pod` labels come from the ServiceMonitor, not from the app.
- Keep the Stage 0-6 metric names in parallel until the close-out step (decision table).

### 2a.3 Cardinality guard

- `tools/metrics-lint` (or a test in `tests/observability/`): scrape every service's `/metrics` after a short mixed load with 50 tenants; fail if any metric has a forbidden label (`tenant_id`, `tenant`, `event_id`, `api_key`, `endpoint`, `url`, `path`) unless it is on the allow-list with a cap (top-N gauges, max 20 series), and fail if a service exposes more than `SERIES_BUDGET` series (default 2 000).
- Existing Stage 5/6 per-tenant metrics (isolation latency, per-endpoint notifier histograms, skew per tenant): move behind `METRICS_TENANT_LABELS` (default off in cloud values, on in local values where the Stage 5/6 suites need them) or convert to top-N gauges. Record each one in `docs/design/observability.md`.
- A Prometheus self-metric panel and alert (ticket) on `prometheus_tsdb_head_series` growth.

### 2a.4 Tests

- Unit: logger redaction, context fields from AsyncLocalStorage, level mapping; metrics route templating (a request to `/v1/events/abc` counts under the template).
- `tests/observability/metrics.int-spec.ts`: every service exposes `ep_build_info`, the RED metrics with the right labels, and passes the cardinality guard.
- Log check: run the e2e suites with `LOG_LEVEL=info` and count log lines per request (must be ≈ 0 at steady state); every line parses as JSON with the base fields.

### 2a.5 Done when

- [x] Every service logs JSON with the base fields; no `console.*` left in service code.
- [x] Every HTTP service exposes the standard RED metrics; every consumer and producer its standard metrics.
- [x] Cardinality guard passes; per-tenant labels are opt-in or top-N.

### 2a.6 Implementation notes

The full design and the decision table are in [docs/design/observability.md](../design/observability.md).

- **`packages/logger`** (pino 10, 8 unit tests). It holds:
  - `createLogger` (base fields `ts`, `level`, `service`, `version`, `pod`, `msg`; context fields from
    AsyncLocalStorage; redaction);
  - `textLogger`, for console-style calls: pino alone keeps only the first string argument and drops the rest;
  - `PinoNestLogger`, `getLogger` (the process logger for shared packages) and `slowRequests` (`LOG_SLOW_MS` and
    `LOG_SAMPLE_RATE`, wired as the HTTP metrics' `onFinish`).
- **Each service has `src/log.ts`** (`pinoLogger`, `logger`, `debugLog`), imported first by `main.ts`. Changes:
  - The 82 `console.*` calls of the 10 services became `logger.*`.
  - The Stage 0-6 `log = (s) => { if (cfg.logEnabled) console.log(s) }` helpers became `debugLog`.
  - The Nest loggers became `PinoNestLogger`.
  - packages/lifecycle (config errors as `config_errors[]`, shutdown phases, the heap line), packages/pg and
    packages/ssrf-guard log through `getLogger()`.
  - `tenant-migrator/src/cli.ts` keeps `console`: its output is for people and pipes.
  - Three unit tests that spied on `console` now spy on the service logger.
- **Level mapping, different from the plan:** `LOG_ENABLED=true` means `debug`, not `info`. What it turned on was
  per-batch chatter (the `log(line)` callbacks), and those now log at `debug`, so `info` stays quiet on hot paths.
  Startup lines, shutdown phases, warnings and errors are unchanged in level.
- **`packages/metrics`** (6 unit tests) holds:
  - `ep_build_info` (the image now also sets `SERVICE_REVISION`);
  - `HttpMetrics`, the `http_server_*` metrics with a 0.05 s bucket; health and metrics routes are not counted;
  - route templates: `routeMatcher` for node:http services, `expressAppRoute` for Nest. The latter falls back to the
    app's own route table, so a 401 from the auth middleware counts under `/v1/events`, not "other";
  - `KafkaClientMetrics` and the `METRICS_TENANT_LABELS` switch.
- **Kafka metrics with no consumer touched.** `instrumentKafkaClients(registry, service)` in kafka-config makes
  `createKafka()` wrap every producer's `send` and every consumer's `run` handlers, and poll the assignment every 2 s.
  All 22 client creation sites are covered (4 unit tests with fake clients). A `group` label was added to the
  rebalance and assignment metrics: a process can run several groups.
  - Wiring: a plain service calls it in `main.ts` right after its metrics object. ingest-api calls it in its `Registry`
    provider, before any provider creates a client. query-api and admin-api call it in their metrics classes.
- **Per-tenant labels:** six Stage 5-6 metric families honour `METRICS_TENANT_LABELS` (on by default locally; the
  cloud values in 3b set it off, folding every value into `__all__`). `ep_hot_tenant_buckets` stays top-N (cap 20).
  With the labels off, the hot-tenant detector must use `HOT_RATE_SOURCE=redis`; recorded for 3b.
- **Cardinality guard** `tools/metrics-lint` (4 unit tests; `make metrics-lint` / `metrics-lint-cloud`; allow-list
  with a reason and a local and cloud cap per entry; series budget 2000). Its first run caught query-api's
  `ep_freshness_seconds{path}`. That `path` is a 3-value enum (raw, mv, processor), not a URL path, so it is
  allow-listed (cap 3) rather than renamed, which would break the Stage 4 dashboards. The running pipeline passes:
  ingest-api has 1 196 series, the others 167-395.
- **Run time:**
  - alert `PrometheusHeadSeriesGrowth` (ticket: over 50% growth in 1 h above 5 000 series), in
    `infra/compose/prometheus/rules/stage-7.yml`, with 2 promtool tests;
  - dashboard "EventPulse / Cardinality (Stage 7)" (head series, growth, top 15 metrics, samples per job), provisioned
    from `infra/compose/grafana/ui-dashboards/`.
  - The promtool test caught that `and` returns its left side, so the growth ratio is now the left operand and the
    alert's value.
- **`make lint-console`** runs oxlint `no-console` over `services/*/src` (specs and `cli.ts` excepted). It passes, and
  a probe file proved it fires.
- **Config docs:** `LOG_LEVEL`, `LOG_PRETTY`, `LOG_SLOW_MS`, `LOG_SAMPLE_RATE`, `SERVICE_NAME`, `SERVICE_VERSION` and
  `METRICS_TENANT_LABELS` are in every `CONFIG.md`'s "Every service" table. Each service README points to the design.
- **Tests:** `tests/observability` (`make observability-int`, 5 tests, all passing):
  - the 7 running pipeline services and a rule-engine + notifier pair: `ep_build_info`, RED with exactly the standard
    labels and templates only, the 0.05 s bucket, the consumers' and producers' metrics, and the local guard;
  - an ingest-api with 50 tenants: with labels off, every tenant series is `__all__` (1 075 series, cloud guard
    passes); with labels on there are 50 values (local passes, cloud fails);
  - logs: every line is JSON with the base fields, and 1 line in 1000 requests at `LOG_LEVEL=info`.

  Regressions: the lifecycle e2e suite (7 tests) passes on JSON logs.
- **Not covered:**
  - Trace fields are wired (`addContextProvider`) but empty until step 2b.
  - Per-request `request_id` / `tenant_id` context is not set yet: nothing logs per request at `info`, so step 2b sets
    it together with the trace context.
  - webhook-sim (a dev tool) still prints its one startup line as plain text.

---

## Step 2b: Traces across Kafka (S7-F8, part 2)

**Owns:** "OpenTelemetry traces across Kafka" and the Test plan row "Trace completeness: one tagged event → a single trace spans ingest, Kafka, sink, and processor".

### 2b.1 `packages/telemetry`

- `initTelemetry({ service })`, loaded first (`--import` of a small preload file, so instrumentation patches modules before they load). OTLP gRPC exporter to `OTEL_EXPORTER_OTLP_ENDPOINT`; resource attributes `service.name`, `service.version`, `deployment.environment`, `k8s.pod.name` (from env).
- Auto-instrumentation: `http`, `express`/Nest, `pg`, `ioredis` (or the Redis client in use), `undici` (notifier's webhook calls). ClickHouse HTTP calls get spans through the `http`/`undici` instrumentation; add attributes `db.system=clickhouse`, table, rows.
- Sampler: `parentbased_traceidratio` with `OTEL_TRACES_SAMPLER_ARG`; requests with `x-ep-trace: 1` are always sampled (custom sampler wrapping the ratio one). The flag travels as W3C `tracestate` entry `ep=force` so downstream services honor it too.
- **Kafka propagation helpers** (the confluent client has no auto-instrumentation):
  - `injectToHeaders(ctx, headers)` on produce: `traceparent`, `tracestate`. Producer span `events.raw publish` (kind PRODUCER) per record in sampled traces; the micro-batcher creates one `kafka.produce batch` span with links to each request's span.
  - `extractFromHeaders(headers)` on consume: per-message span `events.raw process` (kind CONSUMER) whose **parent** is the producer context (so one event's trace continues), and per-batch spans (`clickhouse.insert`, `checkpoint.commit`) with **links** to the messages they carry.
  - Processor → `aggregates.out`: the emitted aggregate record carries the context of the *last* contributing event that was force-sampled (if any), plus a link list capped at 10. Document the choice: an aggregate has many parents.
  - **Outbox:** `outbox` rows get a `trace_context` column (shard migration; nullable, expand-only); writers fill it from the active context; the relay sets it as Kafka headers. So admin change → relay → `config.changed` → invalidation, and alert transition → relay → `actions.pending` → notifier → webhook are each one trace.
- Every log line carries `trace_id`/`span_id` (2a hook); metrics histograms carry **exemplars** with `trace_id` for sampled requests (Prometheus exemplar storage enabled).

### 2b.2 Collector and backend

- `deploy/observability/otel/collector.yaml`: OTLP receiver; `memory_limiter`; `k8sattributes` (in k8s only, via values); `tail_sampling` policies: keep `status_code=ERROR`, keep latency > 500 ms, keep `ep.force=true`, keep 5% of the rest; `batch`; exporter OTLP to Tempo. Collector self-metrics scraped.
- Compose: add `otel-collector` and `tempo` to `docker-compose.monitoring.yml` (memory-limited) and the Tempo datasource to Grafana provisioning (trace → logs via `trace_id`, trace → metrics). k8s: same config through the `ep-observability` values (3a).

### 2b.3 Tests

- Unit: header inject/extract round trip; forced sampling survives a hop; consumer span parent = producer context; batch span has links.
- **`tests/observability/trace-e2e.int-spec.ts`** (compose): send one event with `x-ep-trace: 1` and a unique `event_id`; poll Tempo's API by `event_id` attribute; assert a single trace containing at least: `POST /v1/events` (ingest) → `events.raw publish` → `events.raw process` (sink-clickhouse) with a link from `clickhouse.insert` → `events.raw process` (processor) → `aggregates.out publish` → `aggregates.out process` (sink agg). Then a rule that fires on it: the `actions.pending` → notifier → webhook chain in one trace via the outbox. Report: span list and timings to `docs/generated/trace-e2e.json`.
- Overhead check: ingest p99 at a fixed rate with tracing off vs head sampling 1% vs 100% (record the numbers; tracing at 1% must cost < 5% p99).

### 2b.4 Done when

- [x] One tagged event produces one trace from ingest through Kafka to both sinks and the processor; outbox paths carry context.
- [x] Logs and exemplars link to traces in Grafana.
- [x] Collector tail sampling configured; overhead measured.

### 2b.5 Implementation notes

The design is in [docs/design/observability.md](../design/observability.md#traces).

- **`packages/telemetry`** (5 unit tests: sampling, header round trip, produce → consume parentage with the force flag
  kept across the hop, batch links, `traceBatch`). OpenTelemetry JS pinned to the SDK 2.x line (`sdk-trace-node` 2.12,
  instrumentations 0.223 / pg 0.76 / ioredis 0.71 / undici 0.33): the newer instrumentation line needs core 3.x, which
  the 2.x SDK cannot load beside it.
  - `startTelemetry()` instead of `initTelemetry()`, called by the `register` preload. ESM needs the loader hook
    registered before the app's imports, so: `make up` uses `node --import`, the image's entrypoint imports
    `register.js` statically and then the app dynamically, tests use `NODE_OPTIONS`.
  - The force flag is a propagator (reads `x-ep-trace: 1`) plus a sampler (`ep=force` in tracestate, `ep.force=true`
    attribute). Express/Nest instrumentation was not added: `HttpMetrics` renames the server span to the route
    template, which is all it would have given.
  - Outgoing HTTP / pg / ioredis / undici spans only inside a trace, so pollers make no root spans. ClickHouse calls
    are `clickhouse.<verb>` with `db.system`; table and rows are not attributes (they are in the query body).
- **Kafka** spans live in kafka-config's existing `createKafka()` wrappers (no call site changed): `<topic> publish`,
  `<topic> process` (parent = producer span; the header is rewritten so later readers continue from it), `<topic>
  batch` (links, max 10), and `traceBatch()` for work on buffered records (sink-clickhouse's `<table> flush`, the
  `clickhouse.insert` under it). No `kafka.produce batch` span in ingest-api's micro-batcher: each record already
  carries its own request's context, and its `publish` span is that request's child.
- **Processor and rule-engine, different from the plan:** each remembers the last sampled context (per tenant and
  type / per tenant) and continues it, because emission and evaluation run on timers outside the consuming batch. No
  link list on the aggregate (an extra header per record for little use).
- **Outbox, different from the plan:** the context travels in the row's existing `headers` jsonb (`enqueue()` adds it;
  the relay already copied headers). No `trace_context` column, no migration.
- **Exemplars:** every registry became OpenMetrics (`newRegistry()`, `/metrics` serves its content type); exemplars
  need it, and flipping per registry would have renamed counters. All counters already ended in `_total`. metrics-lint
  learned to skip the exemplar part of a line (5th unit test).
- **Logs** get `trace_id` / `span_id` from the active sampled span (logger's default context provider). A forced trace
  writes one info line per hop. **Shutdown** flushes spans (`flush_traces` phase, 2 s).
- **Collector** contrib 0.165 (memory limiter, tail sampling: errors, > 500 ms, `ep.force`, 5%), Tempo 2.10 (72 h).
  `k8sattributes` is deferred to 3a's values (no Kubernetes API in compose). Collector, Tempo, Loki and Alloy
  self-metrics are scraped.
- **Tests** (`tests/observability`, passing):
  - `[S7-F8.trace-event]`: one forced event → one trace with ingest `POST /v1/events`, `events.raw publish`, both
    consumers' `process`, `events_raw flush` with links, `clickhouse.insert`, `aggregates.out publish` and the agg
    sink's `process` (32-44 spans: it varies with how records share batches); its `trace_id` is in 10 Loki lines and a Prometheus exemplar.
  - `[S7-F8.trace-outbox]`: a rules lane with the preload; aggregates produced with a forced context (so the test does
    not depend on the running processor's timing) → FIRING → action → relay → notifier → webhook, all in that trace,
    notifier `process` a child of the relay's `publish`.
  - `[S7-F8.trace-overhead]`: ingest-api at 300 requests/s, off / 1% / 100%, 3 interleaved rounds: p99 69.7 / 70.7 /
    70.9 ms (+1.4% / +1.7%). On a laptop p99 is noisy (one off round hit 159 ms; a run during image builds gave
    110 / 108 / 116 ms), so the bar is 5% of the median plus 1 ms, and p50-p95 are recorded too.
- `OTEL_SDK_DISABLED`, `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_TRACES_SAMPLER_ARG` and `DEPLOYMENT_ENVIRONMENT` are in
  every `CONFIG.md`. The compose apps get `OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317`.

---

## Step 2c: Dashboards and logs backend (S7-F8, part 3)

**Owns:** "Grafana dashboards" of S7-F8 and the exit criterion "dashboards, traces, and logs cover the whole path".

### 2c.1 Logs backend

- Loki (single binary, filesystem storage, retention 3 days locally) and Grafana Alloy collecting container logs (compose: Docker logs; k8s: pod logs), parsing JSON, promoting only low-cardinality labels (`service`, `namespace`, `level`); `trace_id`, `tenant_id` stay as fields (queried with `| json`).
- Grafana datasources wired both ways: Loki → Tempo (derived field `trace_id`), Tempo → Loki (trace to logs).

### 2c.2 Dashboards (`deploy/observability/dashboards/stage-7/`, JSON generated by a script like Stage 6's `generate.py` so panels stay consistent)

| Dashboard | Contents |
| --- | --- |
| Pipeline overview | ingest rate / errors / p50-p99, Kafka produce rate, lag per group, sink and processor throughput, freshness, notification delivery latency, SLO status tiles (from 4a), deploy annotations (from 7b) |
| Service RED (templated by `service`) | rate, error ratio by code, latency heatmap with exemplars, in-flight, version breakdown (`ep_build_info`) |
| Consumers (templated by group) | lag per partition, records/s, batch duration, rebalances, assigned partitions, replicas (KEDA, from 6b) |
| Resources USE (k8s) | CPU usage vs request vs limit, **CPU throttling** (`container_cpu_cfs_throttled_periods_total / container_cpu_cfs_periods_total`), memory working set vs limit, OOM kills, restarts, node pressure, PVC usage and trend |
| Data plane | Kafka brokers (under-replicated, ISR shrinks, disk), Postgres (connections, replication lag, PgBouncer waits), Redis, ClickHouse parts and inserts — reuse Stage 4-6 panels where they exist |
| Envoy (filled in step 5) | downstream / upstream RPS, upstream 5xx, retries, outlier ejections, health check failures, connection pool overflow |
| Autoscaling (filled in step 6) | desired vs current replicas, HPA metric vs target, KEDA lag vs threshold, scale events |
| SLO (filled in step 4a) | SLI per SLO, error budget remaining, burn rates per window |

- Every dashboard provisioned from files in compose and as ConfigMaps (sidecar-loaded) in k8s; a test renders each JSON and fails on a panel whose query returns "no data" against a running stack after 2 minutes of load (`tests/observability/dashboards.int-spec.ts`, uses the Grafana API).

### 2c.3 Done when

- [x] Logs of every service searchable in Loki, linked to traces.
- [x] The dashboards above exist (Envoy, autoscaling and SLO panels are skeletons until their steps), and the no-data test passes.
- [x] `docs/design/observability.md`: what is measured where, naming, cardinality rules, sampling, retention.

### 2c.4 Implementation notes

- **Loki** 3.7 (single binary, tsdb v13, filesystem, 72 h) and **Alloy** 1.22. Alloy reads the Docker logs of the
  `eventpulse-apps` project and, beyond the plan, `.run/*.log`: `make up` runs services on the host, not in Docker.
  Labels `service`, `level`, `source` only.
- **Grafana:** Tempo and Loki datasources; Loki `trace_id` derived field → Tempo; Tempo → Loki (trace to logs) and →
  Prometheus; Prometheus exemplars → Tempo.
- **Dashboards:** `generate.py` writes 8 JSON files (57 panels) into the "Stage 7" folder; `make dashboards`
  regenerates them. Panels that cannot have data yet are flagged `"ep": {"expect": reason}` (24: Resources USE is k8s
  only; Envoy, autoscaling, SLO and deploy markers wait for steps 5, 6b, 4a, 7b; notifier panels need a notifier
  running). The 5xx ratio uses `or vector(0)` so a clean run is 0, not empty.
- **No-data test** (`dashboards.int-spec.ts`): 70 s of load instead of 2 minutes (every panel's window is shorter);
  `$service` / `$group` become `.+`; 29 panels checked, 24 skipped, all with data.
- **RAM** of the new containers, measured after the tests / limit: collector 66 / 300 MiB, Tempo 130 / 512, Loki 70 / 384, Alloy 47 / 256 (313 MiB in all, about what the k3d budget assumed; recorded in `deployment.md`).

---

## Step 3a: Cluster bootstrap and the data plane on Kubernetes (S7-F2, part 1)

**Owns:** the Kubernetes and stateful-systems parts of S7-F2; the ADR on where stateful systems run (PRD prerequisites table).

### 3a.1 Cluster

- `deploy/k3d/cluster.yaml`: 1 server + 2 agents (so anti-affinity, drains and topology spread mean something), local registry `k3d-ep-registry.localhost:5005`, port mapping host `:18080` → Envoy NodePort, host `:3000` → Grafana, k3s flags: disable Traefik and the built-in ServiceLB (Envoy is our edge), keep metrics-server (k3s bundles it). Nodes labeled `topology.kubernetes.io/zone=z1|z2|z3` to exercise topology spread.
- Namespaces: `ep-app`, `ep-data`, `ep-observability`, `ep-system` (operators). Each gets a `LimitRange` (default requests so nothing is BestEffort) and a `ResourceQuota` sized from the RAM budget.

### 3a.2 Operators and platform charts (pinned versions, installed by helmfile)

- **Strimzi** (Kafka operator), **KEDA**, **kube-prometheus-stack** (Prometheus Operator, Prometheus, Alertmanager, Grafana, kube-state-metrics, node-exporter), **OpenTelemetry Collector** (Helm chart, our config from 2b), **Tempo**, **Loki**, **Alloy**.
- Values in `deploy/helm/ep-observability/` with local sizing (Prometheus retention 2 days, 1 replica) and cloud sizing.

### 3a.3 `ep-data` chart

| System | How | Notes |
| --- | --- | --- |
| Kafka | Strimzi `Kafka` + `KafkaNodePool` (3 combined controller/broker nodes, KRaft), JBOD PVCs; `KafkaTopic` CRs for **every** topic in `packages/kafka-config` with partitions and RF from values (replaces `kafka-init`); kafka-exporter (Strimzi's) for lag | `min.insync.replicas=2`, rack awareness from node zone labels |
| Schema Registry | Deployment, 1 replica | Points at the Strimzi bootstrap service |
| Postgres fleet | StatefulSets: `pg-core` (primary + streaming replica, the Stage 6 replication init scripts and `pg_hba`), `pg-shard-2`, `pg-shard-3`, (`pg-shard-4` behind a flag), `pg-directory`; postgres-exporter | Failover keeps the Stage 6 fenced procedure, ported to `kubectl exec` (`scripts/k8s/pg-failover.sh`) |
| PgBouncer | Deployment ×2, config from the Stage 6 `pgbouncer.ini` template, pgbouncer-exporter | Services connect only through it (S6-F3 rule kept) |
| Redis | StatefulSet `redis-main` (primary + replica) + 3 Sentinels (Sentinel group `ep-main`), StatefulSets for limiter and cache ring nodes; redis_exporter | Rings seeded from the directory as in Stage 6 |
| ClickHouse | StatefulSet, 1 replica, users and settings from `clickhouse/` config | `external` mode supported |

- Every system: `external: { enabled: false, host: ..., port: ... }`; when enabled, the chart renders an `ExternalName` (or Service + EndpointSlice for an IP) with the same in-cluster name, so application values never change.
- StorageClass: local-path (k3s) locally; cloud values use the EBS CSI class from Terraform (8a) with tags.
- PodDisruptionBudgets for each stateful system (Kafka handled by Strimzi; Postgres primary `maxUnavailable: 0` is **not** used, it would block every drain; use `minAvailable` on the replica set level and document the drain procedure in the runbook).

### 3a.4 ADR

- `docs/adr/0028-stateful-systems-on-kubernetes.md`: choices per system (operator vs StatefulSet vs external), storage and failure modes of each, what Kubernetes does and does not do for them (a StatefulSet does not fail over Postgres), the RAM measurement, the external fallback.

### 3a.5 Tests

- `make k8s-cluster-up` creates the cluster from nothing in < 3 minutes; second run is a no-op.
- Data plane health: all StatefulSets ready; `kafka-topics --describe` from a debug pod shows every topic with the configured partitions and RF 3; Postgres replica streaming (lag metric present); Sentinel reports a primary; ClickHouse answers.
- Delete one Kafka broker pod and the Postgres replica pod: both come back with their data (PVC reattached).
- `helm template` of `ep-data` with local and cloud values passes kubeconform (with CRD schemas) and `helm unittest`.

### 3a.6 Done when

- [x] Cluster, namespaces, quotas and operators up with one command.
- [x] Every data system runs in the cluster (or external, by values) and is monitored.
- [x] ADR 0028 written; RAM measured against the budget.

### 3a.7 Implementation notes

The design is in [ADR 0028](../adr/0028-stateful-systems-on-kubernetes.md); topology, commands, environments and the
measured RAM in [deployment.md](../design/deployment.md#the-system-on-kubernetes-steps-3a-3b).

- **Cluster** (`deploy/k3d/cluster.yaml`, `make k8s-cluster-up`): k3s v1.37.2 (= the kubectl pin), 1 server + 2
  agents in zones z1-z3, registry `k3d-ep-registry.localhost:5005`, Traefik and ServiceLB off, ports on 127.0.0.1
  only. From nothing in 18 s (100 s the first time, pulling k3s); a second run is a no-op (0.5 s). Three additions
  found while building:
  - `serialize-image-pulls=false` and seeding the nodes with the images compose already pulled
    (`deploy/k3d/seed-images.txt`, imported into every node's containerd; `k3d image import` had left two nodes
    without them): the first install otherwise spent most of its time downloading each image three times, one at a
    time, over Wi-Fi.
  - **Host inotify limits**: after a reboot one node stayed NotReady (containerd's CRI plugin: "too many open files"
    for an fsnotify watcher; three k3s nodes share root's 128 inotify instances). `cluster-up.sh` now refuses below
    512 / 262144 and prints the sysctl (`fs.inotify.max_user_instances=1024`, `max_user_watches=524288`).
  - `make up` refuses while the cluster runs, `cluster-up` while compose runs (RAM budget; `FORCE=1`).
- **Namespaces** (`deploy/helm/ep-cluster`): ep-system, ep-data, ep-app, ep-observability, each with a LimitRange and
  a ResourceQuota from the budget; ep-app default-deny NetworkPolicy (k3s enforces NetworkPolicy).
- **Operators and platform charts** (helmfile, pinned, each at least 2 weeks old): Strimzi 1.3.1 (Kafka 4.3.1: Strimzi
  has 4.3.1, not compose's 4.3.2), KEDA 2.21.1, kube-prometheus-stack 93.6.1, opentelemetry-collector 0.182.0
  (contrib 0.165.0, the compose collector config read from `deploy/observability/otel/collector.yaml` plus
  `k8sattributes`), tempo 1.24.4 (Tempo 2.9.0: the chart's newest), loki 7.6.0, alloy 1.16.0 (pod logs through the
  API, `deploy/observability/alloy/k8s.alloy`: one unprivileged Deployment, no host mounts). Values in
  `deploy/helm/ep-observability/values/` and `deploy/helm/operators/`; the Stage 7 dashboards and the stage-7 rules
  as ConfigMaps / PrometheusRule (`ep-observability` chart, linked from their compose sources).
- **ep-data**, different from the plan in three places:
  - the core pair is two single-pod StatefulSets named `postgres` / `postgres-replica`, not one `pg-core` StatefulSet,
    so the Stage 6 marker (`core_primary = 'postgres'`), node entrypoint and failover script work unchanged;
  - every Service keeps its compose name (pgbouncer.ini, sentinel addresses unchanged); Redis nodes announce
    `<name>.ep-data.svc` so Sentinel hands clients in ep-app an address they resolve;
  - pg-shard-4 runs locally (the directory always registers s4, and the relay, partition-maint and tenant-migrator
    connect to every registered shard; ~50 MB).
  The Stage 6 files are linked into the chart (`files/` symlinks to `infra/compose/`). Exporters run as sidecars
  (postgres, pgbouncer, redis), Kafka through the Strimzi metrics reporter + kafka-exporter; ServiceMonitors /
  PodMonitor for each. External mode per system (ExternalName, or Service + EndpointSlice for an IP). PDBs: core pair
  (one at a time), Sentinels (quorum), PgBouncer; none on single-pod systems (would block drains).
- **Bugs found by the install**: Helm reads numbers as floats, so `retention.ms: 1209600000` rendered as `1.2096e+09`
  and Kafka refused the topic (integers are rendered as integers now, in topics and in service env; tested);
  Schema Registry restarts until Kafka is up, which passed the Deployment's 600 s progress deadline on a first
  install (now 1800 s).
- **Failover on Kubernetes** (`scripts/k8s/pg-failover.sh`, `make k8s-pg-failover[-drill]`): the Stage 6 procedure;
  fence = scale the StatefulSet to 0; pg_rewind inside the fenced pod; PgBouncer repointed through its ConfigMap and,
  for an immediate RELOAD, `/tmp/pgbouncer/core-hosts` in every pod (`render.sh` reads it; absent in compose). The
  drill passes: write outage 3.6 s / 4.3 s. It found a bug in both scripts (pg_rewind right after a promotion copied
  a control file still naming the old timeline): `CHECKPOINT` after promote and before rewind. Runbook:
  `docs/runbooks/failover.md`, "On Kubernetes" and "Node drain".
- **Tests**: `make k8s-data-health RESILIENCE=1` passes (13 topics with their partitions and RF 3, no under-replicated
  partitions, replica streaming and its lag metric, Sentinels agree, rings and ClickHouse answer; a deleted broker
  back on its PVC in sync; the deleted replica resumes from its own volume and replays what was written meanwhile).
  `helm unittest` for ep-data (12), ep-cluster (3), ep-observability (3); kubeconform with the CRD schemas of the
  pinned charts (`make k8s-validate`).
- **RAM**: 9.1 GB for the whole system (budget 8.8), 2.9 GB left on the host: fits, at the edge
  ([measured](../design/deployment.md#ram-measured-on-k3d-step-3a)).

---

## Step 3b: Application charts and one-command deploy (S7-F2, part 2)

**Owns:** the rest of S7-F2: "Helm charts with per-environment values; a single command deploys the whole system to local k3d"; the Manifest and Smoke rows of the Test plan.

### 3b.1 `ep-service` library chart

Templates every service uses, all driven by values:

- **Deployment** with: `strategy.rollingUpdate { maxSurge: 1, maxUnavailable: 0 }` (default); `terminationGracePeriodSeconds` (default 40); `securityContext` (runAsNonRoot, uid 65532, readOnlyRootFilesystem, drop ALL caps, seccomp RuntimeDefault); `emptyDir` at `/tmp`; probes from values with the PRD's defaults (readiness `/readyz` period 2 s; liveness `/healthz` period 10 s failure 3; startup `/healthz` failure 30 period 2); `lifecycle.preStop.sleep.seconds` (default 8); topology spread (zone and hostname, `whenUnsatisfiable: ScheduleAnyway` locally, `DoNotSchedule` in cloud values) and pod anti-affinity (preferred); `NODE_OPTIONS=--max-old-space-size` computed from the memory limit (75%) in the template; resources (requests always; memory limit always; **CPU limit off by default**, a value turns it on — the choice is recorded in ADR 0029 below); env from a ConfigMap + `envFrom` Secret refs + `*_FILE` mounted secrets; `SERVICE_NAME`, `SERVICE_VERSION` (image tag), `OTEL_*` env, `HOSTNAME` from the pod name.
- **Guardrails in templates** (`fail` at render time): `terminationGracePeriodSeconds` must exceed `preStop.sleep + SHUTDOWN_DEADLINE_MS`; a liveness probe path other than `/healthz` is rejected; memory limit required; `maxReplicas` ≤ partitions for consumers (6b).
- **Service** (ClusterIP + headless for Envoy STRICT_DNS), **PodDisruptionBudget** (`maxUnavailable: 1`, never `0`), **ServiceMonitor**, **ConfigMap**, **NetworkPolicy** (default deny in `ep-app`, allow from Envoy to APIs, from apps to `ep-data`, from Prometheus to metrics ports), **HPA** and **ScaledObject** stubs (filled in 6a/6b), **PrometheusRule** passthrough.
- `values.schema.json` for the library and every service chart, so a typo in values fails `helm lint`.

### 3b.2 Per-service charts

- `deploy/helm/<service>/` depend on `ep-service` and contain only values defaults and anything special: sink-clickhouse (one Deployment per role, prepared here, used in 6b), outbox-relay / partition-maint / tenant-migrator (2 replicas, no autoscaling, session-pool DB URLs), webhook-sim (local and CI only), canary (4a).
- `ep-jobs` chart: Helm hook Jobs (`pre-install,pre-upgrade`, weights in order): Postgres migrations (core, shards, directory), ClickHouse migrations, schema registration (`tools/schema-check register`), directory seed and shard bootstrap (Stage 6 commands), tenant seed (local/CI only). Jobs are idempotent (they already are in compose), have `backoffLimit`, `activeDeadlineSeconds`, and fail the release on failure.

### 3b.3 Secrets

- Charts reference Secrets by name only; nothing secret in the repo or in values files.
- Local / CI: `scripts/k8s/secrets.sh` generates random passwords and keys once per cluster (DB users, ClickHouse users, webhook signing keys, seeded API keys) and creates the Secrets; prints where to read them, never the values.
- Cloud: values point at Secrets created from AWS SSM Parameter Store by the cluster bootstrap (8a) — same names, so charts do not change.

### 3b.4 Values per environment and helmfile

- `values-local.yaml` (reduced topology, 1-2 replicas, small resources, `METRICS_TENANT_LABELS=true`, webhook-sim on), `values-ci.yaml` (even smaller, 1 replica, no Tempo/Loki), `values-cloud.yaml` (3 API replicas, PDBs strict, topology spread `DoNotSchedule`, cloud StorageClass, spot tolerations for stateless pods only, on-demand node affinity for Kafka/Postgres), `values-demo.yaml` (tiny, always on).
- `deploy/helmfile.yaml.gotmpl`: environments `local`, `ci`, `cloud-test`, `demo`; releases in order with `needs`: operators → `ep-observability` → `ep-data` → `ep-jobs` → apps → Envoy (step 5). `helmfile -e local diff` shows changes before apply.

### 3b.5 One command

- `make k8s-up` → `scripts/k8s/up.sh`: tools check → cluster (3a) → `make images PUSH=1 REGISTRY=k3d-ep-registry.localhost:5005` → secrets → `helmfile -e local apply` → wait for rollout of every release → `scripts/k8s/smoke.sh`. Prints the URLs (Envoy, Grafana) and the total time. Idempotent: running it again upgrades in place.
- `make k8s-down` deletes the cluster (volumes go with it); `make k8s-status` prints releases, pods not ready, and lag.

### 3b.6 Smoke test (`scripts/k8s/smoke.sh`, reused by CD in 7b)

- Through the edge (Envoy from step 5; before step 5, port-forward to ingest-api): create a test tenant via admin-api, post one tagged event, poll query-api until the event is visible in the raw lookup and in the 1-minute aggregate; assert within the freshness SLO (5 s, per PRD). Also: `/readyz` of every Deployment, every consumer group has members, no pod restarted during the smoke. Exit code and a JSON summary.

### 3b.7 Tests

- `helm lint` and `helm unittest` for every chart (guardrail failures tested: bad grace period, liveness on `/readyz`, missing memory limit).
- `helm template` for every environment → kubeconform with CRD schemas → zero errors; `trivy config` on the rendered manifests (no critical misconfigurations: root user, privileged, missing limits).
- `make k8s-up` from nothing: everything ready, smoke passes; run it twice (idempotent); `make k8s-down` leaves no k3d cluster or registry container.
- Existing suites still pass against compose (no regression from the config and logging changes).

### 3b.8 Done when

- [x] One command deploys the whole system to k3d and the smoke test passes.
- [x] Per-environment values exist for local, CI, cloud-test and demo; templates are identical across them.
- [x] Charts lint, unit-test and validate clean; no secret in the repo.
- [x] ADR 0029 (CPU limits and requests policy) and ADR 0030 (probe policy) written.

### 3b.9 Implementation notes

- **`ep-service`** (library): Deployment (rolling surge 1 / unavailable 0, grace 40, hardened security context, `/tmp`
  emptyDir, the PRD probes, preStop `sleep` action: the images have no shell, heap = 75% of the memory limit,
  topology spread by zone and host, preferred anti-affinity, env ConfigMap + `secretKeyRef` + `*_FILE` mounts),
  Service (+ headless for Envoy), PDB, ServiceMonitor, NetworkPolicy, HPA / ScaledObject stubs, PrometheusRule
  passthrough; sink-clickhouse-style `roles` (one Deployment per role) ready for 6b. Defaults live in the library
  (`_defaults.tpl`) and are merged with a recursive merge that keeps an explicit `false` / `0` (Sprig's merge drops
  them: `pdb.enabled: false` would have been ignored). Render-time guards: grace > preStop + `SHUTDOWN_DEADLINE_MS`,
  liveness only `/healthz`, memory limit, maxReplicas <= partitions, PDB never 0. One shared `values.schema.json`
  (unknown keys fail lint). Policies: [ADR 0029](../adr/0029-cpu-requests-and-limits.md),
  [ADR 0030](../adr/0030-probe-policy.md).
- **Service charts**: 10 services + webhook-sim, values only (port, replicas, env, secret refs, resources, network
  peers). Not built: canary (step 4a). ingest-api runs `AUTH_SOURCE=postgres` in the cluster (keys created through
  admin-api must work; the env-only default refused them: found by the smoke test).
- **`ep-jobs`**: hook Jobs in make up's order (weights -20..-14): migrate-core, migrate-shards, migrate-directory,
  ch-migrate, register-schemas, seed-tenants (local / ci), bootstrap-directory; plus the jobs' NetworkPolicy and the
  ring seed ConfigMap `ep-rings` (in-cluster addresses, also mounted by every service as `REDIS_RINGS_FILE`).
  Code changes for the cluster: shard-migrator registers the shards with `SHARD_DSN_HOST`
  (`pgbouncer.ep-data.svc:6432`) and seeds the rings from `RINGS_SEED_FILE`.
- **Bug found** (step 1b's config loader): `REDIS_RINGS_FILE` (a path the service reads, set by the image) was taken
  by the `<NAME>_FILE` secret convention as `REDIS_RINGS` = the file's JSON, and every ring user refused to start in a
  container. `applySecretFiles` now skips settings whose own name ends in `_FILE` (`PATH_SETTINGS`; tested).
- **Secrets** (`scripts/k8s/secrets.sh`): generated once per cluster from `openssl rand`, written through files, never
  printed; DB URLs derived from the Postgres secret. `trivy fs --scanners secret deploy/`: none.
- **Environments** (`deploy/helm/environments/`): `<env>/env.yaml.gotmpl` + `_shared/*.gotmpl` + per-release overrides
  for local, ci, cloud-test, demo; the table is in deployment.md. All four render and validate; templates are the
  same for all.
- **helmfile**: pinned 1.8.4 instead of step 0's 1.1.3 (1.1.3 calls `helm version --client`, which Helm 4 removed).
  `make k8s-diff` after an apply: no changes (`--detailed-exitcode` 0).
- **One command** (`make k8s-up`): tools, cluster, images (`make images`; a dirty tree's tag now carries a hash of the
  diff, so a rebuilt image always rolls out), push, namespaces, secrets, `helmfile apply`, smoke. Measured: 1 091 s
  with a full image rebuild (817 s of it the build), the apply and smoke ~4.5 min on a warm cluster.
- **Smoke** (`make k8s-smoke`) passes: tenant through admin-api (placed on s3), key, one traced event, raw lookup
  visible in 1.2 s and the 1-minute aggregate in 1.25 s (SLO 5 s), all 5 consumer groups with members, no pod
  restarted (compared per pod, so a rollout finishing during the smoke is not counted). Port-forward until Envoy (5).
- **Validation** (`make k8s-validate`, no cluster): helm lint + unittest for 15 charts (48 tests, 17 of them
  ingest-api's guardrail and switch tests), every environment through kubeconform strict with the CRD schemas extracted from the pinned charts
  (KEDA's own CRD objects skipped: no schema for CRDs themselves), trivy config on our manifests: no CRITICAL.
- **Not done here**: `make k8s-down` followed by a full `make k8s-up` from nothing in one go (done in pieces: cluster
  from nothing, every release, a second apply with no changes); the existing compose suites run again at the end of
  the step (`make up`), the full Stage 0-6 suites at the stage close (per the plan's testing rhythm).

---

## Step 4a: SLIs, SLOs and burn-rate alerts (S7-F9, part 1)

**Owns:** "SLOs with multi-window burn-rate alerts" of S7-F9; the Alert rules row of the Test plan; the Invariant row of the SLO table ("zero acknowledged events lost, tested continuously").

### 4a.1 `deploy/observability/slo.yaml` (source of truth)

| SLO | SLI (good / valid) | Target | Window |
| --- | --- | --- | --- |
| `ingest-availability` | valid `POST /v1/events` answered 202 / all valid requests (valid = not 4xx; 429 and 413 are the tenant's fault and excluded; 503 counts as bad) | 99.9% | 30 d |
| `ingest-latency` | 202 responses with duration ≤ 50 ms / all 202 | 99% | 30 d |
| `freshness` | freshness probes with ingest-to-queryable ≤ 5 s / all probes | 99% | 30 d |
| `notification-delivery` | actions whose first webhook attempt started ≤ 60 s after the transition to firing / all actions | 99% | 30 d |

- Each entry: name, description, SLI as PromQL good/total expressions on the standard metrics, target, window, the alert policy (page/ticket windows), runbook path, owner.

### 4a.2 SLI metrics that must exist

- Ingest: `http_server_requests_total{service="ingest-api",route="/v1/events"}` and the duration histogram with a 0.05 bucket (2a).
- Freshness: the query-api prober already measures ingest-to-queryable; expose it as a histogram `ep_freshness_seconds{path}` with buckets including 5, plus `ep_freshness_probes_total{outcome}` (a probe that never becomes visible within 60 s counts as bad, not as missing).
- Notification: new notifier histogram `ep_notifier_first_attempt_delay_seconds` (transition `created_at` → first attempt start), buckets including 60, no endpoint label.
- **Canary (`tools/canary`, Deployment, 1 replica, `:8120`):** every 5 s sends one event with `x-ep-trace: 1` through Envoy for a dedicated canary tenant, remembers acknowledged ids, and checks after a grace period (default 60 s) that each one is in ClickHouse. Metrics: `ep_canary_sent_total`, `ep_canary_acked_total`, `ep_canary_verified_total`, `ep_canary_lost_total`, `ep_canary_visibility_seconds`. Alert `AcknowledgedEventLost` (page) on any `increase(ep_canary_lost_total[10m]) > 0`. It is the continuous form of the audit; it never deletes data and its tenant is excluded from tenant dashboards.

### 4a.3 `tools/slo-gen`

- Reads `slo.yaml`, writes `deploy/observability/rules/slo.generated.yml`: recording rules `slo:sli_error:ratio_rate<window>` for 5m, 30m, 1h, 2h, 6h, 1d, 3d; burn-rate alerts per SLO following the PRD's pairs:
  - **page:** 14.4× over 1 h AND 14.4× over 5 m; 6× over 6 h AND 6× over 30 m;
  - **ticket:** 1× over 3 d AND 1× over 6 h;
  - each with `labels: {severity, slo}` and `annotations: {summary, runbook_url, dashboard_url}`.
- Also writes the SLO table for `docs/slo.md` and error-budget recording rules (`slo:error_budget_remaining:ratio`).
- Deterministic output; `make slo-gen` regenerates; CI fails when the committed file differs from the generated one.
- Low-traffic guard: alerts require a minimum request rate in the long window (documented), so one failed request at night does not page.

### 4a.4 One rules source for compose and k8s

- Move `infra/compose/prometheus/rules/*.yml` and the tests to `deploy/observability/rules/` and `deploy/observability/tests/`; compose mounts the new path; the `ep-observability` chart wraps each file in a `PrometheusRule` (a helper template reads the files; no copy).
- Label alignment: rules use `service`/`job` labels that exist in **both** environments (ServiceMonitor relabeling sets `job` = service name to match compose).

### 4a.5 Tests

- `promtool test rules` (`deploy/observability/tests/slo.test.yml`) with synthetic series for every SLO: steady 0.05% errors → no alert; 2% errors for 10 m → fast-burn page fires after the 5 m confirmation and resolves after errors stop; 0.7% for 7 h → slow-burn page; 0.15% for 3 d → ticket only; low-traffic case → no page. Canary loss → page. Freshness and delivery SLOs each have a fire and resolve case.
- `tools/slo-gen` unit tests (golden file).
- Live check on compose and k3d: the SLO dashboard shows all four SLIs with data; inject 5xx (fault injector on ingest-api) for a few minutes with shortened windows in a test profile (`slo.test-profile.yaml`, windows divided by 60) → the page alert fires in Alertmanager.

### 4a.6 Done when

- [x] `slo.yaml` covers the four SLOs; every SLI metric exists and has data. *(Compose: three of four live; the notification SLI live on k3d in step 5's run: `make k8s-smoke SMOKE_ALERT=1`.)*
- [x] Canary runs and its loss alert is unit tested.
- [x] Burn-rate rules generated, `promtool` tests pass, one rule source serves compose and k8s.

### 4a.7 Implementation notes

The SLO document is [docs/slo.md](../slo.md); the design summary in [observability.md](../design/observability.md#slos-and-alerting-steps-4a-4b).

- **`deploy/observability/slo.yaml`**: the four SLOs with their SLIs as PromQL selectors (`good`, `total`, optional
  `total_extra`), target, window, `min_events` (the low-traffic guard), runbook, owner; the alert policy (fast page
  14.4x 1h/5m, slow page 6x 6h/30m, ticket 1x 3d/6h).
  - **ingest-latency** counts every response, not only the 202s: the duration histogram has no status code label
    (adding one multiplies its series); the 4xx are a small, fast minority. Recorded as a blind spot.
  - **freshness** uses the existing prober histogram `ep_freshness_seconds{path="mv"}` (it already had a 5 s bucket)
    plus `ep_freshness_probe_timeouts_total{path="mv"}` as bad events, instead of a new `ep_freshness_probes_total`.
  - **notification-delivery**: new `ep_notifier_first_attempt_delay_seconds` (attempt 1 only, no endpoint label).
  - Single-service metrics are matched by name, not `service` (compose has no `service` label on them; k8s adds one).
- **`tools/slo-gen`** (10 unit tests, golden file): recording rules per window, error budget, burn-rate alerts with the
  guard; the SLO and alert tables of docs/slo.md and the inventory of docs/alerts.md between GENERATED markers; a test
  profile (`--profile test`: windows / 60, names `slo_test:`, label `profile=test`, so it loads next to production).
  `make slo-gen`, `make slo-check` (stale files, runbooks, promtool). New dependency `yaml` 2.9.1 (September 2026).
- **One rule source**: `infra/compose/prometheus/{rules,tests}` moved to `deploy/observability/{rules,tests}`; compose
  mounts it, the ep-observability chart wraps every file in a PrometheusRule (Files.Glob). Rules use `service` and
  metric names, so the ServiceMonitor `job` relabeling of the plan was not needed.
- **Canary** (`tools/canary`, MODE=canary, :8120; 8 unit tests): one traced event every 5 s for the reserved tenant
  `__canary`, each acknowledged id looked up in ClickHouse (`eventpulse_reader`) until visible; lost after 60 s; a
  failed lookup decides nothing; bounded pending set. `AcknowledgedEventLost` (page), `CanaryStalled` (ticket). Image
  `eventpulse/canary`, chart `deploy/helm/canary`; compose: `make up` starts it when ingest-api has a `<key>:__canary`.
- **Fault injection for the live check**: ingest-api arms `FAULT_ERRORS=api:before-produce=...` (a 500 before the
  produce, idempotency key released; tested).
- **promtool** (`deploy/observability/tests/slo.test.yml`, through `ALERTS` so the live-value annotations do not make
  the cases brittle): steady 0.05% nothing; 20% for 10 m the fast page fires and resolves; 0.7% for 7 h the slow page
  (and the ticket); 0.15% for 3 d the ticket only; one failed request at night nothing (guard); latency, freshness
  (timeouts as bad) and delivery each fire and resolve; budget exhausted; canary loss; data-plane pages; the Watchdog.
  Two of my first expectations were wrong (the 7 h case also raises the ticket; 30% slow for 15 m is under 14.4% of an
  hour), and the cases were fixed to what the policy says.
- **Live** (`make alerting-int`, compose, `docs/generated/alerting.json`): SLIs with data (ingest x2, freshness), the
  canary 0 lost; 100% injected 500s on a second ingest-api (:8001) with the test profile: the fast-burn page reached
  `/alerts/page` after 47 s and resolved 8 s after the errors stopped. The k3d live run is not done in this step.
- **SLO dashboard** (`make dashboards`): SLI over 30 d, budget remaining, burn rates per window
  (`ratio / (1 - slo:objective:ratio)`), canary and deadman panels; the no-data test checks 37 panels, all with data.

---

## Step 4b: Alert routing, runbooks and alert quality (S7-F9, part 2)

**Owns:** "each paging alert has a runbook" of S7-F9; PRD goal 4 "noisy alerts were removed"; Artifact 1 (runbooks) and Artifact 2 (SLO document).

### 4b.1 Alertmanager

- `deploy/observability/alertmanager/config.yml`: route by `severity`: `page` → receiver `pager` (local: webhook-sim path `/_alerts/page` and a desktop-notification script; cloud: email or Slack via a Secret), `ticket` → `tickets` (local: a file sink via webhook-sim; cloud: email). `group_by: [alertname, slo]`, `group_wait 30s`, `repeat_interval 4h` for pages. Inhibition: a firing `ClusterDataPlaneDown`-type page inhibits the symptom pages it causes.
- **Watchdog (dead man's switch):** an always-firing `Watchdog` alert routed every minute to a heartbeat receiver; a tiny `deadman` checker (its own pod in `ep-app`, outside the monitoring namespace, built from `tools/canary` with `MODE=deadman`) receives the heartbeats and, when they stop for 3 minutes, raises the alarm through a path that does not depend on Prometheus or Alertmanager (locally: a log line at `error` plus a POST to webhook-sim `/_alerts/deadman`; in cloud: an external heartbeat service URL from values). This is the "watch the watchers" piece that I12 will test.
- Deploy annotations: CD (7b) posts Grafana annotations; dashboards show them.

### 4b.2 Alert inventory and quality

- `docs/alerts.md` (generated from the rule files by a script): every alert, severity, SLO or cause, runbook link.
- Inventory every Stage 0-6 alert. Rule: **only symptom alerts page** (SLO burn rates, canary loss, data-plane total loss, watchdog). Cause-based alerts (CPU, queue depth, skew, partition count low, replica lag) become `ticket` or dashboard-only; record each change and why in `docs/alerts.md`.
- A CI check (`tools/slo-gen check-runbooks`): every `severity="page"` alert has `runbook_url` pointing to an existing file in `docs/runbooks/`, and every runbook has the required sections.

### 4b.3 Runbooks (`docs/runbooks/`)

One per paging alert, sections: **Symptoms, Impact, Likely causes, Diagnosis steps (exact commands and dashboard links), Mitigation, Escalation, Verification, Related**. At least:

- `ingest-availability.md`, `ingest-latency.md`, `freshness.md`, `notification-delivery.md`, `acknowledged-event-lost.md`, `watchdog.md`, `kafka-under-replicated.md` (if it pages), `pg-primary-down.md` (links the Stage 6 failover runbook).
- Existing Stage 3-6 runbooks updated with the Kubernetes commands next to the compose ones.

### 4b.4 `docs/slo.md`

SLIs and why each is measured where it is, targets, windows, the generated alert table, the **error budget policy** (what happens at 50% / 100% budget burned: freeze risky deploys, prioritize reliability work; who decides), how to change a target, known blind spots.

### 4b.5 Tests

- `promtool check config` on Alertmanager config; `amtool config routes test` cases: a page goes to `pager`, a ticket to `tickets`, inhibition works.
- Runbook check passes in CI.
- Live: stop Alertmanager → deadman pages within 3 minutes (local notification visible); start it again → resolves.

### 4b.6 Done when

- [x] Pages and tickets route correctly; the watchdog and deadman work.
- [x] Every page has a runbook (CI-enforced); cause-based alerts demoted and documented.
- [x] `docs/slo.md` with the error budget policy.

### 4b.7 Implementation notes

- **Alertmanager** v0.35.0 (kube-prometheus-stack's version) added to compose (:9093); one config,
  `deploy/observability/alertmanager/config.yml`: page -> `pager`, ticket -> `tickets`, info|none -> nowhere, Watchdog
  -> `deadman` every minute; group_by alertname+slo, group_wait 30 s, pages repeat every 4 h. Kubernetes reads the same
  file through helmfile (`values/kube-prometheus-stack-alertmanager.yaml.gotmpl`), only the receiver hosts change.
  Locally the receivers are webhook-sim paths `/alerts/page`, `/alerts/ticket`, `/alerts/deadman` (not `/_alerts/...`:
  webhook-sim treats `/_` paths as its control API). No desktop notification script: webhook-sim keeps every
  notification inspectable (`/_received`), which the live test reads.
- **Inhibition**: `KafkaBrokersDown` (`max(kafka_brokers) < 2`) and `PostgresCoreDown` (admin-api's replication
  heartbeat writes attempted, none succeeding: the core primary as the services see it, the same in both
  environments) page with `cause=data-plane` and hold back the SLO and canary pages. Checked live by posting synthetic
  alerts to Alertmanager's API: the burn page was `suppressed`, inhibited by 1.
- **Watchdog and deadman** (`tools/canary` MODE=deadman, :8121, its own Deployment in ep-app): silence of 3 minutes
  -> an error log line and a POST to `DEADMAN_ALERT_URL`, resolved on the next heartbeat. Live: Alertmanager stopped,
  the alarm 111 s later (3 min after the last heartbeat), resolved 39 s after the restart.
- **Severities and demotions**: page | ticket | info | heartbeat (checked). 24 Stage 6 `warning` alerts became
  tickets, `CoreSplitBrain` (critical) the one Stage 6 page, info unchanged; each with its reason in
  [docs/alerts.md](../alerts.md) (generated inventory: 48 alerts, 12 pages).
- **Runbooks**: ingest-availability, ingest-latency, freshness, notification-delivery, acknowledged-event-lost,
  watchdog, kafka-brokers-down, pg-primary-down, core-split-brain, each with the eight sections; every metric they cite
  checked against the code (three names corrected while writing). The ten Stage 3-6 runbooks got an "On Kubernetes"
  table next to their compose commands. `make slo-check` enforces the sections for every page.
- **amtool** (`make alertmanager-test`): config valid, 10 routing cases (incl. kube-prometheus-stack's own
  warning/critical, which land in tickets).
- **Found on the way**: a lifecycle unit test flaked under load (an upper bound on a 20 ms sleep); now a lower bound.
- **Open**: the ep-observability chart's old `files/rules` symlink (to the moved `infra/compose/prometheus/rules`) must
  be deleted by hand before `make k8s-validate` passes again (the safety check of this session refuses deletions);
  the chart already reads the new link `files/alert-rules`.

---

## Step 5: Envoy in front of the APIs (S7-F6)

**Owns:** S7-F6 "Nginx or Envoy in front with tuned keepalive, timeouts, and health checks".

### 5.1 Configuration (`deploy/envoy/envoy.yaml`, templated only for hostnames and numbers from values)

- **Listeners:** `:8080` HTTP/1.1 and h2c (HTTP/2 downstream), optional TLS listener for cloud (`:8443`, certificate from a Secret). Admin `:9901` bound to localhost in the pod, scraped through a sidecar-free stats route (`/stats/prometheus` exposed on a separate metrics listener).
- **Routes:** `/v1/events` → `ingest`, `/v1/query/*` (actual query-api prefixes) → `query`, `/v1/admin/*` → `admin` (admin restricted by an allow-list or a header check in cloud values). Request ID generation (`x-request-id`) propagated; trace context (`traceparent`) passed through and Envoy's own tracing to the OTel Collector (the proxy hop appears in the trace).
- **Upstream clusters:** STRICT_DNS on each headless Service (only ready pods resolve), `dns_refresh_rate: 1s`, `respect_dns_ttl: true`; HTTP/1.1 upstream with a connection pool: `max_requests_per_connection` high, `common_http_protocol_options.idle_timeout` **lower** than the Node `keepAliveTimeout` (Node 5 s default → set Node 65 s, Envoy 60 s: Envoy always closes first, so it never sends on a socket Node just closed).
- **Timeouts:** route `timeout` (ingest 2 s, query 10 s, admin 5 s), `per_try_timeout` equal for ingest (no hidden extra tries), downstream `request_headers_timeout`, `stream_idle_timeout`, `connection idle_timeout`, `max_connection_duration` (spreads connections after scale-up).
- **Connection limits / circuit breakers** per cluster: `max_connections`, `max_pending_requests`, `max_requests`, `max_retries` sized from the load test; overflow → fast 503 with `x-envoy-overloaded`.
- **Health:** active HTTP health check on `/readyz` (interval 2 s, unhealthy 2, healthy 2, `no_traffic_interval`); outlier detection (`consecutive_5xx: 5`, `consecutive_gateway_failure: 3`, `base_ejection_time: 10s`, `max_ejection_percent: 50`).
- **Retries (decision table):** ingest route `retry_on: connect-failure,refused-stream,reset-before-request`, `num_retries: 1`, only when `Idempotency-Key` is present (separate route with a header matcher); no retries on query POSTs; GET query routes may also retry `5xx` once with a retry budget (`retry_budget.budget_percent: 20`).
- **Buffering and limits:** `per_connection_buffer_limit_bytes` and route `max_request_bytes` consistent with the ingest payload cap (413 stays the API's answer for bodies under Envoy's limit; Envoy's 413 only above it — document both).
- **Overload manager:** max heap and downstream connection limits so Envoy itself degrades predictably.
- **Access log:** JSON to stdout, only errors and 1% sampled requests (no per-request logs at full volume).

### 5.2 Delivery

- `deploy/helm/envoy/` chart (Deployment ×2, PDB, HPA on CPU, NodePort mapped by k3d to host `:18080`; cloud values: a NodePort behind the cloud LB or hostNetwork on edge nodes — decided in 8a, ADR); compose service `envoy` on `:8080` in front of the process-based APIs (k6 scripts get `BASE_URL` pointing to Envoy by default).
- `docs/adr/0031-envoy-over-nginx.md` and `docs/design/edge.md` with every number and why.

### 5.3 Tests (`tests/edge/`)

- Config: `envoy --mode validate` in CI.
- Keepalive: under steady load, upstream `cx_total` stays flat (connections reused); count of `upstream_cx_destroy_remote` ≈ 0 (Node never closes first).
- Health checks: make one ingest pod not ready (fault injector) → Envoy stops sending within ~4 s, no 5xx at the client; recovers.
- Outlier detection: one pod returns 500 (fault injector) → ejected; client error rate bounded.
- Retries: kill an upstream connection before the request is sent (Toxiproxy reset) → request with `Idempotency-Key` succeeds via retry and appears once in ClickHouse; same without the key → client sees the error (no retry).
- Timeouts: Toxiproxy latency above the route timeout → 504 quickly, in-flight bounded.
- HTTP/2: k6 with h2c works; same throughput or better.
- Overhead: p99 direct vs through Envoy at a fixed rate (recorded).

### 5.4 Done when

- [x] All client traffic (k6, canary, smoke) goes through Envoy in compose and k8s. *(The Stage 0-6 k6 scripts keep their direct default on purpose: edge.md.)*
- [x] Every setting above tuned, documented, and covered by a test. *(Circuit-breaker overflow and the overload manager: config and validate only; overflow is step 6a's load test.)*
- [x] Envoy dashboard panels have data.

### 5.5 Implementation notes

The design, every number and the measurements: [docs/design/edge.md](../design/edge.md); the choice:
[ADR 0031](../adr/0031-envoy-over-nginx.md).

- **One config** `deploy/envoy/envoy.yaml` (a template: hostnames and numbers from values), rendered by the envoy chart
  for Kubernetes and by `scripts/envoy-config.sh` (the same chart, `deploy/envoy/values-compose.yaml`) for compose;
  `make envoy-validate` runs `envoy --mode validate` on both. Envoy v1.40.2 distroless. The Cluster-level DNS fields
  are deprecated in 1.40: the clusters use the `envoy.cluster.dns` extension instead (no deprecation warnings).
- **Routes**: by method, not only prefix: `POST /v1/events` is ingest, `GET /v1/events…` is query-api. Ingest
  retries only with an `Idempotency-Key` and only on connect-failure / refused-stream / reset-before-request; query
  GETs retry once inside a 20% retry budget; `/v1/admin` exposed locally, not in the cloud values; everything else
  404 at the edge.
- **Different from the plan / found by the tests**:
  - `healthy_panic_threshold: 0`. Envoy's default panic mode (below 50% healthy hosts, balance over ALL hosts) made
    two thirds of the first test run's requests connection-refused 503s (compose lists :8000-8002, one running).
  - `successful_active_health_check_uneject_host: false`. The default let a gray-failing host (healthy `/readyz`,
    500 on requests) back in on every health check: 4 ejection cycles and 95 errors in 8 s.
  - `--concurrency 2` (and a value in the chart): Envoy otherwise starts one worker per HOST CPU.
  - The admin API stays on localhost; a separate `:9902` listener serves `/stats/prometheus`, `/ready`, `/healthz`
    (and, in compose only, `/stats` and `/clusters` for the tests).
  - The 413s are split: ingest's `BODY_LIMIT` (64 KiB) answers below 1 MiB, Envoy's buffer filter above.
  - The Stage 0-6 k6 scripts keep `BASE_URL` = ingest directly (their recorded results had no proxy); the canary,
    the smoke test and the edge tests go through Envoy. Recorded in edge.md.
- **Compose**: `infra/compose/docker-compose.edge.yml` (`:8080`, stats `127.0.0.1:9902`), included in the main
  project; `make up` and `make infra-up` render the config first; Prometheus scrapes it; the canary sends through it.
- **Kubernetes**: the envoy chart (Deployment 2, HPA 2-4 on CPU, PDB, NodePort 30080 -> host 18080, metrics Service +
  ServiceMonitor, NetworkPolicy, config checksum rolls the pods; 4 unit tests); helmfile release after the three APIs;
  canary `INGEST_URL=http://envoy:8080`; smoke `EDGE_URL` defaults to `localhost:18080`.
- **Tests** (`make edge-int`, compose, 8 passing, `docs/generated/edge.json`): keep-alive (4 001 requests over 15
  upstream connections, 0 closed by Node), health (a draining instance out of the pool in 1.0 s, 2 001 x 202),
  outlier (ejected once, the 500s stopped within 1.3 s), retries (with a key 30 x 202 through 30 retries; without
  one 15 of 30 refused), timeouts (504 at 2.002 s behind 3 s of Toxiproxy latency), limits (both 413s), h2c (50
  concurrent streams on one connection, all 202), overhead (p50 +0.5 ms; p99 laptop noise in both modes). The test
  routes and clusters (a dead endpoint, Toxiproxy) exist only in the compose values.
- **Not fully explained**: under concurrent load the ejection took 1.3 s where a sequential probe ejects after exactly
  5 errors; bounded, recorded in edge.md for step 6a's load tests.
- **Envoy dashboard**: real queries, a keep-alive panel (connections opened / closed by the upstream) and healthy
  hosts; the 5xx panel `or vector(0)` (the series appears with the first 5xx).
- **k3d run** (the same images, a cluster from nothing): cluster 19 s, image build 13 min (every service rebuilt);
  the install was then bound by downloads (about 0.5-2 MB/s Wi-Fi): Deployments of Strimzi, KEDA, Grafana, Alloy
  passed their 10-minute progress deadline while each node pulled each upstream image itself. Found why: my seeding
  (`docker save | ctr images import -`, and earlier `k3d image import -m direct`) had silently imported nothing, so
  every node downloaded everything, one image at a time. `scripts/k8s/up.sh` now takes every image the rendered
  manifests use (plus `deploy/k3d/seed-images.txt` for Strimzi's Kafka image, named only in its operator's
  environment), pulls each once on the host and copies them with `k3d image import` (default mode, verified on all
  three nodes). Once the images were in, the install finished in 9.4 minutes. A clean from-nothing timing on a fast
  link is still to be taken (step 7a's CI run will give it).
- **k3d results**: the smoke test passes through Envoy (`localhost:18080`): tenant on a shard, raw lookup 0.5 s,
  aggregate 0.5 s; `SMOKE_ALERT=1`: rule -> webhook delivered 85 s after the events, the notification SLI histogram
  has data (the 4a open item); the canary 86 verified, 0 lost, through `envoy:8080`; Envoy 2/2, traffic on all three
  clusters; all four SLI recording rules have series. The first alert run failed on my rule body (severity `info`;
  admin-api accepts `warning` / `critical`), fixed in smoke.sh.
- **Smoke**: `SMOKE_ALERT=1` adds the alert path (endpoint on webhook-sim, a rule, events through the edge, the
  webhook delivered, the notifier's first-attempt histogram has data): the 4a delivery SLI's live check.

---

## Step 6a: HPA for the stateless APIs (S7-F4, part 1)

**Owns:** "HPA for the API" of S7-F4; the Autoscaling test row for the API.

### 6a.1 Build

- HPA (`autoscaling/v2`) for ingest-api (min 2 local / 3 cloud, max from values), query-api and Envoy; admin-api fixed at 2 (low traffic).
- Target CPU utilization **of requests** (default 60% for ingest; measured, not guessed: find the per-pod CPU at which p99 crosses 50 ms in a load test and set the target below it).
- `behavior`: scale up fast (`stabilizationWindowSeconds: 0`, up to 100% or 4 pods per 15 s), scale down slow (`stabilizationWindowSeconds: 300`, 1 pod per 60 s).
- Requests set from measurement (step 1b load tests); CPU limits off unless ADR 0029 says otherwise.
- New ingest pods: readiness waits for the producer connection (1b), so HPA scale-up never sends traffic to cold pods; Envoy's `max_connection_duration` spreads existing connections over new pods.
- Autoscaling dashboard panels: desired/current replicas, CPU vs target, scale events (from kube-state-metrics + HPA status).

### 6a.2 Tests (`tests/autoscaling/hpa.int-spec.ts`, k3d)

- Ramp k6 from low to high: replicas increase, time from load step to new pod ready recorded (target: < 90 s locally); error rate stays within SLO during the ramp.
- Stop load: scale down after the stabilization window, one pod at a time, no flapping (replica count changes monotonically down; no up-down within 10 minutes).
- During scale-down: zero failed requests (graceful shutdown + Envoy health checks).
- Note for I11: an IO-bound variant (Toxiproxy latency on Kafka) shows CPU-based HPA does not scale while latency climbs — record the observation in `docs/design/autoscaling.md` as a known limitation (not an experiment run; just the one measurement the design doc needs).

### 6a.3 Done when

- [x] HPA on ingest, query and Envoy with tuned behavior; requests and targets measured. *(ingest calibrated on k3d; query-api's request raised from its idle use, not calibrated under query load)*
- [x] Scale-up and scale-down tests pass with zero failed requests. *(k3d, 2026-12-07: 0 of ~160 000 up, 0 of ~10 000 down)*

### 6a.4 Implementation notes

Design and numbers: [docs/design/autoscaling.md](../design/autoscaling.md).

- **ep-service HPA** (filled from the 3b stub): target = utilization of the CPU request (no CPU limit, ADR 0029),
  default 60%; behavior up fast (no window, +100% or +4 pods per 15 s, `selectPolicy: Max`), down slow (300 s window,
  1 pod / 60 s). Enabled on ingest-api (2-6; local 2-4, cloud 3-12) and query-api (1-3; cloud 2-6); the Envoy
  chart's HPA got the same behavior; admin-api stays fixed. `ci` turns autoscaling off (`ci/apps.yaml`), `demo`
  turns the HPAs off and caps KEDA at 2 (`demo/apps.yaml`). Guard: HPA + KEDA on one Deployment is refused.
- **Autoscaling dashboard** rewritten (generator): desired vs current replicas, CPU vs target, ingest p99 while
  scaling, KEDA lag, exporter lag, scaler state, scale events next to rebalances, rule-engine ownership.
- **I/O-bound measurement** (`make autoscaling-io-bound`, compose): Toxiproxy has no Kafka proxy (the brokers
  advertise their own addresses), so 30 ms went on ingest's idempotency Redis instead. At 50/s: p50 8.6x, p99 1.8x,
  CPU -5% (`docs/generated/autoscaling-io-bound.json`). Recorded as the known limitation for I11.
- **Run on k3d (2026-12-07)**: `make autoscaling-calibrate`, `make autoscaling-hpa` (k6
  `loadtests/k6/stage-7/ingest-stages.js`, every failure logged with its time to `.run/autoscaling/k6-<name>.log`).
  - Calibration, one pod: idle 16m, ~1.3m per event/s, p99 < 50 ms to 600/s (805m), 438 ms at 800/s (902m). The 100m
    request put the 60% target at ~40 events/s (the HPA sat at max): now **500m, target 90%** (450m, ~330/s, half the
    ~850m knee). query-api idled at its target (30m of 50m): request 100m.
  - Scale-up: HPA reacted in 22 s, first new pod ready 34 s, peak 4, **0 failed of 159 597**. Scale-down: first pod
    removed at 306 s, one a minute, no flapping, **0 failed of 10 199**.
  - Found and fixed on the way: Envoy kept a host that left DNS while it passed health checks (`/readyz` is 200 in
    the preStop sleep): 23 x 503 on scale-down -> `ignore_health_on_host_removal`. Least-request sent a cold pod
    ~450/s at once: 34 x 504 on scale-up -> slow start (`slowStartWindow` 30 s). Calibration read empty CPU half the
    time with 30 s windows -> 1 m.
  - Known limitation: Envoy exits on SIGTERM without draining client connections (1 network error in one run, none in
    the next; autoscaling.md).
- **k3d image seeding**: the import pushed the disk to 86% and the kubelet's image GC (85%) deleted every seeded image;
  Grafana (1.4 GB) then timed out from Docker Hub. `deploy/k3d/cluster.yaml`: image GC at 95/90%. The smoke waits for
  Envoy to route before its first write (503 right after the apply).
- **k3d cluster config** (`deploy/k3d/cluster.yaml`): `imagefs.available<5%` and `eviction-minimum-reclaim` 1Gi. With
  the disk at 88% the kubelet's defaults (imagefs 15%, minimum reclaim 10%) tainted every node `disk-pressure` for
  good, and no pod scheduled.

---

## Step 6b: KEDA on Kafka lag for the consumers (S7-F4, part 2)

**Owns:** "KEDA on Kafka lag for the sink, processor ... and notifier, with maximum replicas bounded by partitions" of S7-F4; the Autoscaling test row ("inject lag; stop injection: scale-up within a target time, scale-down without flapping").

### 6b.1 Build

- **Split sink-clickhouse roles** into three Deployments from one image (`SINK_ROLES=raw`, `agg`, `late`), each its own consumer group (already true) and its own ScaledObject. The PRD's `sink-pg` was retired in Stage 4 (S4-F9); the "sink" of S7-F4 is sink-clickhouse.
- **ScaledObjects** (`ep-service` template, values per service):
  - `sink-clickhouse-raw` (group `sink-clickhouse`, topic `events.raw`), `sink-clickhouse-agg` (`aggregates.out`), `sink-clickhouse-late` (`events.late`), `processor` (`events.raw`), `notifier` (`actions.pending`; retry-tier consumers live in the same process and are not scaled separately — document), `rule-engine` after 6c.
  - `minReplicaCount: 1`, `maxReplicaCount` = partitions of the topic from `values.kafka.topics.<name>.partitions` (template `fail`s if a value exceeds it), `lagThreshold` per service from measured per-pod throughput (lag that one pod clears in ~30 s), `activationLagThreshold`, `cooldownPeriod: 300`, `pollingInterval: 15`, `allowIdleConsumers: false`, `limitToPartitionsWithLag: true` (if supported by the installed KEDA version — verify field names against it, PRD note), HPA `behavior` with a scale-down stabilization of 300 s and 1 pod per minute.
  - Authentication: `TriggerAuthentication` referencing the Kafka Secret (no auth locally; SASL/TLS in cloud values if enabled).
- **Rebalance awareness:** each scale event causes a rebalance. Use cooperative-sticky assignment (1b), record `ep_consumer_rebalances_total` on the autoscaling dashboard next to replicas.
- **Downstream protection:** consumers keep their bounded concurrency to Postgres (via PgBouncer pool limits) and ClickHouse (insert batch size and max parallel inserts per pod); document the maximum total insert concurrency at `maxReplicaCount` and check it against ClickHouse's `max_concurrent_queries` / PgBouncer pool sizes (`docs/design/autoscaling.md`).
- Processor state: a new replica restores per-partition state from checkpoints (Stage 4); record restore time per partition in the scaling test, as it drives the useful cooldown.

### 6b.2 Tests (`tests/autoscaling/keda.int-spec.ts`, k3d)

- Render test: setting `maxReplicaCount: 12` for a 6-partition topic fails `helm template` with a clear message.
- **Inject lag:** pause a consumer (scale its Deployment to 0 via KEDA `paused` annotation) while producing, or produce a burst with k6; resume: replicas grow to `ceil(lag / threshold)` capped at partitions; record time from lag above threshold to new pods consuming (target < 60 s plus KEDA polling).
- **Stop injection:** lag drains, replicas go back to min after cooldown without flapping (no scale-up after scale-down began within 10 minutes).
- Correctness under scaling: run the audit during a scale-up and scale-down cycle → reconciles, duplicates within the documented bound, processor golden aggregates unchanged (reuse the Stage 4 golden comparison).

### 6b.3 Done when

- [x] Every consumer listed has a ScaledObject bounded by its partitions (enforced at render).
- [ ] Lag injection test meets the scale-up target and scale-down has no flapping. *(scale-down: no flapping, passed. Scale-up: sink 2 pods at 53 s (pass), processor at 82.7 s against 75 s because its first pod ran out of memory; the memory fixes are in, the run was not repeated: laptop resources, see 6b.4)*
- [x] Audit reconciles through scaling; `docs/design/autoscaling.md` documents thresholds, cooldowns, and when autoscaling helps vs hurts. *(241 374 accepted = stored, 0 duplicates, Path B = reference)*

### 6b.4 Implementation notes

- **ScaledObject template** (ep-service): Kafka trigger with `lagThreshold`, `activationLagThreshold`,
  `offsetResetPolicy: earliest`, `allowIdleConsumers: false`, `limitToPartitionsWithLag: true`, the HPA behavior
  through `advanced.horizontalPodAutoscalerConfig`, `pollingInterval` 15, `cooldownPeriod` 300, optional
  `authenticationRef`, and `pausedReplicas` -> KEDA's `autoscaling.keda.sh/paused-replicas`. A role overrides any key
  (`roles.<role>.keda`). `maxReplicas: 0` = the topic's partitions.
- **Partitions at render time**: helmfile passes `kafka.topics` to every service (`_shared/apps.yaml.gotmpl`) from
  the environment's `kafka.rawPartitions`, the same number ep-data now takes for its topics. A ScaledObject above its
  topic's partitions fails `helm template` ("maxReplicaCount 12 exceeds the 6 partitions of events.raw"); one whose
  partitions are unknown fails too. Chart tests: 23 in ingest-api's guardrail suite (6 new for 6a/6b).
- **sink-clickhouse split** into `sink-clickhouse-raw / -agg / -late` (one image, `SINK_ROLES`), each with its own
  group and ScaledObject; processor, notifier and rule-engine have theirs. lagThresholds (6000 / 3000 / 3000, 6000,
  300, 2000) are starting values: the lag test measures the per-pod drain rate they must come from.
- **Not as planned**: cooperative-sticky assignment was not adopted in 1b (every consumer uses eager round robin);
  switching it is a change of its own, recorded in autoscaling.md. Downstream concurrency at maxReplicaCount is
  documented there (inserts do not grow with replicas: one owner per partition; Postgres connections do, PgBouncer
  queues them).
- **Validated without a cluster**: `make k8s-validate` (lint, unittest, every environment through kubeconform with
  the KEDA CRD schemas, trivy config) passes.
- **Run on k3d (2026-12-07)**, `make autoscaling-keda`, several rounds; what they found:
  - **lagThresholds** from measured per-pod drain (pods' own counters read every 2 s by `kubectl exec`: Prometheus
    scrapes apps every 30 s and the API proxy is refused by the NetworkPolicies): sink-raw 4 460/s, processor
    3 740/s. Threshold = ~20 s of one pod (the time new pods take to arrive): **90 000 / 75 000** (were 6 000: a
    27 000-event backlog was drained by one pod before KEDA's first poll). Burst 2 000/s x 120 s; the test fails
    when the lag is under 2x the threshold (nothing to prove).
  - **Processor memory** (crash loop on catch-up, OOMKilled and V8 heap out of memory): librdkafka prefetch/fetch
    buffers capped at 16 MB for every consumer (`withConsumerBuffers`, packages/kafka-config), `MALLOC_ARENA_MAX=2`,
    768Mi with a 40% heap, and the dedup index bounded (`PROCESSOR_DEDUP_HORIZON_MS` 10 min,
    `PROCESSOR_DEDUP_MAX_IDS` 30 000 per partition with a floor; an unchecked event is refused, possible_duplicate).
    Decided with the user: a shorter horizon over a compact index.
    The default horizon is never below the smallest window + ALLOWED_LATENESS_MS (a raised lateness keeps Stage 4's).
    Cost: the 1h and 5m windows now take events at most ~10 min behind the watermark (before: anything in the hour).
    The stream e2e tests run the processor with the Stage 4 bounds (`tests/stream/src/processes.ts`): golden and
    recovery assert that contract; the new bounds are unit tested (dedup.spec.ts, config.spec.ts).
  - **Namespace quota** (4Gi/8Gi) refused pods long before the maximums: 10Gi/22Gi (ep-cluster values).
  - **Audit**: k6's 504s are unknown outcomes (ingest may finish them): the test now asserts every 202 stored and any
    extra explained by unknown outcomes. Last run: exact (241 374 = 241 374, 0 duplicates, Path B = reference).
  - Results kept in `docs/generated/autoscaling.json`.
- **Compose regressions after these changes**: `make stream-e2e` (golden, duplicates, emission, late, recovery,
  replay, backfill...), `make rules-partitioned-e2e` 5/5, `make rules-e2e` 30/30, `make k8s-validate`,
  `make envoy-validate`, unit tests of kafka-config, windowing, processor, rule-engine, sink-clickhouse, ingest-api.
- **Not repeated** after the last fixes (the user stopped the measurement reruns: on this laptop k6, the cluster and
  the data plane share the CPU and memory, and the runs failed on resources more than on code): the KEDA scale-up
  with the bounded dedup index, and the full suite in one passing run. The cloud run (Appendix A) repeats them.

---

## Step 6c: A rule engine that can scale (S7-F4, part 3)

**Owns:** "KEDA on Kafka lag for ... the rule engine" of S7-F4. Today the engine is a single advisory-lock leader holding every partition of `aggregates.out`, so extra replicas would only be standbys.

### 6c.1 Build

- **Tenant-partitioned `aggregates.out`:** the processor sets the partition explicitly = `murmur2(tenant) mod P` (Kafka's default hash on the tenant string, so tools can compute it); the key stays the window key (sink dedup and version replacement unchanged, since a key still always lands on one partition). Salted hot tenants (S6-F7): their partial aggregates go to the tenant's one partition too — check the volume (aggregates are small) and record it.
- Migration of a running system: a new version header (`ep-agg-partitioning: tenant`) on records; the engine handles a mixed period (old records still in the topic) by reading from the committed offsets with the old single-owner semantics until all partitions pass a marker offset recorded at deploy time. Simpler alternative if accepted: drain `aggregates.out` (stop processor, let the engine catch up), deploy, resume — document the chosen procedure as a runbook.
- **Engine becomes a group member:** remove the global leader lock; each instance owns the partitions assigned to it. Per-partition state (open windows, watermark, assembler partials, eval state) is keyed by partition and loaded on assign, dropped on revoke.
- **Fencing:** `rule_engine_offsets` gets `(partition, owner_id, generation)`; on assign an instance bumps the generation with a CAS; every alert-transition transaction checks the generation (`UPDATE ... WHERE generation = $g`) so a zombie owner after a rebalance cannot write. Alert transitions are already idempotent per (rule, window) (ADR 0018) — keep that as the second line of defense.
- Cross-partition concerns: a rule references one tenant, so one partition. Global rules (if any exist) are rejected or evaluated per tenant — check and document.
- Metrics: `ep_rule_engine_assigned_partitions`, `ep_rule_engine_fenced_writes_total`; dashboards updated. Remove `ep_rule_engine_is_leader` (kept until close-out for old dashboards).
- ScaledObject for `rule-engine` (6b template), `maxReplicaCount` = partitions of `aggregates.out`.
- ADR `0032-partition-parallel-rule-engine.md`.

### 6c.2 Tests

- Unit: partitioner deterministic and equal to the Kafka default for the tenant string; generation CAS rejects a stale owner.
- Integration (`tests/rules/`, extended): two and three engines on a 6-partition topic: every alert fires exactly once (`action_log` count = expected); force a rebalance mid-window (kill one engine) → no double fire, no missed fire; a zombie (paused process resumed after its partitions moved) has its writes fenced (`fenced_writes_total > 0`, no duplicate transition).
- The Stage 5 rules e2e and golden tests pass unchanged with 1 and with 3 engines.
- KEDA: lag on `aggregates.out` scales the engine; audit and rules golden still pass.

### 6c.3 Done when

- [x] The engine scales horizontally with per-partition ownership and fencing; no double or missed alerts under rebalances. *(compose tests; on k3d KEDA scaled it to 4-6 engines, every partition owned once, 0 fenced writes)*
- [x] Rule engine ScaledObject in place, bounded by partitions; migration runbook written. *(applied on k3d)*

### 6c.4 Implementation notes

[ADR 0032](../adr/0032-partition-parallel-rule-engine.md); runbook
[rule-engine-partitioning.md](../runbooks/rule-engine-partitioning.md) (drain, deploy, resume: the plan's "simpler
alternative"; the marker-offset mixed mode was not built).

- **Partitioner**: `packages/kafka-config` `murmur2` / `tenantPartition`, equal to the Java client's vectors. The
  processor sets the partition (`AGG_PARTITIONING=tenant`, default; `key` = before 6c) and the header
  `ep-agg-partitioning: tenant`; the partition count is read lazily (a missing topic at start keeps the output in the
  outbox, G16 still passes).
- **Engine**: no leader lock; a group member owning partitions. `rule_engine_owners` (db/shard-migrations/0007, on
  every shard: a table of its own, not columns of rule_engine_offsets, because a claim must not create an offset
  row) holds the claim token and generation; every write transaction checks it `FOR SHARE` first (`FencedError`),
  with `idle_in_transaction_session_timeout` 10 s so a stalled writer cannot hold a claim row. Per-instance
  config.changed group (no commits). `RULE_OWNER_ID`, `RULE_SESSION_TIMEOUT_MS`, `RULE_HEARTBEAT_INTERVAL_MS`,
  `RULE_TX_IDLE_TIMEOUT_MS`, `RULE_START_RETRY_MS`; `RULE_LOCK_NAME` / `RULE_LEADER_POLL_MS` /
  `DATABASE_URL_SESSION` are gone. `POST /debug/hold` (DEBUG_FAULTS only) makes the zombie test deterministic.
- **Found by the tests** (each fixed, each with a unit test):
  - the client hands over the first batches of an assignment before the async assign callback has finished: they
    are assembled (only explicitly revoked partitions' batches are dropped), the watermark ignores partitions not
    yet owned, and only owned tenants' windows retire;
  - gaining a partition far behind the others closed its windows early: the evaluation watermark is recomputed from
    scratch on a gain (it may go back; rule cursors never do);
  - the high watermarks for "empty at assignment" were read once at start: now on every assignment;
  - a rule that never left OK has no persisted cursor: the new owner re-evaluated the last window the previous one
    had closed, with its data before the saved offset (an absence rule fired one window early). The evaluation
    watermark is saved with the offsets (`rule_engine_offsets.eval_watermark_ms`) and such a rule starts after it.
    This also existed on a Stage 5 restart; rebalances made it frequent.
  - only the gained tenants' rule states are reloaded on assignment (a full reset dropped the in-memory cursors of
    every OK rule).
- **Harness** (`tests/rules/src/harness.ts`): scripts put a tenant's records on its partition, and stamp watermarks
  as the processor does: a window's own finals carry its start (the first final stamped with its end closed the
  window before its sibling partials on one partition), window 0 carries none.
- **Tests (compose)**: `make rules-partitioned-e2e` 5/5 (claim CAS; golden with 1 and 3 engines on 6 partitions;
  3 engines, one SIGKILLed and one SIGTERMed mid-stream; a zombie's held write fenced, no duplicate); the Stage 5
  rules suite unchanged 13/13 (golden, replay, every crash point, reload, storm, cross-shard crash); crash matrix
  rule-engine points; lifecycle handover (rewritten: both active, the survivor owns every partition); sharding lint
  and parity; stream golden, golden-salted and emission (G16) e2e; rule-engine 25 and processor 39 unit tests.
- **Metrics**: `ep_rule_engine_assigned_partitions`, `_fenced_writes_total`, `_partition_claims_total`,
  `_misplaced_records_total`; `ep_rule_engine_is_leader` and `/debug/stats.is_leader` kept until the close-out
  (1 = owns a partition).
- **k3d (2026-12-07)**: KEDA scaled the engine to 4-6 instances within 28 s, each partition owned once, 0 fenced.
  It found a gap: a partition holding only quiet tenants never advanced its owner's watermark (6 engines: the smoke
  alert never fired). Fix: **watermark punctuation**, the processor sends a `kind: watermark` record to every
  aggregates.out partition when its published watermark advances (`AGG_PUNCTUATION_MS`, 1 s; `AGG_KIND_WATERMARK`
  in packages/kafka-config); the engine moves the partition's watermark, the agg sink skips it (a new `skip` decode
  outcome), the stream tests' processors run without it. The alert then arrived in 32 s with 6 engines (ADR 0032
  updated).

---

## Step 7a: Continuous integration (S7-F7, part 1)

**Owns:** "CI/CD with tests, image scan, schema check" of S7-F7; the Image, Manifest and Terraform-plan rows of the Test plan in CI.

### 7a.1 `.github/workflows/ci.yml` (on pull request and push to `main`)

Jobs (parallel where independent, path filters to skip unaffected jobs, pnpm and Docker layer caches):

| Job | Does |
| --- | --- |
| `lint` | oxlint, typecheck of every workspace, `no-console` rule, shellcheck on scripts |
| `unit` | `make test` (existing) |
| `integration` | the suites that run with compose service containers in the runner: Postgres, Redis, Kafka (single broker for CI), ClickHouse — at least admin-api int, ratelimit int, lifecycle (1b), observability metrics (2a); long suites stay local with stamped reports (existing policy) |
| `schema-check` | existing (S3-F7) |
| `rules` | `make slo-gen` diff check, `promtool check rules`, `promtool test rules`, `amtool` route tests, runbook check (4a, 4b) |
| `charts` | `helm lint`, `helm unittest`, `helm template` for every environment → kubeconform (+ CRDs), `trivy config` on rendered manifests, `envoy --mode validate` |
| `terraform` | `terraform fmt -check`, `validate` and `tflint` for every env and module, `terraform test` with mock providers (8b), `trivy config` on Terraform; `plan` against the real backend only when cloud credentials are configured as repository secrets (skipped otherwise, with a notice) |
| `images` | build every image (matrix by service, buildx cache), size budget and non-root check (1a), `trivy image` (fail on CRITICAL), SBOM with syft attached as an artifact; push to GHCR as `sha-<sha>` only on `main` |
| `guarantees` | existing, extended with Stage 7 claims in the close-out |

- Branch protection documented (required checks); `concurrency` cancels superseded runs.
- Images pushed with provenance attestation (`docker/build-push-action` `provenance: true`).

### 7a.2 Tests

- A PR that breaks each gate (a lint error, a failing unit test, an incompatible schema, a chart with a liveness probe on `/readyz`, an image with a known critical CVE pinned on purpose in a test branch, a Terraform format error) fails the right job — run each once and record the result in the implementation notes.
- Cache effectiveness: second run time vs first (recorded).

### 7a.3 Done when

- [ ] Every gate runs in CI and fails on its bad input.
- [ ] Images are pushed with immutable tags and SBOMs on `main`.

### 7a.4 Implementation notes

Design, required checks, and the gate-to-target table: [docs/design/ci-cd.md](../design/ci-cd.md). Built on
2026-12-12 without a GitHub run, because the laptop's resources are limited. Everything that runs without
GitHub was checked locally (below). The first real runs are listed under "To verify on GitHub".

- **Every job is a make target**: `ci-lint` (`lint` + `typecheck` + `shellcheck` + `actionlint` + `config-docs-check`),
  `test`, `ci-integration SUITE=...`, `ci-rules`, `ci-charts`, `terraform-check`, plus the image scripts. `make
  ci-local` runs the jobs that need no infrastructure. `prom-rules-check` now runs promtool in the pinned image
  instead of `docker exec` into a running Prometheus.
- **One required check, `ci-ok`**: path filters skip unaffected jobs. A required check that never starts would block
  merges, so branch protection requires only `ci-ok`, which fails if any job failed or was cancelled.
- **Integration in CI uses the developer's compose files** (`scripts/ci/integration.sh`), not separate service
  containers. A generated override drops the dev machine's `cpuset` pins (cores 5, 11 and others do not exist on a
  4-vCPU runner); without it every container would fail to start. Kafka keeps its 3 brokers (RF 3 topics), not
  the plan's single broker, to avoid a second Kafka definition. `scripts/ci/env.sh` writes throw-away env files
  where they are missing. Three matrix suites: `redis`, `postgres`, `lifecycle`. **Deviation:** `observability-int`
  stays local (it needs the whole pipeline plus Prometheus, Grafana and Tempo) and is covered through its stamped
  report like the other long suites.
- **Images**: one matrix job per image of `deploy/docker/images.json`. `images.sh` gained `CACHE_FROM` / `CACHE_TO`
  (GitHub Actions layer cache per image), `LOCAL_TAG=0`, `PROVENANCE=1` (`--provenance=mode=max` on push) and
  writes `.run/images/digests.json` from buildx's metadata file. Job `publish` merges the digests into the
  `image-digests` artifact for step 7b. New `scripts/k8s/images-sbom.sh` (`make images-sbom`, syft SPDX JSON).
- **Terraform**: `scripts/ci/terraform-check.sh` (fmt, init without a backend + validate per directory, tflint
  recursive, `terraform test` where `tests/` exists, trivy config). It passes with a notice until step 8a.
  `plan` runs only with the repository variable `AWS_ROLE_ARN` (OIDC), and otherwise prints a notice.
- **Found while building** (fixed):
  - `scripts/reset.sh` assigned to `GROUPS`, a read-only bash variable that holds the user's group IDs. The
    assignment did nothing, so `make reset` iterated over the numeric group IDs and **never deleted the consumer
    groups**. Shellcheck found it (SC2178/SC2128); renamed to `KGROUPS`. Also fixed: unused loop variables, an
    unchecked `cd`, an intended word split annotated (`scripts/down.sh`, `scripts/redis.sh`).
  - `make lifecycle-e2e` relied on services built earlier: pnpm does not run `pretest:*` hooks by default. It now
    runs `pretest:e2e` explicitly, like the other e2e targets.
  - `config-docs-check` reported `processor` stale and crashed on `query-api` because of old `dist/` folders on
    the laptop. After a fresh `pnpm --filter "./services/*" build` all 10 are current. `ci-lint` builds the services
    first, so CI never sees stale `dist/`.
- **Checked locally** (2026-12-12): `make lint` (0 errors; warnings reported, not gated), `make typecheck` (every
  workspace project, ~15 s), `make shellcheck` (clean), `make ci-rules` (slo-check, promtool check + test, 10
  Alertmanager routes), `config-docs-check` (10 services current), `make terraform-check` (notice, passes), the
  compose override (`docker compose config` without any `cpuset` on services), workflow YAML (13 jobs, every `needs`
  resolves).
- **Gate drill, local** (`make ci-gate-drill`, without `images`): each gate passed on the unbroken tree and failed
  on its break with the expected message:

  | Gate | Got |
  | --- | --- |
  | lint | `error eslint(no-console)` in services/ingest-api/src/config.ts |
  | typecheck | `error TS2322` in packages/hashring/src/index.ts |
  | unit | `src/ci-gate-drill.spec.ts (1 test, 1 failed)` |
  | schema | `FAIL events.raw-value (FULL_TRANSITIVE)` |
  | charts | `ingest-api: the liveness probe must be /healthz, got /readyz` |
  | rules | `STALE deploy/observability/rules/slo.generated.yml` |
  | terraform | `[terraform-check] FAIL fmt` |
  | images | not run locally (needs an image build); `IMAGES=1` or on GitHub |

- **`guarantees` is red until the close-out.** The stamped reports date from 2026-12-05 to 2026-12-07, and the
  source hash covers the whole tree, so every later step leaves them stale (11 reports). By the stage rule they
  are refreshed once, by `make test-all` in step 12. Until then `ci-ok` is red on every pull request because of
  that job alone.
- **To verify on GitHub** (first runs, when the resources allow):
  - [ ] one full run on a pull request, green except `guarantees`;
  - [ ] `PUSH=1 make ci-gate-drill`: each draft PR fails its own job (record it here), then `PUSH=1 CLEANUP=1`;
  - [ ] cache effectiveness: the time of the second `images` run vs the first (plan 7a.2);
  - [ ] a push to `main`: images in GHCR as `sha-<sha>` with provenance, `image-digests` artifact;
  - [ ] branch protection set to require `ci-ok`.

---

## Step 7b: Continuous deployment with smoke test and rollback (S7-F7, part 2)

**Owns:** "deployment to a dev environment, smoke test, and rollback" of S7-F7; the Smoke and Rollback rows of the Test plan.

### 7b.1 `.github/workflows/deploy.yml`

- Trigger: after `ci` succeeds on `main` (`workflow_run`), and `workflow_dispatch` with `environment` (`dev` | `cloud-test`) and `version` inputs.
- **dev (default, free):** create an ephemeral k3d cluster in the runner with `values-ci.yaml` → deploy the *previous* released version first (the last successful deploy's digest, stored as a GitHub deployment / release tag) → run smoke → upgrade to the new version under a light k6 load through Envoy → smoke again → **SLO bake**: query Prometheus for 3 minutes (fast-burn alert must not fire, canary must not lose, error ratio below threshold, no pod restarts) → on any failure: `helm rollback` (helmfile `--args`) to the previous revision, verify smoke passes again, fail the workflow with a summary. Upload logs, k6 summary and a Grafana-less report (Prometheus query results as JSON) as artifacts.
- **cloud-test (manual):** the same steps against the cluster created by `cloud-env.yml` (8b), using the kubeconfig from a GitHub environment secret, with required reviewers on the environment.
- `scripts/k8s/deploy.sh` holds the logic (so the same deploy, bake and rollback run locally: `make k8s-deploy VERSION=sha-...`); the workflow only calls it.
- Deploy annotations: post to Grafana (`/api/annotations`) when Grafana is reachable; also record the deploy as a Prometheus metric (`ep_deploy_info{version}` via a pushgateway-free approach: a ConfigMap read by the canary, or the release's `ep_build_info` changing).
- Records: deploy frequency, deploy duration, rollback duration as workflow outputs and in `docs/generated/deploys.json` (appended locally by `make k8s-deploy`).

### 7b.2 Rollback drill (Test plan "deploy a deliberately bad version")

- Test image variants built from the same source with a build arg `BAD_MODE` (never in a production tag): `crashloop` (exits at start), `notready` (readiness never true), `slow` (adds 80 ms to every ingest request), `errors` (5% 500s), `leak` (grows heap).
- `make rollback-drill MODE=<mode>`: deploy the bad version under load, measure time to detect (probe stops rollout / bake check fails / SLO alert fires) and time to rollback complete; results to `docs/generated/rollback-drill.json`.
- Expected: `crashloop` and `notready` never take traffic (maxUnavailable 0 + readiness; the rollout stalls and the bake fails); `slow` and `errors` caught by the bake's SLO check; `leak` is the one that escapes a short bake (documented, used later by I7).

### 7b.3 Done when

- [ ] Every successful CI run on `main` deploys to an ephemeral dev cluster, smoke-tests, bakes, and rolls back automatically on failure.
- [ ] Rollback drill run for every bad mode; rollback time within the target (< 2 minutes locally) and recorded.
- [ ] `docs/runbooks/rollback.md`: manual rollback for every release, including migrations (expand/contract means rollback never needs a down-migration).

### 7b.4 Implementation notes

Design: [docs/design/ci-cd.md](../design/ci-cd.md) ("Continuous deployment"); manual rollback:
[docs/runbooks/rollback.md](../runbooks/rollback.md). Built on 2026-12-12 **without a cluster or a GitHub run**,
because the laptop's resources are limited. Only checks that need neither were run (below). The first real runs are
listed under "To verify".

- **`scripts/k8s/deploy.sh` (`make k8s-deploy`)** does everything; the workflow only calls it. Phases:
  - preflight: the digests of every image of the version;
  - (CI) cluster + the whole system at the previous version via `up.sh`;
  - k6 at 20 req/s through Envoy, plus a 60 s baseline of the previous version (ingest p99, 5xx ratio);
  - `helmfile apply` pinned by digest, with a rollout watcher;
  - smoke;
  - a 3-minute bake on Prometheus;
  - a second smoke, or, on any failure, a parallel `helm rollback` of every `ep-app` release the upgrade changed
    (to its revision before the deploy), then smoke again.

  Exit codes: 0 deployed, 1 rolled back, 2 the rollback failed or there was nothing to roll back to, 3 preflight /
  previous version. Records: `.run/k8s/deploy/<run>/` (`deploy.json`, `bake.json`, `baseline.json`, k6, Helm, smoke,
  pod events and logs on failure), `docs/generated/deploys.json` (local runs), workflow outputs and summary, and
  Grafana annotations.
- **Deploys pin digests.**
  - Charts: new optional `image.digests` (name -> `sha256:...`) in `ep-service` and `ep-jobs`, rendered as
    `<repo>:<tag>@sha256:...` (the tag stays for humans). The shared schema refuses anything that is not a sha256.
  - Environment values: `imageDigests` from `EP_IMAGE_DIGESTS` (one-line JSON) in all four environments.
  - `scripts/k8s/digests.sh` resolves a version's digests from a registry (the sha256 of the raw manifest or index
    from `docker buildx imagetools inspect --raw`), or normalises CI's `image-digests` artifact.
  - Helm unit tests: digest pin, non-sha256 refused, a Job pinned too.
- **The previous released version** is kept as GitHub deployments (`scripts/ci/deployments.sh`). A deployment's
  payload holds `{version, digests, run}`, and "previous" is the newest deployment of the environment whose latest
  status is `success`. Only deployments with a version in the payload count: a job with `environment:` (cloud-test)
  makes GitHub create empty ones. The dev job has no `environment:` for the same reason. Deploy frequency = successful
  deployments in the last 7 days (job summary).
- **`deploy.yml`**:
  - `gate` decides and picks the version.
  - `dev`: ephemeral k3d in the runner. Disk freed, inotify raised, the nodes pull from GHCR with the job's token via
    `--registry-config`; `cluster-up.sh` gained `K3D_ARGS`.
  - `cloud-test`: manual, behind the GitHub environment's required reviewers, kubeconfig from the
    `CLOUD_TEST_KUBECONFIG` secret, port-forwards instead of host ports.
  - **Deviation:** the plan's trigger is "after `ci` succeeds", but `ci` stays red until the close-out because of
    `guarantees`. The repository variable `CD_ALLOW_STALE_GUARANTEES=true` (off by default) lets a run whose only
    failed job is `guarantees` deploy.
- **Rollout detection**: Helm's timeout for the baked upgrade is `ROLLOUT_TIMEOUT_S` (helmfile's `helmDefaults.timeout`
  now reads `EP_HELM_TIMEOUT`, default 900). The watcher records the first crash-looping, restarting or
  not-Ready-after-`NOTREADY_S` new pod (Jobs excluded) as the detection time, while Helm waits out its timeout. Helm
  is not killed, because an interrupted upgrade leaves the release `pending-upgrade`, which blocks the rollback. A slow
  but successful rollout is kept as a note, not a detection.
- **Bake checks**:
  - firing `ErrorBudgetFastBurn` / `AcknowledgedEventLost` / `CanaryStalled`;
  - `ep_canary_lost_total` growth;
  - 5xx ratio of any API > 1%;
  - ingest p99 > 250 ms, or > baseline + 40 ms;
  - any restart in `ep-app`;
  - an old version still in `ep_build_info` after 60 s.

  The bake fails on two failing samples in a row or a failing whole-window error ratio. The fast-burn alert alone
  would be too slow for 3 minutes (it needs 5 minutes of errors), hence the direct checks. The deploy record in
  Prometheus is `ep_build_info{version}` changing (every service exports it): no pushgateway, no extra ConfigMap.
- **Rollback drill** (`make rollback-drill MODE=<mode>|all`, `scripts/k8s/rollback-drill.sh`):
  - `services/ingest-api/src/common/bad-mode.ts` (unit-tested): `crashloop` exits after config validation,
    `notready` adds a failing readiness check, and the `slow` (+80 ms) / `errors` (5% 500) / `leak` (2 KB per
    request) middleware sits after the metrics middleware, so the SLIs see it.
  - The Dockerfile gained a `bad` target (`BAD_MODE` build arg, checked at build time, sets `EP_BAD_MODE`) and a final
    `release` target, which is still the default, so release images are unchanged.
  - `images.sh BAD_MODE=...` tags `-bad-<mode>`, skips `:local`, and refuses any registry but the k3d one.
  - The drill deploys only the ingest-api release (`SELECTOR`, `SET_IMAGE`). It checks the expected outcome per mode,
    rollback <= 120 s, and zero failed k6 requests for `crashloop` / `notready` ("never takes traffic"). It rolls back
    an escaped `leak` itself. Results: `docs/generated/rollback-drill.json`.
- **`up.sh`** no longer seeds our own images into the nodes when they come from another registry (only upstream
  images are seeded; ours are pulled by digest).
- **Checked locally** (2026-12-12, no cluster):
  - `bad-mode.spec.ts` + all 158 ingest-api unit tests; typecheck; `make lint`; `make shellcheck`.
  - `make actionlint` (both workflows, including shellcheck of their `run:` blocks).
  - `make k8s-validate`: lint + unittest of every chart, 4 environments through kubeconform, trivy config, no secrets.
  - `make ci-rules`.
  - `helmfile template` with and without `EP_IMAGE_DIGESTS`.
  - `docker buildx build --check --target bad` (no warnings).
  - `deploy.sh` preflight failure with no images: exit 3 with a `deploy.json`.
  - `images.sh` refuses `BAD_MODE` to GHCR and an unknown mode.
- **To verify** (cloud / GitHub, when the resources allow):
  - [ ] locally or on a big machine: `make k8s-up`, then `make k8s-deploy VERSION=<a new tag>` (success), and
    `FORCE_FAIL=1 make k8s-deploy` (rolled back, smoke passes after);
  - [ ] `make rollback-drill` for all five modes; record detect / rollback times here; rollback < 2 min;
  - [ ] the first `deploy` run on GitHub (`workflow_dispatch`, dev, no previous: the first deploy), then a second one
    (installs the first as "previous", upgrades, bakes), then one with `force_fail` (rolled back);
  - [ ] the dev job's runtime and disk on `ubuntu-latest` (the whole system plus k6 on 4 vCPU / 16 GB; if it does not
    fit, a larger runner or a smaller `ci` topology);
  - [ ] after the close-out: remove `CD_ALLOW_STALE_GUARANTEES` and check that a green `ci` run on `main` deploys by
    itself;
  - [ ] cloud-test, after step 8b: the environment, its reviewers, the `CLOUD_TEST_KUBECONFIG` secret and GHCR pull
    access for the nodes (Appendix A).

---

## Step 8a: Terraform modules and environments (S7-F3, part 1)

**Owns:** "Terraform creates and destroys the cloud test environment; ... resource tags are part of the code" of S7-F3; the remote state prerequisite.

### 8a.1 State bootstrap (`deploy/terraform/bootstrap/`)

- Creates the S3 state bucket (versioning, encryption, public access block, lifecycle for old versions) with S3 native locking (`use_lockfile = true`, Terraform ≥ 1.10). Applied once by hand with local state, then its own state migrated into the bucket. Documented in `deploy/terraform/README.md`.
- Every env uses `backend "s3"` with a distinct key (`envs/cloud-test/terraform.tfstate`).

### 8a.2 Modules

| Module | Contents |
| --- | --- |
| `tags` | the standard tag map: `project=eventpulse`, `env`, `owner`, `managed_by=terraform`, `session` (a run id for burst envs), `expires_at` (burst envs); passed to the provider's `default_tags` and also output for resources created by the cluster (EBS volumes via the CSI StorageClass) |
| `network` | VPC, public subnets in 2 AZs (no NAT gateway: cost), internet gateway, security groups (k3s API only from the operator's IP, node-to-node, Envoy NodePort from the internet or the operator's IP by variable) |
| `cluster` | k3s server: one small on-demand instance, cloud-init installs a pinned k3s version, writes the join token to SSM Parameter Store (SecureString), installs the EBS CSI driver and a tagged StorageClass, exports the kubeconfig to SSM; IAM instance profile with least privilege |
| `nodes` | spot agent nodes: launch template + Auto Scaling group with mixed instance types, `capacity_rebalance = true`, node labels `capacity=spot`, a small on-demand group for stateful pods (`capacity=on-demand`, tainted), k3s agent via cloud-init; spot interruption handling via the AWS node termination handler (Helm, installed by the cluster bootstrap) so a spot notice drains the node |
| `storage` | the snapshot bucket for ClickHouse / Postgres backups (optional, off by default), lifecycle 3 days |
| `budget` | built in 8b |

- Outputs: kubeconfig parameter name, Envoy endpoint, registry login (GHCR needs no cloud resource), the tag map.

### 8a.3 Environments

- `envs/cloud-test/`: burst env, sized for the load and chaos tests (instance types and counts in `terraform.tfvars`), `expires_at` = now + 8 h by default.
- `envs/demo/`: tiny, always on (one small instance running k3s server + workloads with `values-demo.yaml`), budget-capped.
- After apply, `scripts/cloud/create.sh` (8b) fetches the kubeconfig from SSM and runs `helmfile -e cloud-test apply` — the same charts as local.

### 8a.4 ADR

- `docs/adr/0033-cloud-and-cluster-choice.md`: AWS, k3s on EC2 spot vs a managed control plane (cost check of current managed-cluster control-plane pricing at decision time, as the PRD asks), no NAT gateway, how the edge is exposed (NodePort + security group, or a single NLB only in cloud-test with a teardown check).

### 8a.5 Local verification

- `terraform fmt`, `validate`, `tflint` (AWS ruleset), `trivy config` on every module and env.
- `terraform test` (`deploy/terraform/tests/*.tftest.hcl`) with `mock_provider "aws"`: tags present on every taggable resource in the plan, no NAT gateway, spot used for agents, security group never opens the k3s API to `0.0.0.0/0`, `expires_at` set for burst envs.
- `terraform plan` with real credentials only when available (Appendix A).

### 8a.6 Done when

- [x] Modules and both envs written, formatted, validated, linted and tested with mocks.
- [x] Tagging is enforced by tests; bootstrap and env READMEs written; ADR 0033 written.

### 8a.7 Implementation notes

Overview: [deploy/terraform/README.md](../../deploy/terraform/README.md); decision and cost check:
[ADR 0033](../adr/0033-cloud-and-cluster-choice.md). Built on 2026-12-12 **without an AWS account**. Everything was
checked locally (below); plan / apply / destroy against AWS are deferred to the cloud session (Appendix A).

- **Layout**: `bootstrap/` (state bucket), `modules/{tags,network,cluster,nodes,storage}`, `envs/{cloud-test,demo}`.
  Pins: AWS provider `~> 6.0` (6.75.0 locked) and random `~> 3.6`. Lock files are committed for the three roots and
  gitignored for modules. Default region `ap-south-1`.
- **State**: S3 bucket `eventpulse-tfstate-<account>`:
  - versioned, with old versions expiring after 30 days;
  - SSE-S3, public access block, owner-enforced;
  - a TLS-only bucket policy and `prevent_destroy`;
  - S3 native locking (`use_lockfile`), so no DynamoDB table.

  The environments use a partial backend: the key is in the code, while bucket and region come from a gitignored
  `backend.hcl`, so no account id is in the repository. Moving the bootstrap's own state into the bucket is
  documented (`backend.tf.example`).
- **Tags** (`modules/tags`):
  - `project`, `env`, `owner`, `managed_by`, plus `session` / `expires_at` when set; `extra` tags never override them.
  - A burst environment without a session and expiry fails at plan (precondition), and `expires_at` must be RFC 3339.
  - The tags go to the provider's `default_tags` and are set explicitly on every resource. The EBS CSI driver stamps
    them on every volume it creates (`controller.extraVolumeTags`), so the leak check (8b) can find volumes Terraform
    never knew about.
  - **Deviation:** `expires_at` = now + 8 h is not computed inside Terraform. A timestamp would change every plan,
    and an unknown value in `default_tags` breaks the provider. It is a required variable of cloud-test, which
    `scripts/cloud/create.sh` (8b) will set; the READMEs show the manual `-var`.
- **Network**:
  - public subnets in `az_count` zones (cloud-test 3: the charts spread over zones; the plan said 2), an internet
    gateway, **no NAT gateway**;
  - one security group: node to node, 6443 only from `operator_cidrs` (a validation refuses `/0`), Envoy's NodePort
    30080 from `edge_cidrs` (default the operator);
  - no SSH: Session Manager.
- **Cluster** (`modules/cluster`):
  - one on-demand server (Amazon Linux 2023 x86_64 from the public SSM parameter; the AMI is ignored after
    creation so a new release never replaces the control plane), IMDSv2 with hop limit 2, an encrypted gp3 root;
  - cloud-init installs pinned k3s `v1.37.2+k3s1` (traefik and servicelb off, zone label, provider id) and drops k3s
    add-on manifests: the EBS CSI driver chart, the `ebs-gp3` StorageClass (encrypted, WaitForFirstConsumer), and
    the AWS node termination handler (IMDS mode, spot nodes);
  - the join token is generated by Terraform into an SSM SecureString and read by the nodes at boot (never in user
    data; a test checks this). **Deviation:** the plan had cloud-init write the token; generating it up front lets
    the agents boot in parallel with the server;
  - the kubeconfig parameter (Intelligent-Tiering: it exceeds 4 KB) is owned by Terraform, so destroy removes it,
    and the server overwrites it with the public address and context `eventpulse-<env>` (the deploy workflow's
    default);
  - IAM: SSM core + the EBS CSI managed policy for every node, token read, and kubeconfig write on the server only.
- **Nodes** (`modules/nodes`): one ASG per group with a launch template (public IP, IMDSv2, encrypted volumes, tag
  specifications for instance, volume and ENI):
  - spot: 100% spot, price-capacity-optimized over 5 instance types, `capacity_rebalance`, label + taint
    `eventpulse.io/capacity=spot:NoSchedule`;
  - on-demand: label only.
  - **Deviation from the plan's table:** the plan tainted the on-demand group. The charts already tolerate the
    **spot** taint on stateless pods (step 3b) and only select on-demand nodes for the data plane, so spot is the
    tainted one; observability lands on on-demand nodes too.
- **Storage**: an optional snapshot bucket (off; `force_destroy`, 3-day expiry, private, TLS only).
- **Environments**:
  - cloud-test: server `t3a.medium`, 3 x `m6a.xlarge` on-demand, 3 (up to 8) spot.
  - demo: one `t3a.large` running everything, untainted, without the termination handler, 1 zone, no expiry.
  - Outputs: kubeconfig parameter, kube context, Envoy endpoint (`http://<server ip>:30080`), Kubernetes API,
    registry (GHCR: none in the cloud), tags, node groups.
  - The envs' Envoy values now say how the edge is exposed (NodePort + security group, no load balancer).
- **CI**: the `terraform` job's real `plan` now passes the backend (repository variable `TF_STATE_BUCKET`) and
  placeholder session variables, and the default region is `ap-south-1`. `terraform-check.sh` shares one provider
  download across directories (`TF_PLUGIN_CACHE_DIR`) and gained a policy step (no NAT gateway or EKS, no
  `operator_cidrs = 0.0.0.0/0` in tfvars). `.tflint.hcl`: AWS ruleset 0.50.0, `aws_resource_missing_tags`. The ASG's
  dynamic tags are invisible to the rule, so they are ignored there and checked by the test.
- **trivy**: no CRITICAL or HIGH finding. Accepted inline, each with its reason next to the rule:
  - public egress and an optionally public edge (no NAT, ADR 0033);
  - public IPs on subnets;
  - SSE-S3 instead of a customer-managed key.
- **Checked locally** (2026-12-12):
  - `make terraform-check` passes in 27 s: fmt, init + validate of 8 directories, tflint, 23 `terraform test` runs
    (tags 5, network 5, cluster 5, nodes 4, storage 2, cloud-test 1, demo 1), trivy, policy.
  - Negative control: dropping the tags from one route table fails `every_resource_tagged`.
  - Both rendered cloud-init scripts pass shellcheck; actionlint passes.
  - Local note: `terraform init` took ~3 min per directory on this connection even with the plugin cache. A
    filesystem mirror of the cache (`TF_CLI_CONFIG_FILE`) brought it to 1 s; CI downloads normally.
- **To verify in the cloud** (Appendix A):
  - [ ] bootstrap apply and state migration;
  - [ ] `terraform plan` / `apply` of cloud-test and demo; a second plan shows no changes (no drift: watch the
    ignored `ami` and the kubeconfig value);
  - [ ] the server writes the kubeconfig within minutes; nodes join with the right labels, taints and zones;
    `ebs-gp3` volumes get created tagged; the termination handler runs on spot nodes;
  - [ ] `helmfile -e cloud-test apply` + smoke through `envoy_endpoint`; demo fits in 8 GiB (else `t3a.xlarge`);
  - [ ] the chart versions pinned in `modules/cluster` (EBS CSI 2.40.0, NTH 0.27.2) work with Kubernetes 1.37;
    bump them if not;
  - [ ] the real hourly cost of cloud-test and demo, recorded in ADR 0033.

---

## Step 8b: Budgets, create and destroy, leak check (S7-F3, part 2)

**Owns:** "budget alarms ... are part of the code; a leak check confirms nothing remains after destroy" of S7-F3; PRD cost controls (alerts at $10 / $25 / $50, a hard cap, teardown after every session); the Terraform row of the Test plan.

### 8b.1 `budget` module

- AWS Budgets: monthly cost budget filtered by the `project=eventpulse` tag (cost allocation tag activation documented as a one-time console step), notifications at **$10, $25, $50** actual and a forecast notification, to an email (variable) and an SNS topic.
- **Hard cap:** a Budgets action at the cap (variable, default $60) that applies an IAM deny policy for `ec2:RunInstances` / `ec2:StartInstances` to the Terraform role and a Lambda (small, in the module) subscribed to the SNS topic that stops every running instance tagged `project=eventpulse`. Documented limits: AWS budgets lag by hours, so the cap is a backstop; the session discipline is the primary control.
- The `budget` module lives in its own always-on env state (`envs/account/`) so destroying `cloud-test` never removes the alarms.

### 8b.2 Lifecycle scripts

- `scripts/cloud/create.sh` (`make cloud-up`): checks budget env exists, `terraform apply` for `cloud-test` with a new `session` id, waits for nodes, kubeconfig, `helmfile -e cloud-test apply`, smoke, prints hourly cost estimate (from instance prices table in tfvars or `infracost` if installed) and the auto-destroy deadline.
- `scripts/cloud/destroy.sh` (`make cloud-down`): **pre-destroy cleanup** of resources Terraform did not create: `helmfile destroy`, delete every PVC and wait until the EBS volumes are gone, delete any Service of type LoadBalancer and wait for the LB to disappear; then `terraform destroy`; then the leak check. Refuses to finish green unless the leak check is clean.
- `scripts/cloud/leak-check.sh` (`make cloud-leak-check`): Resource Groups Tagging API for `project=eventpulse` and `env=cloud-test` (and `session=<id>`), plus untagged sweeps of the usual leakers (EBS volumes `available`, snapshots, ENIs, Elastic IPs, load balancers, security groups in the deleted VPC, CloudWatch log groups) in the region; exit non-zero with a list on any finding. Writes `docs/generated/cost/leak-check-<session>.json`.
- **Auto-destroy safety net:** `.github/workflows/cloud-env.yml` with `workflow_dispatch` (create / destroy) and a schedule (hourly) that destroys any `cloud-test` env past its `expires_at` tag and runs the leak check.
- **Cost report per session** (Artifact 7): `scripts/cloud/cost-report.sh` reads Cost Explorer by `session` tag after the session (data lags a day) → `docs/generated/cost/session-<id>.json` and a line in `docs/reports/stage-7-cost.md` (hourly cost per env, cost per test session, leak check result).

### 8b.3 Tests

- `terraform test` (mocks): budget notifications at exactly 10/25/50, the action exists and targets the right role, the Lambda's IAM policy is limited to tagged instances.
- Lambda unit test (stops only tagged instances; dry run mode).
- Scripts: `bats` or shell tests with a fake AWS CLI on `PATH` that returns canned responses: leak check finds a planted volume and fails; destroy refuses to report success when the leak check fails; create refuses when the account budget env is missing.
- Optional local apply against LocalStack for the network and tags modules (if LocalStack community covers the resources; record what it does not cover).

### 8b.4 Done when

- [x] Budgets, hard cap and alarms are code, tested with mocks.
- [x] One command creates and one command destroys `cloud-test`; destroy always ends in a leak check.
- [x] Auto-destroy workflow and cost report written; the real apply/destroy is listed in Appendix A.

### 8b.5 Implementation notes

Built on 2026-12-12 **without an AWS account**: everything is checked locally (below). Every real run is in
Appendix A. Entry points: [envs/account/README.md](../../deploy/terraform/envs/account/README.md),
[envs/cloud-test/README.md](../../deploy/terraform/envs/cloud-test/README.md), `make help | grep cloud-`.

- **`modules/budget`**:
  - a monthly COST budget filtered on `user:project$eventpulse`;
  - ACTUAL alerts at exactly **$10 / $25 / $50**, plus FORECASTED and ACTUAL at the cap (**$60**), by email and to
    SNS. A precondition keeps every alert below the cap.
  - **Hard cap, two parts:**
    - a Budgets action (APPLY_IAM_POLICY, automatic) that attaches a deny `ec2:RunInstances` /
      `ec2:StartInstances` policy to the deploy role (and optional users). Its execution role may attach only that
      policy, only to those principals.
    - a Python Lambda on a separate cap topic that sets every Auto Scaling group tagged `project=eventpulse` to 0
      and stops every tagged instance. Its IAM allows stop / update **only** with the `aws:ResourceTag/project`
      condition; it can describe anything and never terminates. Zeroing the groups first matters: otherwise the ASG
      replaces what the Lambda stopped. There is a `dry_run` rehearsal mode.
  - The topics are unencrypted on purpose: Budgets cannot publish to an `aws/sns` key (trivy ignore with the reason).
  - Cost allocation tags (`project`, `env`, `session`) are behind a flag: AWS activates a tag only after it has seen
    it, so it is enabled on the second apply.
  - A real bug the test caught: `"user:${key}$${value}"` escapes the interpolation (`$${`), so the filter would have
    been the literal text. Now `format("user:%s$%s", ...)`.
- **`envs/account`** (always on, own state key):
  - the budget plus, **beyond the plan, the GitHub OIDC roles**, because cloud-env.yml needs credentials without
    stored keys;
  - `eventpulse-github-plan`: ReadOnlyAccess, any ref, used by CI's plan on pull requests;
  - `eventpulse-github-deploy`: PowerUserAccess plus IAM only on `eventpulse-*` roles and instance profiles, and an
    explicit deny on itself. Its trust allows only `main` and the `cloud-test` / `demo` GitHub environments. It is
    the role the cap denies new instances to.
  - Personal values (emails, owner, repository) live in a gitignored `*.auto.tfvars`.
- **Scripts** (`scripts/cloud`, shared `lib.sh`, every call names region / directory / context):
  - `create.sh` (`make cloud-up`), in order:
    1. refuses without the account budget, or when the env already has resources;
    2. `session = s<UTC date-time>`, `expires_at = now + HOURS` (default 8), the API open to this machine's /32;
    3. apply, then the kubeconfig polled from SSM until it is no longer `pending`, written with mode 600;
    4. waits until `expected_nodes` are Ready;
    5. `helmfile -l name=ep-cluster`, then `scripts/k8s/secrets.sh` (Secrets generated in the cluster, as locally),
       then the rest;
    6. smoke through `envoy_endpoint`, then an estimate from the AWS Price List API and current spot prices (no
       hard-coded price table), then `.run/cloud/<env>/session.json`.

    It warns when the GHCR packages are not anonymously pullable (no pull secret is created). The plan said
    infracost or a tfvars price table; live AWS prices need neither.
  - `destroy.sh` (`make cloud-down`), in order:
    1. helmfile destroy, deletes Services of type LoadBalancer, deletes every PVC and the app namespaces, and waits
       for the EBS CSI volumes to disappear;
    2. `terraform destroy`, retried once;
    3. deletes "available" volumes tagged project + env (+ session): the cluster-unreachable fallback;
    4. runs the leak check. The exit code is the leak check's: never green with a leak.
  - `leak-check.sh`:
    - finds everything still tagged `project=eventpulse,env=<env>`, **any session**, so an older leak counts too.
      Each tagged ARN is re-checked with a describe call, because the Tagging API lags behind deletions. Only a
      NotFound answer drops a finding; a permission error never turns into "clean".
    - looks by name: IAM roles / instance profiles, SSM `/eventpulse/<env>/`, log groups.
    - sweeps the usual leakers when they are ours or untagged: available volumes, snapshots, unattached ENIs,
      unassociated EIPs, ELBv2 / classic load balancers, `k8s-*` security groups.
    - re-checks RETRIES times before failing. The report goes to `docs/generated/cost/leak-check-<session>.json`
      **with the account id masked**.
  - `auto-destroy.sh`: expired when the state's `expires_at` has passed, **or** any tagged instance's `expires_at`
    tag has (the tags win over a stale state), or resources exist without a valid expiry. Orphans with an empty state
    fail the run through the leak check. The demo is never auto-destroyed.
  - `cost-report.sh` (`make cloud-cost-report`): Cost Explorer UnblendedCost filtered by the `session` tag, by
    service, divided by the hours between created and destroyed. Writes `docs/generated/cost/session-<id>.json`
    and a row of [docs/reports/stage-7-cost.md](../reports/stage-7-cost.md), replaced when rerun.
  - `cost-estimate.sh` (`make cloud-cost-estimate`).
  - `runner-access.sh`: **beyond the plan**. A hosted runner cannot reach an API open only to `operator_cidrs`, so
    it adds 6443 / 30080 for its own /32, tagged with the run id, and removes them in an `if: always()` step.
    `deploy.yml`'s cloud-test job now uses it too, and reads the kubeconfig from SSM through OIDC (falling back to
    the 7b secret).
- **Workflows**:
  - `cloud-env.yml`: dispatch `create` / `destroy` / `leak-check` × `cloud-test` / `demo`, in the GitHub
    environment of the same name. An hourly schedule runs auto-destroy. One operation per env at a time
    (concurrency, never cancelled). Without the repository variables every job prints a notice.
  - `ci.yml`: the plan uses `AWS_PLAN_ROLE_ARN`; `bats` is installed; `scripts/cloud/**` triggers the job.
- **Outputs added to the envs** for the scripts: `session`, `expires_at`, `expected_nodes`, `sizing`.
- **Tests**:
  - `terraform test`: budget 6, account 2. Total under `deploy/terraform`: 33.
  - The Lambda: 4 unittest cases (only tagged instances, only running / pending, dry run, batches of 50).
  - `scripts/cloud/tests/cloud.bats`: 23 cases against fake `aws` / `terraform` / `kubectl` / `helmfile` / `curl`
    with canned answers (`CLOUD_FAKE_BIN`):
    - the leak check finds a planted volume and fails, and ignores another project's volume;
    - "gone" vs "cannot check" is handled correctly;
    - no account id in the report; no credentials gives exit 2;
    - destroy cleans before it destroys and leak-checks last, refuses green with a leak, never succeeds after a
      failed destroy, and deletes only the session's tagged volumes;
    - create refuses without the budget or with an existing env, passes session / expiry / CIDR / owner, records
      the session, and writes the kubeconfig with mode 600;
    - the cost report's sums and its replaced row;
    - runner access opens only the runner's /32 and closes only its run's rules;
    - auto-destroy's four cases and the demo.
  - LocalStack was not tried. The mock provider covers the plan's logic, and community LocalStack does not cover
    Budgets or Cost Explorer.
- **Checked locally** (2026-12-12):
  - `make terraform-check` passes in about 2 min 45 s: fmt, validate of 10 directories, tflint, 33 terraform tests,
    trivy (no finding at HIGH or above), policy, Lambda, and bats;
  - shellcheck on every script; actionlint on the three workflows;
  - negative control: removing the leak check from `destroy.sh` fails 4 bats cases.
- **Lock files** were created from a local filesystem mirror, so they hold the linux_amd64 hashes only, which is
  what CI uses. On another platform run `terraform providers lock -platform=...` once.
- **To verify in the cloud**: Appendix A rows marked 8b.

---

## Step 9: Rolling deployment under load, proven clean (S7-F5)

**Owns:** S7-F5 "rolling deployment under load with zero failed requests and no lost acknowledged events"; the Rolling deploy row of the Test plan; the exit criteria "zero-failure rolling deploy under load, verified by the pipeline audit" and "graceful shutdown proven for API and consumers" (in the cluster).

### 9.1 `tools/rollout-audit` (`make rollout-audit`)

- Starts the audit (`tools/audit start`), runs k6 at a constant arrival rate through Envoy (`RATE`, default the local SLO load), waits 60 s of steady state, triggers a rollout of one or more components (`helm upgrade` with a new image tag — a real version bump, or `kubectl rollout restart` for a pure restart), waits for the rollout to complete, keeps load 60 s more, stops k6, ends the audit (drain wait + reconciliation).
- **Pass conditions:** k6 failed requests = 0 (any status other than 202, excluding 429 from rate limits that would happen without a deploy; connection errors count as failures), audit reconciles (every acknowledged event in ClickHouse), duplicates within the documented bound, consumer lag returns to baseline, no SLO page fired.
- Modes: `--component ingest-api`, `--component consumers` (all KEDA consumers at once), `--component all`, `--component data` (a PgBouncer rollout; a Strimzi rolling restart of brokers, which the operator does one at a time).
- Output: `docs/generated/rolling-deploy.json` (per run: component, rate, failed requests, error codes, p99 during rollout, rebalance count, duplicates, rollout time, audit verdict) and a section in `docs/reports/stage-7-rolling-deploy.md`.

### 9.2 What usually needs fixing (work through until clean, record each fix)

- Endpoint propagation: `preStop.sleep` long enough for Envoy's DNS refresh + health check to drop the pod (measure: time from pod deletion to Envoy marking it unhealthy; set sleep above it with margin).
- Readiness off before Nest starts closing (1b order test, now in the cluster).
- Keep-alive: draining pods answer `Connection: close`; Envoy idle timeout < Node keep-alive (5).
- New pods ready only when the producer is connected (no 503 burst on new pods).
- `maxSurge: 1, maxUnavailable: 0` and PDB `maxUnavailable: 1` for the APIs; enough capacity for the surge pod (requests vs quota).
- Consumers: cooperative rebalancing, final commit before leave, `terminationGracePeriodSeconds` > batch flush time; processor checkpoint on revoke; duplicates measured per rollout.
- Schema and migrations: the release under test includes a no-op expand migration to prove the hook ordering under load.

### 9.3 Tests

- `make rollout-audit COMPONENT=ingest-api` ×5 consecutive runs, all clean.
- `COMPONENT=consumers` and `COMPONENT=all` ×3 each, all clean (zero failed requests, audit reconciles).
- **Graceful shutdown in the cluster:** `kubectl delete pod` (SIGTERM) of an ingest pod and of each consumer under load → same pass conditions (Test plan row; this is the in-cluster proof, not experiment I1's full catalog).
- **Negative control:** set `preStop.sleep: 0` and readiness flip off via values → the same run produces failed requests (proves the test can fail); revert.

### 9.4 Done when

- [ ] Five consecutive clean API rollouts and three clean all-component rollouts under load, verified by the audit.
- [ ] Negative control fails as expected.
- [ ] Every fix recorded in the implementation notes and in `docs/design/deployment.md` ("why zero-downtime needs several cooperating settings").

### 9.5 Implementation notes

**Built:**

- `tools/rollout-audit`:
  - `src/cli.ts`: the run.
  - `src/cluster.ts`: kubectl, the edge, Prometheus, ClickHouse and k6.
  - `src/components.ts`: COMPONENT → workloads.
  - `src/verdict.ts`: the pass conditions, unit-tested.
  - `src/report.ts`: the JSON file, and the report section between markers.
  - `src/config-check.ts`: rules R1 to R8, unit-tested with each rule broken on purpose.
  - README.
- Make targets:
  - `make rollout-audit [COMPONENT ACTION RATE RUNS VERSION ENV]`;
  - `make rollout-audit-all`: all of 9.3 in one go;
  - `make rollout-config-check`.
- Step 5 of `make k8s-validate`, so the charts job in CI.
- Migration `db/migrations/0022_rollout_expand_noop.sql`.
- Reports and docs:
  - `docs/reports/stage-7-rolling-deploy.md`;
  - `docs/design/deployment.md` section "why zero-downtime needs several cooperating settings".

**Decisions:**

- **The audit is inline, not `tools/audit start`.**
  - The run creates its own tenant, so "every acknowledged event in ClickHouse" is exact: `uniqExact(event_id)` for the tenant ≥ k6's 202 count.
  - Extra rows are allowed only up to the answers without a verdict (5xx, network errors).
  - Duplicates are `count()` − distinct before the merge. The bound is max(50, 2 % of the 202s), and the 2 % is to be tightened from the measured runs.
  - This is the same reconciliation as the step 6 KEDA test, and it needs no audit session state across the rollout.
- **Endpoint propagation (9.2 first bullet).**
  - Envoy resolves the headless Services with `respect_dns_ttl`. CoreDNS answers with a 5 s TTL (the kubernetes plugin default).
  - Bound = 5 s + 1 s endpoint propagation + 1 s margin = 7 s, so preStop stays at 8 s. R2 checks this on every environment.
  - The real time from pod deletion to Envoy's last request is what a failed run's k6 log shows (each failure with its time). If a run fails on it, the measured value replaces the estimate here.
- **The negative control differs from the plan's wording on purpose.**
  - It uses `preStop.sleepSeconds: 0` + `SHUTDOWN_DEADLINE_MS=1`, set by `helm upgrade --reuse-values` with no load, then a restart under load, then `helm rollback`.
  - The plan's "readiness flip off" is not a values knob: the lifecycle package always flips readiness first. A 1 ms deadline is the closest equivalent: in-flight requests are cut, and Envoy does not retry them (`reset-before-request` only, R7).
- **Consumers keep eager rebalancing.**
  - Cooperative-sticky needs incremental assign / unassign in every custom `rebalance_cb` (sink lanes, processor checkpoint restore and fencing, notifier, config invalidator).
  - It is recorded as the fix to make if measured duplicates exceed the bound. Every run records rebalances (`ep_consumer_rebalances_total`) and duplicates.
  - The final commit before leaving the group, and the processor checkpoint on revoke, exist since S3/S4. Grace 40 s > preStop 8 + deadline 25 s is R3.
- **`COMPONENT=all ACTION=upgrade` also applies ep-jobs.** Its pre-upgrade migration hooks then run under the same load.
- **`COMPONENT=data`** rolls PgBouncer, and the brokers through the `strimzi.io/manual-rolling-update` annotation, one broker at a time.

**Checked here:**

- vitest: 24 tests (verdict, report, config check); tsc and oxlint clean.
- `make rollout-config-check`: rules hold on local 58/58, ci 57/57, cloud-test 60/60, demo 54/54.
- actionlint and shellcheck pass.
- `DRY_RUN=1` prints the plan, and the guards reject a bad negative or upgrade.

**Not run yet (needs the cluster, about 2 h on k3d):**

- `make rollout-audit-all`. The Done-when boxes stay open until it runs.
- Fixes found by those runs go into the report's table and here.

---

## Step 10: Chaos experiment framework (S7-F10)

**Owns:** S7-F10 "a chaos experiment suite with hypotheses, abort conditions, and recorded results" — the **suite** (framework, injectors, recording, report). Running the experiments I1 to I14 is out of scope for this plan; this step makes each one a file to fill in and a command to run.

### 10.1 Experiment format (`chaos/experiments/<id>-<name>.yaml`)

```yaml
id: I1-api-pod-kill
title: Kill one ingest-api pod under load
hypothesis: >
  Killing any single ingest pod causes no failed acknowledged requests beyond a brief window and no data loss.
steady_state:            # checked before, during (abort) and after
  - { name: ingest-availability, promql: 'slo:sli_error:ratio_rate5m{slo="ingest-availability"}', max: 0.001 }
  - { name: lag-raw, promql: 'sum(kafka_consumergroup_lag{consumergroup="sink-clickhouse"})', max: 50000 }
load:   { k6: loadtests/k6/stage-7/steady.js, rate: 300, duration: 10m }
blast_radius: { namespace: ep-app, selector: app=ingest-api, max_pods: 1 }
inject:
  - { at: 2m, action: pod-kill, selector: app=ingest-api, count: 1 }
abort:                   # any true -> stop injection, roll back the fault, mark ABORTED
  - { promql: 'slo:sli_error:ratio_rate1m{slo="ingest-availability"} > 0.05', for: 60s }
  - { promql: 'increase(ep_canary_lost_total[5m]) > 0' }
expect: { alerts: [], recover_within: 120s, audit: reconciles }
record: [error_rate, p99, lag, restarts, alerts_fired]
```

- JSON Schema for the file; `chaos validate` checks every experiment.
- One file per experiment I1-I14 as **templates** with the PRD's hypothesis, injection, blast radius and expected alert pre-filled, `status: not-run` (writing them is part of the framework; running them is not).

### 10.2 Runner (`chaos/runner/`, TypeScript CLI, `make chaos EXP=I1-api-pod-kill`)

- Preflight: correct kube context (refuses a context not on an allow-list: `k3d-ep`, the cloud-test context), steady state holds for 2 minutes, no other experiment running (a lock ConfigMap).
- Starts load and the audit, injects at the given times, polls abort conditions every 5 s, **reverts every fault on abort, on success, on Ctrl-C and on runner crash** (each injector registers its revert first; a `chaos revert-all` command removes leftovers by label `chaos.eventpulse/run=<id>`).
- Measures **time to detect** (injection → first related alert firing, from the Alertmanager API) and **time to recover** (injection → steady state holds again for 60 s), error budget consumed (from the error-budget recording rules over the run window), whether human action was needed (a flag the operator sets via `chaos note`), audit verdict.
- Writes `chaos/results/<id>/<run-ts>.json` (raw series snapshots for the run window via Prometheus API, alerts, k8s events, timeline) and appends a row to `docs/chaos-report.md` via the report generator.

### 10.3 Injectors (`chaos/injectors/`), each with apply + revert + a self-test

| Injector | Mechanism | For |
| --- | --- | --- |
| `pod-kill` | `kubectl delete pod` (grace or `--force --grace-period=0`) | I1 |
| `node-drain` / `node-stop` | `kubectl drain`; `docker stop k3d-…-agent-N` locally, EC2 stop / spot interruption simulation (FIS or terminate) in cloud | I2 |
| `net-delay`, `net-loss`, `net-partition` | `tc netem` from a privileged debug pod in the target pod's network namespace (`kubectl debug --profile=netadmin`), or Chaos Mesh `NetworkChaos` if installed; NetworkPolicy deny for partitions | I3, I4 |
| `disk-fill` | `fallocate` in the target volume via exec, bounded by size and stop threshold | I5 |
| `cpu-stress`, `io-throttle` | stress process in a sidecar/ephemeral container; cgroup CPU quota change through a values override | I6, I8 |
| `deploy-bad` | the `BAD_MODE` images of 7b through the pipeline | I7 |
| `values-override` | a temporary Helm values change (limits, probes, preStop, scaler settings), reverted by `helm rollback` | I8, I9, I10, I11 |
| `scale` / `pause-consumer` | replicas or KEDA pause annotation | I11 |
| `metric-label` / `stop-component` | feature flag that adds a tenant label; scale Prometheus/Alertmanager to 0; misrouted Alertmanager config | I12 |
| `terraform` | manual drift and interrupted apply helpers (cloud only) | I13 |
| `alert-style` | toggles a set of cause-based alert rules for comparison | I14 |

- Chaos Mesh is optional (ADR note); the default injectors work with plain `kubectl` so the suite runs on the laptop without another operator.

### 10.4 Report generator (`chaos report`)

- `docs/chaos-report.md`: table per experiment (hypothesis, result: confirmed / refuted / aborted / not-run, MTTD, MTTR, error budget consumed, audit, human action, fixes and their commits), predictions vs results section (the PRD's "three failures you expect to hurt most" — the template and the predictions file `chaos/predictions.md` are created here; the user fills the predictions before running anything).

### 10.5 Tests (framework only, no experiment from the catalog)

- Unit: schema validation, abort evaluation, MTTD/MTTR computation from a recorded timeline, report rendering (golden file).
- Each injector's self-test against a throw-away `chaos-target` Deployment (a busybox-like Node echo pod in namespace `ep-chaos-test`): apply, observe the effect, revert, observe it gone.
- Runner self-test experiment `chaos/experiments/self-test.yaml` against `chaos-target`: inject a fault that trips an abort condition → runner aborts, reverts, writes an ABORTED record; a second one that recovers → records MTTD/MTTR.
- Safety: the runner refuses an unknown kube context and a blast radius outside its namespace.

### 10.6 Done when

- [ ] Experiment format, runner, injectors, recording and report generator built and tested on the self-test target.
- [x] Fourteen experiment templates (I1-I14) present and validated; `chaos/predictions.md` template ready.
- [x] `docs/runbooks/chaos-game-day.md`: how to run a game day safely.

### 10.7 Implementation notes

**Built:**

- `chaos/` is a workspace package, `@eventpulse/chaos`: in `make test`, `lint`, `typecheck` and CI's `code` filter. It contains:
  - `schema/experiment.schema.json`;
  - `experiments/`: I1–I14 as templates with `status: not-run`, plus `self-test-abort` and `self-test-recover`;
  - `runner/`:
    - `cli.ts`: list, validate, run, self-test, revert-all, note, report;
    - `run.ts`;
    - `evaluate.ts`: pure;
    - `safety.ts`, `lock.ts`, `observe.ts`, `report.ts`, `selftest.ts`;
  - `injectors/`: 19 injectors, `undo.ts`, `debug.ts`;
  - `target/chart`: chaos-target;
  - `alert-styles/cause.yaml`;
  - `predictions.md`;
  - `results/`.
- Make targets: `chaos EXP=`, `chaos-list`, `chaos-validate` (part of `ci-lint`), `chaos-self-test`, `chaos-revert-all`, `chaos-note`, `chaos-report`.
- `docs/chaos-report.md` (generated; `report --check` in CI) and `docs/runbooks/chaos-game-day.md`.

**Decisions:**

- **Reverts are data, not closures.**
  - Each injector registers an `Undo` (helm-rollback, uncordon, docker-start, debug-stop, scale, annotate, patch, secret-data, delete, command) *before* it changes anything.
  - The runner keeps the list in the lock ConfigMap `default/chaos-lock`, so `chaos revert-all` can undo a run whose runner was SIGKILLed.
  - The lock is released only when every revert succeeded.
- **In-pod faults** (`tc`, `iptables`, `fallocate`, busy loops, IO loops) run in an ephemeral container (`kubectl debug --profile=netadmin|sysadmin [--target]`, image `nicolaka/netshoot:v0.13`).
  - That needs no sidecar, privileged DaemonSet or operator.
  - The container is a dead man's switch: it reverts at a deadline (the run's length + 5 min) even if nobody stops it.
- **Chaos Mesh is optional and not used.**
  - Everything runs with plain `kubectl`, `helm` and `docker`, so the suite runs on the laptop with no extra operator. It also has no CRDs to keep in step with the cluster version.
  - Chaos Mesh's `NetworkChaos` / `StressChaos` could replace `net.ts` / `stress.ts` behind the same injector names if gray failures need more than netem.
- **Partitions use `iptables` in the pod's network namespace, not NetworkPolicies.** NetworkPolicies only add allows: a deny can't override the charts' allow rules.
- **`net-*` with `to`** filters on the destination pods' IPs **and** their Services' ClusterIPs: a pod sees the ClusterIP as the destination (the DNAT happens on the node).
- **`io-throttle` is IO contention** (O_DIRECT write loops on the same volume), not a cgroup IO limit: that would need node access. The CPU *limit* variant (I8) is a `values-override` of `resources.limits.cpu`, which the ep-service schema allows.
- **Definitions:**
  - MTTD: injection to the first *expected* alert's `startsAt` in Alertmanager; with none expected, the first page.
  - MTTR: injection to the first sample after the **last** steady-state violation, once the recovery window is covered. "The first window of 60 s" would count a slow-to-show impact as an instant recovery.
  - Error budget consumed: the SLO's own good / total selectors from `deploy/observability/slo.yaml` over the run, divided by the 30-day budget.
- **The kube context allow-list** is `k3d-eventpulse,eventpulse-cloud-test` (`CHAOS_CONTEXTS`). The plan said `k3d-ep`; the cluster is named `eventpulse` (step 3a).
- **The audit is the step 9 one.** It uses the run-scoped tenant and `uniqExact(event_id)` vs k6's 202s, with the k6, edge and ClickHouse helpers imported from `tools/rollout-audit`.
- **The runner tolerates a blind Prometheus only when the experiment stops Prometheus itself (I12).** Otherwise, 60 s without Prometheus aborts the run.
- **The runner self-test uses `scale`, not `pod-kill`.** A killed pod is replaced in seconds, which kube-state-metrics' scrape interval may never see. Running at 1 replica for 60 s gives a reliable MTTD (ChaosTargetDegraded) and MTTR.
- **Injector self-tests not run against chaos-target:**
  - `deploy-bad`: proven by `make rollback-drill`;
  - `metric-label`: a fixed `values-override`;
  - `terraform-*`: cloud only;
  - node injectors: only with `NODES=1`, since they disturb the whole cluster.
- **`alert-misroute` is self-tested on a copy of the Alertmanager secret in `ep-chaos-test`**, never the live one.

**Checked here:**

- vitest: 29 tests (schema and semantics, safety, abort / MTTD / MTTR / budget / verdict, the report against a golden file, injector scripts and checks).
- tsc, oxlint and shellcheck are clean.
- `make chaos-validate`: 16 files valid, catalog complete, report current.
- `DRY_RUN=1` prints the plan.
- An unknown context is refused, and so is `deploy-bad` in the cloud.

**Not run yet (needs the cluster):**

- `make chaos-self-test` (then `NODES=1`): the first Done-when box stays open until it passes.
- No experiment from the catalog: that is the game day, out of scope here.

---

## Step 11: Incident tooling and the blameless postmortem (S7-F11)

**Owns:** S7-F11 "at least one blameless postmortem for a failure you caused" and Artifact 4.

### 11.1 Tooling

- `docs/postmortems/TEMPLATE.md` with the PRD's sections: Summary and impact (who/what, how long, error budget burned), Timeline (detection, diagnosis, mitigation, resolution, with timestamps), Root cause and contributing factors, What went well / poorly / where we got lucky, Action items (owner, due date, tracking link, verified-by).
- `tools/incident timeline --from --to` builds the timeline from real sources: Alertmanager alert history (firing/resolved times), Kubernetes events (pod kills, restarts, rollouts, OOMKilled), Helm release history, deploy annotations, chaos runner records — merged and sorted, as a Markdown table to paste.
- `tools/incident budget --slo <name> --from --to` computes error budget consumed in the window (from the recording rules) and minutes of equivalent full unavailability.
- Action items: each one is a GitHub issue created by `tools/incident actions` from the postmortem's table (labels `postmortem`, `action-item`), or a checklist in the file when GitHub is not used; a CI-free check (`make postmortem-check`) fails when a postmortem has an action item without owner, due date, or verification note once its due date passed.
- `docs/runbooks/incident-response.md`: roles (even when it is one person), comms template, when to declare, when to write a postmortem (any page that burned > 5% of a budget, any acknowledged event lost, any rollback in cloud).

### 11.2 The postmortem (a failure caused during this build)

- Subject: a real failure caused while building this stage, recorded as it happens, for example the first unclean rollout of step 9 (failed requests during a rolling deploy) or a rollback drill of step 7b where the `leak` variant escaped the bake. Not a chaos experiment from the catalog.
- From the start of step 9, keep `docs/postmortems/working-notes.md` (timestamps, what you saw, what you tried). When the failure happens, write `docs/postmortems/2026-12-<dd>-<slug>.md` from the template using `tools/incident timeline` and `budget`, with real numbers.
- Action items verified (each one links the commit or test that closes it).

### 11.3 Tests

- `tools/incident` unit tests with recorded Alertmanager / k8s event fixtures (timeline order, budget math against a hand-computed example).
- `make postmortem-check` passes on the written postmortem and fails on a fixture with a missing owner.

### 11.4 Done when

- [ ] Template, timeline and budget tools, action item tracking work.
- [ ] One blameless postmortem written with real timeline, budget burned, root cause, contributing factors and verified action items.

### 11.5 Implementation notes

**Built:**

- `tools/incident`: a workspace tool, in `make test` and `lint`. Commands `timeline`, `budget`, `actions`, `check`, from `src/cli.ts`; pure modules `timeline.ts`, `sources.ts` (parsers), `budget.ts`, `postmortem.ts`, `time.ts`; README.
- Make targets: `incident-timeline`, `incident-budget`, `incident-actions`, `postmortem-check`.
- `docs/postmortems/`: `TEMPLATE.md` (the PRD's sections), `working-notes.md`, README (the index).
- `docs/runbooks/incident-response.md`: when to declare, roles, the first 10 minutes, the comms template, when a postmortem is due, how to write one.

**Decisions:**

- **The alert history is Prometheus's `ALERTS{alertstate="firing"}` over the window, not Alertmanager.** Alertmanager's API returns only the alerts active now.
  - Firing / resolved times come from the series' runs.
  - A gap longer than two steps splits them.
  - An alert still firing at the window's end gets no "resolved" line.
- **Kubernetes events expire after about an hour.** The timeline also reads every container's `lastState.terminated` (OOMKilled, Error), which stays on the pod. `SAVE=` keeps a copy. Only Warnings and lifecycle reasons are kept (`--all-events` for everything).
- **Deploy annotations come from the `deploy.sh` records**, which hold the same events as the Grafana annotations:
  - `docs/generated/deploys.json`, and `.run/k8s/deploy/*/deploy.json` for runs with RECORD=0: start, detection, result and rollback;
  - Grafana itself is read only when `GRAFANA_URL` + `GRAFANA_AUTH` are set.
- **Phases in the timeline are suggestions:**
  - first page = detection;
  - rollback / uncordon / revert = mitigation;
  - last alert resolved = resolution;
  - a working note's `[phase]` wins.
- **The budget is computed from the SLO's own selectors in `slo.yaml`.** These are the numbers the burn-rate alerts saw.
  - Hand-checked in the tests: 0.1 % errors for 1 h = 1/720 of a 99.9 % / 30 d budget, and a 14.4× burn for 1 h = 2 %.
- **`actions` is a dry run by default, because opening GitHub issues is outward-facing.**
  - `CREATE=1` opens them with `gh` (labels created if missing) and writes each URL into the Tracking cell.
  - `CHECKLIST=1` tracks the items in the file instead.
- **`make postmortem-check` is not in CI (the plan's "CI-free check").** Once an item's due date passes it fails until "Verified by" is filled, and that must not break unrelated pull requests. Run it before closing a postmortem and at the end of the stage.

**Checked here:**

- vitest: 18 tests on recorded-shape fixtures (alert ranges, events, pods, Helm history, a deploy record, working notes, postmortems): timeline order, phases, budget math, check, tracking write-back, checklist.
- tsc and oxlint are clean.
- `postmortem-check` passes on an empty directory and fails on the missing-owner fixture.
- `actions` dry run; `timeline` from local records.

**Not done:** the postmortem itself (11.2) needs a real failure with real numbers, and none has happened yet. Nothing in steps 9–10 has run on the cluster. The working notes start now. The first unclean `make rollout-audit`, rollback drill or chaos self-test becomes the subject. Then `incident-timeline` / `incident-budget` over its window, the postmortem from the template, and its action items verified.

Both Done-when boxes stay open until then:

- the tools are tested on fixtures, but not yet on a real incident;
- the postmortem is not written.

---

## Step 12: Close-out

**Purpose:** the PRD exit criteria, artifacts and guarantees; nothing new built.

### 12.1 Guarantees (G34+ in `docs/delivery-guarantees.md`, each mapped to a passing test)

Write each only after its test passes. Candidates:

| Claim | Proved by |
| --- | --- |
| A rolling deploy of any component under load loses no acknowledged event and fails no request | `rollout-audit` report (step 9) |
| SIGTERM on any service drains in-flight work: ingest answers or 503s every request, consumers commit what they processed | `tests/lifecycle` (1b) + in-cluster run (9) |
| Liveness never depends on a dependency | `tests/lifecycle` liveness-independence cases (1b) + chart guardrail unit test (3b) |
| Consumer replicas never exceed partitions | `helm unittest` render failure (6b) |
| The rule engine never double-fires across rebalances | `tests/rules` multi-engine cases (6c) |
| Every paging alert has a runbook; burn-rate alerts fire and resolve as designed | runbook check + `promtool test rules` (4a, 4b) |
| A bad deploy is rolled back automatically | rollback drill report (7b) |
| Every cloud resource is tagged and the budget alarms exist | `terraform test` (8a, 8b) |

### 12.2 Docs and artifacts

- `docs/design/deployment.md` (deployment diagram: namespaces, workloads, data plane, edge, observability; local vs cloud) and an updated architecture diagram in `README.md`.
- ADRs written in their steps: 0028 stateful systems, 0029 CPU limits policy, 0030 probe policy, 0031 Envoy over NGINX, 0032 partition-parallel rule engine, 0033 cloud and cluster; plus 0034 scaler choices (HPA CPU for APIs, KEDA lag for consumers, singletons fixed) if not covered by `docs/design/autoscaling.md`.
- Runbooks for every page (4b) checked; `docs/slo.md`; `docs/chaos-report.md` (templates, not-run rows); the postmortem (11).
- Remove the Stage 0-6 metric names kept in parallel (2a) and `ep_rule_engine_is_leader` (6c); update old dashboards in the same commit.
- `notebook/ops-notes.md` complete (liveness vs readiness, the rolling-update walk-through, KEDA and partitions, burn-rate vs CPU alerts, node death: what recovers alone, the postmortem summary) — the self-test questions.
- **Appendix A** below copied into `docs/reports/stage-7-deferred-cloud-tests.md` as the checklist for the cloud session.

### 12.3 Verification

- `make test-all` (compose suites, plus the new Stage 7 suites that run locally: lifecycle, observability, edge, autoscaling, rules multi-engine, chaos framework self-tests), `make guarantees`, CI green on the branch, `make k8s-up` from a clean machine state, `make rollout-audit COMPONENT=all` once more.
- Tag `stage-7-complete` (after the user approves the commit).

### 12.4 Done when

- [ ] Every exit criterion of PRD section 12 that can be met locally is ticked; the rest are in Appendix A with the reason.
- [ ] Guarantees written from passing tests only; `make guarantees` green.

### 12.5 Implementation notes

**Done at the close-out (no cluster needed):**

- **Metric names kept in parallel, retired.** Only exact duplicates of the standard were removed:
  - ingest-api's `http_requests_total`, `http_request_duration_seconds` and `http_requests_in_flight`. `/debug/stats`
    `http` now reads `http_server_*` (`by_status` keyed by `code`; health and metrics routes no longer counted);
  - the rule engine's `ep_rule_engine_is_leader` and `/debug/stats.is_leader`. The tests assert `assigned`, and the
    dashboard panel plots `ep_rule_engine_assigned_partitions`.
- **Dashboards and scripts in the same change:**
  - 36 queries in 16 Stage 1-2 dashboards: metric renamed, `status` → `code`, edited as text so the diff is only the
    queries;
  - the B10 hook and the K12 run script.
- **Kept, with the reason in [observability.md](../design/observability.md):**
  - the Stage 0 dashboards, because the lab still emits the old names;
  - the domain metrics (`ep_kafka_messages_acked_total` is the audit's evidence);
  - the outbox relay's leader gauge (a real single leader);
  - the experiment write-ups as they ran.
- **Docs:**
  - [deployment.md](../design/deployment.md) gains the request / data / telemetry paths and local vs cloud;
  - the README architecture adds Envoy, the rule-engine path, sharded Postgres and how it runs;
  - `docs/README.md` indexes every Stage 7 ADR, design doc, runbook and report;
  - no ADR 0034: [autoscaling.md](../design/autoscaling.md) already records the scaler choices.
- **[ops-notes](../../notebook/ops-notes.md)** has one section per self-test question. The postmortem section waits
  for 11.2.
- **[stage-7-deferred-cloud-tests.md](../reports/stage-7-deferred-cloud-tests.md)** is the run checklist:
  - exit-criteria status;
  - the runs in order (2.1-2.8);
  - Appendix A as checkboxes, plus the GitHub items of 7a / 7b.
- **Guarantees prepared, not written:**
  - test ids renamed to `[G34.*]` (SIGTERM, consumer handover), `[G35.*]` (liveness independence) and `[G36.*]`
    (rule engine, multi-engine);
  - `make lifecycle-e2e` now writes a stamped report;
  - the claims are drafted in the checklist, section 4. They move into `docs/delivery-guarantees.md`, with
    `lifecycle-e2e` in `REQUIRED_SUITES`, only after `make test-all` passes them (the plan's rule).
  - Rollout, rollback, render guard, runbooks and Terraform tags stay report-proved: the checker accepts test ids
    only.

**Checked here:** rule-engine (22) and ingest-api (158) unit tests; tsc of both services and of `tests/rules`,
`tests/lifecycle`; oxlint; every changed dashboard parses; scripts parse.

**Not run:** none of 12.3 (`make test-all`, `make guarantees`, CI, `make k8s-up` from clean, the final
`rollout-audit`, the tag). The checklist above is the order. Both Done-when boxes stay open.

---

## Requirement coverage

| Requirement | Step(s) | Verified by |
| --- | --- | --- |
| S7-F1 images, probes, env config, graceful shutdown | 1a, 1b | image checks + scan, `tests/lifecycle`, SIGTERM under load |
| S7-F2 Helm, per-env values, one-command k3d | 3a, 3b | `helm lint/unittest`, kubeconform, `make k8s-up` + smoke |
| S7-F3 Terraform, budgets, tags, destroy, leak check | 8a, 8b | `validate`, `tflint`, `terraform test` (mocks), script tests; real apply/destroy in Appendix A |
| S7-F4 HPA, KEDA bounded by partitions | 6a, 6b, 6c | HPA and KEDA tests, render guard, multi-engine rules tests |
| S7-F5 zero-failure rolling deploy | 9 | `rollout-audit` + audit, negative control |
| S7-F6 Envoy tuned | 5 | `tests/edge` |
| S7-F7 CI/CD with scan, schema check, smoke, rollback | 7a, 7b | gate-breaking PRs, deploy workflow, rollback drill |
| S7-F8 metrics, dashboards, traces across Kafka, logs | 2a, 2b, 2c | metrics/cardinality tests, trace e2e, dashboards no-data test |
| S7-F9 SLOs, burn-rate alerts, runbooks | 4a, 4b | `promtool` tests, routing tests, runbook check, canary |
| S7-F10 chaos suite | 10 | framework self-tests, 14 validated templates |
| S7-F11 postmortem | 11 | written postmortem, `postmortem-check` |

---

## Appendix A: Deferred cloud-only tests (run in the later cloud session)

Everything below is built and verified locally as far as possible; these runs need real cloud resources.

| Test | Why it needs the cloud | Built in |
| --- | --- | --- |
| `terraform plan` / `apply` / `destroy` of `cloud-test` and `demo` against AWS; no drift on a second plan | real provider | 8a, 8b |
| Leak check after destroy finds nothing (including CSI volumes and LBs) | real account | 8b |
| Budget alarm at $10 actually notifies; hard-cap action and Lambda stop tagged instances (rehearsal: `cap_dry_run` + `aws sns publish`, envs/account README) | real billing | 8b |
| Auto-destroy workflow destroys an expired env (`make cloud-up HOURS=1`, wait for the hourly run) | real env | 8b |
| GitHub OIDC roles: plan on a pull request, create / destroy from `cloud-env.yml`, the runner's temporary API rule opened and closed | real account + GitHub | 8b |
| `make cloud-up` estimate vs the billed cost per hour (`make cloud-cost-report` the next day) | real bills | 8b |
| Cost per session and per million events (Stage 8 preview) | real bills | 8b |
| `deploy.yml` to `cloud-test` with smoke, bake and rollback | real cluster | 7b |
| Rolling deploy under load in the cloud (S7-F5 again: real network, real DNS and LB timings): `make rollout-audit-all ENV=cloud-test EP_KUBE_CONTEXT=... EDGE_URL= PROM_URL=` | timings differ | 9 |
| HPA scale-up times with real nodes; spot node interruption via the termination handler | real nodes | 6a, 8a |
| Envoy behind the cloud edge (NodePort / LB), TLS listener | real edge | 5 |
| Chaos re-runs where cloud behaves differently: I1, I2, I3, I5, I8, I11, I13 (per the stage-order decision) | real nodes, disks, network | 10 |

## Appendix B: Knobs the I1-I14 experiments will need (built in this plan)

| Exp. | Needs | Where |
| --- | --- | --- |
| I1 | pod-kill injector, audit, canary, per-component dashboards | 10, 4a, 2c |
| I2 | 3-node k3d with zone labels, PDBs, anti-affinity, node-drain/stop injectors, Strimzi rack awareness | 3a, 3b, 10 |
| I3, I4 | tc/NetworkPolicy injectors, Toxiproxy kept for compose, timeouts and breakers visible as metrics | 10, 5, 2a |
| I5 | PVC usage and trend alert (ticket), disk-fill injector, retention docs | 2c, 4b, 10 |
| I6 | cpu/io injectors, symptom SLO alerts, dashboards that point to the cause | 10, 4a, 2c |
| I7 | `BAD_MODE` images, deploy pipeline, bake check | 7b |
| I8 | CPU limit toggle in values, throttling panels, heap vs limit log line, OOM panel | 3b, 2c, 1b |
| I9, I10 | probe and preStop values, guardrails that can be disabled with an explicit `unsafe: true` value for experiments only | 3b |
| I11 | scaler settings in values, rebalance metric, downstream panels | 6b, 2a |
| I12 | `METRICS_TENANT_LABELS` flag, Prometheus series panel, watchdog + deadman, Alertmanager routing tests | 2a, 4b |
| I13 | Terraform envs, state locking, budget alarm | 8a, 8b |
| I14 | `alert-style` toggle with cause-based rules kept in a disabled group | 4b, 10 |
