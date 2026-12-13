# Deployment (Stage 7)

How EventPulse is deployed: local k3d, CI, cloud-test and demo. Started in Stage 7 step 0 with the RAM budget;
later steps add the deployment diagram (3a/3b), the rollout settings (9) and "why zero-downtime needs several
cooperating settings" (9). Plan: [docs/plans/stage-7-server-build-plan.md](../plans/stage-7-server-build-plan.md).

## RAM budget for local k3d (step 0)

### The machine

| | |
| --- | --- |
| RAM | 15.1 GB total (`free -m`: 15107 MiB); swap 16 GB, 5.5 GB of it already in use on 2026-12-05 |
| CPU | 12 threads |
| Already used outside EventPulse | about 7.5 GB: Chrome 5.6 GB, the Claude desktop app 1.7 GB, plus the IDE and the desktop |
| Available for EventPulse | about **10 GB**, measured as "available" (4.4 GB) + what the compose stack used at that moment (5.7 GB) |

k3d nodes are containers on the same kernel: every node reports the whole machine (15 GB) as allocatable, so the
Kubernetes scheduler does **not** protect the laptop. The real guard is the sum of requests and the `ResourceQuota`
per namespace (step 3a), sized from the table below.

### Measured: the compose stack under load

Run `01dbe0c4` (`make audit RATE=500 DURATION=60s`, peaks sampled every 4 s by the same logic as
`scripts/mem-sample.sh`). The per-tenant limiter answered 429 to 80% of the offered 500 req/s, so the accepted load
was about **100 events/s**: these are working sets at light load, a floor, not a ceiling. Re-measure in step 3a
(`make mem-sample` next to a load at the SLO rate) and in step 6 (scaled consumers).

| Component (compose) | Peak MiB | Limit in compose |
| --- | ---: | ---: |
| ClickHouse | 863 | 6 GiB |
| Kafka brokers ×3 | 672 / 703 / 677 | 1 GiB each (JVM default heap) |
| Schema Registry | 232 | 768 MiB |
| Prometheus | 222 | none |
| Grafana (+ renderer) | 119 + 8 | none |
| Postgres core / replica / s2 / s3 / s4 / directory | 63 / 33 / 50 / 49 / 34 / 31 | 2 GiB / 1 GiB / 384 MiB ×3 / 256 MiB |
| PgBouncer | 4 | 128 MiB |
| Redis: main, replica, 3 sentinels, cache, rl-1..4, cache-1..3 | 2 to 10 each, 73 in total | 64 MiB to 1.25 GiB |
| Exporters (kafka, node, postgres ×2, pgbouncer, redis) + Toxiproxy | 12 to 18 each, 90 in total | none |
| Step 2b/2c: OTel Collector / Tempo / Loki / Alloy (after the trace and dashboard tests) | 66 / 130 / 70 / 47 (313 in total; not in the total below) | 300 / 512 / 384 / 256 MiB |
| **Containers total** | **3 922** | |
| ingest-api | 296 | process |
| processor | 403 | process |
| sink-clickhouse (raw + agg + late in one process) | 412 | process |
| query-api | 190 | process |
| admin-api | 171 | process |
| outbox-relay | 150 | process |
| partition-maint | 88 | process |
| webhook-sim | 88 | process |
| rule-engine, notifier, tenant-migrator | not running (no `.env`), estimated 150 each | process |
| **Node processes total** | **1 798** (+ ~450 estimated) | |

### Budget for `values-local.yaml`

Local topology (decision table of the plan): core Postgres + replica, shards s2 and s3 (s4 off), directory; 3 Kafka
brokers with a 384 MiB heap; limiter ring 2 nodes, cache ring 2 nodes; one Sentinel group (primary, replica,
3 sentinels); one ClickHouse; ingest ×2, every other service ×1 (standbys off locally); sink-clickhouse split into
three Deployments (6b). Working set = measured peak, or an estimate where a component does not exist yet.

| Group | Working set (MiB) | Requests (MiB) | Limits (MiB) |
| --- | ---: | ---: | ---: |
| k3s server + 2 agents | ~1 000 | n/a | n/a |
| Kafka ×3 (384 MiB heap) + Strimzi operator + entity operator (topic operator only) + Schema Registry + exporter | ~2 450 | 2 336 | 3 520 |
| Postgres (core, replica, s2, s3, directory) + PgBouncer ×2 + exporters | ~260 | 704 | 1 632 |
| Redis (6 data nodes, 3 sentinels) + exporter | ~75 | 512 | 928 |
| ClickHouse | ~865 | 1 024 | 1 536 |
| Apps (ingest ×2, processor, sink raw/agg/late, query, admin, relay, partition-maint, rule-engine, notifier, tenant-migrator, webhook-sim, canary, Envoy ×2) | ~2 860 | 2 624 | 5 120 |
| Observability (Prometheus, Grafana, Alertmanager, operator, kube-state-metrics, node-exporter ×3, OTel Collector, Tempo, Loki, Alloy ×3) | ~1 290 | 1 472 | 2 944 |
| **Total** | **~8 800** | **8 672** | 15 680 (limits overcommit: not every pod peaks at once) |

**Verdict: it fits, but only just.** About 8.8 GB of working set against about 10 GB available leaves about 1.2 GB
of headroom, and only when:

1. **compose and k3d never run at the same time.** `make k8s-up` (3b) refuses to start while `ep-*` compose
   containers are running, and `make up` refuses while the k3d cluster runs (override: `FORCE=1`).
2. Requests, not limits, are what is sized against the machine: the sum of requests (8.7 GB) must stay under
   ~9.5 GB; each namespace's `ResourceQuota` holds its share of the requests column.

If the measured total in step 3a does not fit, cut in this order (each is a values switch, no template changes):

| Order | Switch | Saves |
| --- | --- | --- |
| 1 | Kafka heap 384 → 256 MiB | ~0.4 GB |
| 2 | `observability.logs.enabled=false` (Loki + Alloy) when not working on logs | ~0.35 GB |
| 3 | `observability.tracing.enabled=false` (Tempo + Collector) when not working on traces | ~0.25 GB |
| 4 | ingest-api ×1 (HPA tests in 6a turn it back on) | ~0.3 GB |
| 5 | Close Chrome tabs during load tests | up to 5 GB |

The plan's earlier fallback, "`ep-data` `external: true` for ClickHouse and the Postgres shards", saves no memory on
this one machine (they would still run, in compose). It stays useful for a second machine or a VM, not as a RAM
saving.

## Host ports (step 0)

Checked free on 2026-12-05 with the compose stack running. The k3d cluster maps its own ports so it never collides
with compose (even though both are not meant to run together).

| Port | Use | Where |
| --- | --- | --- |
| 8080 | Envoy HTTP in compose | step 5 |
| 9901 | Envoy admin (compose, localhost only) | step 5 |
| 4317 / 4318 | OTel Collector gRPC / HTTP (compose) | step 2b |
| 3200 | Tempo (compose) | step 2b |
| 3100 | Loki (compose) | step 2c |
| 9093 | Alertmanager (compose) | step 4b |
| 8140 / 8141 | canary / deadman (process mode; 8120 / 8121 are the Stage 9 realtime gateways) | step 4a |
| 5005 | k3d registry `k3d-ep-registry.localhost:5005` | step 3a |
| 6550 | k3d Kubernetes API (instead of a random port, so the kubeconfig is stable) | step 3a |
| 18080 | k3d → Envoy NodePort (the cluster's edge) | steps 3a, 5 |
| 13000 | k3d → Grafana (compose Grafana keeps :3000) | step 3a |
| 19090 | k3d → Prometheus (compose Prometheus keeps :9090) | step 3a |
| 19093 | k3d → Alertmanager | step 3a |

## The system on Kubernetes (steps 3a, 3b)

One command (`make k8s-up`) builds the whole system on the local k3d cluster; `make k8s-down` removes it. The same
charts serve every environment; environments differ only in `deploy/helm/environments/<env>/` (values).

```
                      k3d cluster "eventpulse" (1 server z1 + 2 agents z2, z3), registry k3d-ep-registry.localhost:5005
 ┌─ ep-system ───────────────┐ ┌─ ep-observability ──────────────────────────────────────────────────────────────┐
 │ Strimzi operator, KEDA    │ │ Prometheus (+ Operator, kube-state-metrics, node-exporter x3), Alertmanager,       │
 └───────────────────────────┘ │ Grafana (Stage 7 dashboards from ConfigMaps), OTel Collector, Tempo, Loki, Alloy   │
                               └────────────────────────────────────────────────────────────────────────────────────┘
 ┌─ ep-data ───────────────────────────────────────────────────────────────────────────────────────────────────────┐
 │ Kafka x3 (Strimzi, KRaft, rack = zone) + 13 KafkaTopics + kafka-exporter   Schema Registry                          │
 │ postgres + postgres-replica (core pair, Stage 6 entrypoint)   pg-directory   pg-shard-2..4   PgBouncer x2          │
 │ redis + redis-replica + 3 Sentinels ("ep-main")   redis-rl-1..2 (limiter ring)   redis-cache-1..2 (cache ring)      │
 │ ClickHouse                                                                                                          │
 └─────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
 ┌─ ep-app (default deny; each service allows its own traffic) ───────────────────────────────────────────────────┐
 │ setup Jobs (hooks): migrate-core, migrate-shards, migrate-directory, ch-migrate, register-schemas, seed-tenants,   │
 │                      bootstrap-directory                                                                           │
 │ ingest-api x2, query-api, admin-api, outbox-relay, sink-clickhouse, processor, rule-engine, notifier,              │
 │ partition-maint, tenant-migrator, webhook-sim (local / ci)          Envoy (step 5), canary (step 4a)               │
 └─────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

| Command | What |
| --- | --- |
| `make k8s-up` | tools, cluster, images (cached), push to the k3d registry, namespaces, secrets, `helmfile apply`, smoke |
| `make k8s-validate` | no cluster: helm lint + unittest, every environment through kubeconform (CRD schemas), trivy config, no secrets |
| `make k8s-status` | releases, pods not ready, restarts, lag, memory per namespace |
| `make k8s-smoke` | tenant + key via admin-api, one event, raw + 1-minute aggregate within 5 s, consumer groups, no restarts |
| `make k8s-data-health` | topics / partitions / RF, replica streaming, Sentinel, ClickHouse; `RESILIENCE=1` kills a broker and the PG replica |
| `make k8s-pg-failover`, `make k8s-pg-failover-drill` | the Stage 6 failover on Kubernetes (runbook: failover.md) |
| `make k8s-diff` | what `helmfile apply` would change |
| `make k8s-down` | delete the cluster, its volumes and the registry |

**Releases, in order** (`deploy/helmfile.yaml.gotmpl`, each waits for the previous): `ep-cluster` (namespaces,
LimitRanges, ResourceQuotas, ep-app default deny) -> `strimzi`, `keda`, `kube-prometheus-stack` -> `otel-collector`,
`tempo`, `loki`, `alloy`, `ep-observability` -> `ep-data` -> `ep-jobs` (pre-install / pre-upgrade hooks: the setup
steps of `make up`, in its order) -> one release per service.

**Values per environment** (`deploy/helm/environments/`): `<env>/env.yaml.gotmpl` (image registry and tag, storage
class, ring sizes, tracing / logs switches, settings for every service), `_shared/*.yaml.gotmpl` (what every
environment derives from those: in-cluster addresses, the ring seed), `<env>/<release>.yaml` (overrides).

| | local | ci | cloud-test | demo |
| --- | --- | --- | --- | --- |
| registry | k3d (:5005) | k3d or CI registry | CI registry (GHCR) | CI registry |
| ingest-api / other APIs | 2 / 1 | 1 / 1 | 3 / 3 (admin 2) | 1 / 1 |
| relay, partition-maint, tenant-migrator | 1 | 1 | 2 (leader + standby) | 1 |
| topology spread | ScheduleAnyway | ScheduleAnyway | DoNotSchedule, spot for stateless, on-demand for data | on-demand for data |
| Tempo / Loki / Alloy | on | off | on | Tempo only |
| per-tenant metric labels | on | on | off (`HOT_RATE_SOURCE=redis`) | off |
| webhook-sim, tenant seed | on | on | off | off |
| storage class | local-path | local-path | ebs-gp3 (Terraform, 8a) | ebs-gp3 |

**Secrets**: created by `scripts/k8s/secrets.sh` once per cluster (random), referenced by name only; nothing secret is
in the repo or in values (checked by `make k8s-validate`). Cloud: the same names from SSM (8a).

**Images**: the services pull `k3d-ep-registry.localhost:5005/eventpulse/<name>:sha-<git sha>[-dirty]`
(`EP_IMAGE_TAG`). The data plane's upstream images that compose already pulled are copied into the nodes once
(`deploy/k3d/seed-images.txt`, `k3d image import`), and the kubelet pulls in parallel: a first install over a laptop's
Wi-Fi otherwise spends most of its time downloading the same images three times, one at a time.

## Request, data and telemetry paths (close-out)

The namespace picture above says where things run. This one says what talks to what. It is the same in every
environment; only the edge's address and the node pools differ (next section).

```
 client ──HTTP──> Envoy (ep-app, x2: timeouts, retries on idempotent routes, outlier ejection, circuit breakers; ADR 0031)
                   ├─ POST /v1/events ─> ingest-api (HPA CPU 2..4) ──acks=all──> Kafka events.raw (Strimzi x3, rack = zone)
                   ├─ GET /v1/events, /v1/aggregates, /v1/freshness ─> query-api (HPA CPU) ─> ClickHouse (Path A views, agg_*)
                   ├─ /v1/admin ──────> admin-api ─> pg-directory + shard Postgres ─outbox─> outbox-relay ─> config.changed
                   └─ anything else ─> 404 at the edge (/metrics, /debug, /healthz stay inside the cluster)

 events.raw ─┬─> sink-clickhouse-raw (KEDA lag) ─────────────> ClickHouse events_raw
             └─> processor (KEDA lag, checkpoints in Postgres) ─> aggregates.out ─┬─> sink-clickhouse-agg / -late ─> agg_*
                                                                                    └─> rule-engine (KEDA lag, partition-parallel)
                                                                                         └─> actions.pending ─> notifier (KEDA lag) ─> webhooks

 every pod ──/metrics──> Prometheus (ServiceMonitors) ──rules──> SLO recordings, burn-rate alerts ─> Alertmanager ─> pager / tickets / deadman
           ──OTLP─────> OTel Collector ─> Tempo (traces across Kafka via headers)
           ──stdout───> Alloy ─> Loki (JSON logs, trace_id)                  Grafana reads all three; deploy annotations
 canary (ep-app) ──> an event every 5 s end to end; ep_canary_lost_total pages AcknowledgedEventLost
```

## Local vs cloud (close-out)

| | local (k3d, `make k8s-up`) | cloud-test (AWS, `make cloud-up`, ADR 0033) |
| --- | --- | --- |
| control plane | k3d server container (zone z1) | k3s server on one on-demand `t3a.medium` |
| workers | 2 k3d agent containers (zones z2, z3) | spot agents (stateless pods, tainted) + on-demand agents (`ep-data`, observability) across zones |
| edge | Envoy on host port 18080 (k3d load balancer) | Envoy NodePort 30080 on the nodes' public addresses, open to `edge_cidrs` only; no load balancer |
| images | k3d registry `:5005`, tag `sha-<git sha>[-dirty]` | GHCR `sha-<git sha>` (CI, step 7a) |
| storage | local-path | EBS gp3, encrypted, tagged |
| secrets | `scripts/k8s/secrets.sh` (random, per cluster) | the same names from SSM Parameter Store |
| scaling ranges | small (ingest 2..4) | larger (ingest 3..12); topology spread `DoNotSchedule` |
| node loss | `docker stop` of an agent (chaos I4) | spot interruption: the termination handler drains on the 2-minute notice |
| cost guard | none needed | AWS Budgets with actions, expiry tag, `make cloud-leak-check` (step 8b) |

Charts and application code are identical; only `deploy/helm/environments/<env>/` and `deploy/terraform/envs/<env>/`
differ.

## RAM measured on k3d (step 3a)

2026-12-06, the whole system running (`make k8s-up`, smoke passed, idle pipeline), working sets from `kubectl top`:

| Group | Pods | Working set (MiB) | Budget estimate (MiB) | Requests (MiB) |
| --- | ---: | ---: | ---: | ---: |
| ep-data: Kafka x3 (384 MiB heap) 654-680 each, entity operator 194, Schema Registry 375, kafka-exporter; Postgres x6 ~60 each, PgBouncer x2, Redis x6 + 3 Sentinels, ClickHouse 744 | 24 | 3 796 | ~3 650 | 4 656 |
| ep-observability: Prometheus, Alertmanager, Grafana, operator, kube-state-metrics, node-exporter x3, Collector, Tempo, Loki, Alloy | 12 | 2 095 | ~1 290 | 1 456 |
| ep-app: ingest x2 ~121 each, query 121, sink 104, admin 97, processor 93, rule-engine 88, notifier 85, tenant-migrator 70, partition-maint 64, relay 64, webhook-sim 43 | 12 | 1 072 | ~2 860 (with Envoy, canary, the split sink) | 1 856 |
| ep-system: Strimzi operator, KEDA x3 | 4 | 446 | (in Kafka's row) | 400 |
| k3s itself (server + 2 agents), CoreDNS, local-path, metrics-server | | ~1 600 (node containers 9.1 GiB in all, minus the pods) | ~1 000 | |
| **Total** | 52 | **~9 100** (`docker stats` of the 3 node containers) | ~8 800 | **8 368** |

Host: 2.9 GB still available (`free`) with the browser and editor open. **It fits, at the budget's edge**: the services
use less than estimated (an idle pipeline: they grow under load, step 9 re-measures), observability more (Prometheus
with every ServiceMonitor, Grafana and its sidecars). The cuts of the budget table still apply in that order if load
tests need room; the quotas (requests 4/6/3/1 GiB per namespace) hold with ~10% to spare.

## Why zero-downtime needs several cooperating settings (step 9)

A rolling deploy under load loses requests unless every link below holds. Each one alone looks sufficient, and none
is. `make rollout-config-check` (also step 5 of `make k8s-validate`, so CI) checks rules R1 to R8 on every rendered
environment. `make rollout-audit` proves them under load:
[docs/reports/stage-7-rolling-deploy.md](../reports/stage-7-rolling-deploy.md).

| # | Setting | What breaks without it | Where |
| --- | --- | --- | --- |
| R1 | `maxSurge: 1, maxUnavailable: 0` | the old pod goes before the new one is ready: less capacity, 503s at the edge | ep-service `_defaults.tpl` |
| R4 | readiness = producer connected / consumer joined (`/readyz`) | a new pod gets requests it cannot serve (503 burst on new pods) | `packages/lifecycle`, step 1b |
| R2 | `preStop.sleep` 8 s ≥ DNS TTL 5 s + 1 s propagation + 1 s margin | Envoy still sends requests to a pod that has started closing: refused connections, resets | ep-service, Envoy `respect_dns_ttl` |
| (1b) | on SIGTERM: `/readyz` 503 at once, `Connection: close` on every response, idle connections closed after 250 ms | keep-alive connections stay pinned to the dying pod until it exits: resets | `packages/lifecycle/src/http.ts` |
| R3 | `terminationGracePeriodSeconds` 40 > preStop 8 + shutdown deadline 25 | SIGKILL while requests are in flight or a consumer is committing | ep-service guardrail (template `fail`) |
| R6 | Envoy upstream `idle_timeout` 60 s < Node `keepAliveTimeout` 65 s | Envoy reuses a connection Node just closed: a reset on an idle connection | envoy values |
| R7 | ingest retries only `connect-failure, refused-stream, reset-before-request` | without them, a draining pod's refused connection is a failure; with `5xx`/`reset`, a POST the app may have processed is sent twice | envoy values |
| R5 | PDB `maxUnavailable: 1` | a node drain during the rollout takes several pods at once | ep-service |
| R8 | quota ≥ every app Deployment at its minimum + one surge pod each | the surge pod stays Pending: the rollout stalls, or HPA scale-up competes with it | ep-cluster quota |
| - | Envoy: preStop 8 s, then `--drain-time-s 15 --drain-strategy gradual`, grace 30 s | rolling Envoy itself drops the connections it holds | envoy chart |
| - | consumers: final commit before leaving the group; the processor checkpoints on revoke | a rolled consumer's uncommitted batch is re-read: duplicates (bounded, never loss) | sink, processor (S3/S4) |
| - | migrations are `pre-upgrade` hooks of ep-jobs, expand-only within a release | new code against an old schema, or the old pods against a contracted one | ep-jobs, migration 0022 (no-op drill) |

Consumers keep librdkafka's default (eager) assignment. Moving to `cooperative-sticky` would cut the pause and the
re-reads of a rebalance. But the sink, processor and notifier rebalance callbacks assign and unassign whole
assignments (lanes, checkpoint restore, fencing), so it means incremental assign / unassign in each of them. It is
a fix to make only if the rollout audit measures duplicates above the bound; until then the audit records the
rebalances and duplicates of every run.
