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
| 8120 | canary / deadman (process mode) | step 4a |
| 5005 | k3d registry `k3d-ep-registry.localhost:5005` | step 3a |
| 6550 | k3d Kubernetes API (instead of a random port, so the kubeconfig is stable) | step 3a |
| 18080 | k3d → Envoy NodePort (the cluster's edge) | steps 3a, 5 |
| 13000 | k3d → Grafana (compose Grafana keeps :3000) | step 3a |
| 19090 | k3d → Prometheus (compose Prometheus keeps :9090) | step 3a |
| 19093 | k3d → Alertmanager | step 3a |
