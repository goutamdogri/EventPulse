# ADR 0028: Stateful systems on Kubernetes

- **Status:** Accepted for Stage 7.
- **Date:** 2026-12-06
- **Author:** Goutam Dogri
- **Stage:** 7, step 3a (S7-F2)
- **Affects:** the `ep-data` chart (`deploy/helm/ep-data`), the local RAM budget
  ([deployment](../design/deployment.md)), the failover runbook (`scripts/k8s/pg-failover.sh`), the cloud values (8a)

## Context

EventPulse depends on six stateful systems: Kafka (3 brokers, KRaft), the Schema Registry, a Postgres fleet (the core
pair with a streaming replica, three tenant shards, the shard directory) behind PgBouncer, Redis (a Sentinel group and
two client-side rings) and ClickHouse. Stages 0-6 ran them in compose. Stage 7 deploys the whole system with one
command to a local k3d cluster and later to a short-lived cloud cluster, and the PRD asks for the choice of where each
stateful system runs to be written down: in the cluster (operator or plain StatefulSet) or outside it.

The question is not only "can it run in Kubernetes" but what Kubernetes does and does not do for each system. A
StatefulSet gives a pod a stable name and its own volume that follows it; it does **not** know which Postgres is the
primary, does not promote a standby, and does not stop a returning old primary from accepting writes.

## Decision

| System | How | Storage | What Kubernetes does | What it does not do (and who does) |
| --- | --- | --- | --- | --- |
| Kafka | **Strimzi operator** 1.3.1: `Kafka` + one `KafkaNodePool` of 3 combined controller+broker nodes (KRaft), rack-aware by zone; every topic a `KafkaTopic` CR (replaces compose's kafka-init) | JBOD, one PVC per broker | restarts a broker on its own PVC; Strimzi rolls brokers one at a time, keeping ISR, and reconciles topics | partition reassignment on scale-out (Cruise Control, not installed); unclean leader election stays off |
| Schema Registry | Deployment, 1 replica | none (state is the `_schemas` topic) | restarts it | nothing to do: it rebuilds from Kafka |
| Postgres core pair | **two single-pod StatefulSets** `postgres` and `postgres-replica`, started by the Stage 6 node entrypoint | one PVC each | restarts a node on its own volume (a standby resumes streaming from its slot) | **failover**: the role comes from the directory marker (`core_primary`); `scripts/k8s/pg-failover.sh` promotes, fences, rewinds (the Stage 6 procedure through `kubectl exec`); a returning old primary starts FENCED (alive, not ready) |
| Postgres shards s2-s4, directory | one single-pod StatefulSet each | one PVC each | restarts on the same volume | replication (none locally, as in compose) |
| PgBouncer | Deployment x2, the Stage 6 template unchanged; which node is the core primary comes from a ConfigMap the failover rewrites | none | spreads and restarts them | repointing after a failover (the script: ConfigMap + RELOAD in every pod) |
| Redis "ep-main" | StatefulSets `redis` + `redis-replica`, 3 Sentinels (StatefulSet with small PVCs for their rewritten config) | none for the data (cache-like by design, Stage 5); Sentinel state on a PVC | restarts nodes | failover: **Sentinel** (quorum 2), not Kubernetes; nodes announce `<name>.<namespace>.svc` so clients in any namespace can follow it |
| Redis rings | one single-pod StatefulSet per ring node (`redis-rl-N`, `redis-cache-N`), node counts from the environment | none (limiter buckets and cache: losing a node costs a reshard window, Stage 6 step 5a) | restarts a node | resharding: the ring membership in the directory (`shard-migrator ring add / drain`) |
| ClickHouse | StatefulSet, 1 replica, the compose config files | one PVC | restarts on its volume | replication (one node, as in Stage 4: ADR 0027) |

**Why an operator for Kafka and StatefulSets for the rest.** Kafka on Kubernetes needs the most care at upgrades
(broker-by-broker rolls that wait for ISR, KRaft quorum, listener and certificate wiring); Strimzi does exactly that
and adds the topic operator, so topics become reviewed YAML. For Postgres an operator (CloudNativePG, Zalando) would
bring its own failover, replacing the Stage 6 procedure that the earlier stages measured and documented; keeping the
procedure, its marker and its fencing, only ported to `kubectl exec`, keeps one design and one runbook. Redis already
fails over through Sentinel, so a plain StatefulSet is enough.

**Names as in compose.** Every Service has its compose name (`postgres`, `pg-directory`, `pgbouncer`, `redis`, ...),
so the Stage 6 files (`pgbouncer.ini`, `node-entrypoint.sh`, the failover logic) are reused unchanged (the chart
links them from `infra/compose`). Clients outside the namespace use `<name>.ep-data.svc`.

**External mode.** Every system has `external: { enabled, host, port }`. When enabled the chart renders no workload but
a Service of the same name: `ExternalName` for a DNS name, or a selector-less Service plus an EndpointSlice for an IP.
Application values never change: the cloud can move Postgres to a managed service (RDS) or ClickHouse to its own
machines by values alone.

**Storage.** `local-path` (k3s) locally: a PVC is bound to one node, so a pod moves only with its node (fine on a
laptop, and why every system tolerates its pod restarting in place). The cloud values use the EBS CSI class from
Terraform (8a), zonal volumes: a pod can move to another node of the same zone.

**Disruptions.** Strimzi manages Kafka's PodDisruptionBudget. The core pair has one PDB over both nodes
(`maxUnavailable: 1`: a drain never takes both); Sentinels `minAvailable: 2` (quorum); PgBouncer `maxUnavailable: 1`.
Single-pod systems have **no** PDB: `minAvailable: 1` on one pod would block every node drain forever. Draining a
node that holds the core primary is a planned failover first (the runbook), then the drain.

## Measured (local k3d, step 3a)

The whole system running on the laptop's k3d cluster (2026-12-06; details in
[deployment.md](../design/deployment.md#ram-measured-on-k3d-step-3a)):

- the data plane is 3.8 GB of the 9.1 GB total: Kafka is the largest part (3 brokers at 654-680 MiB with a 384 MiB
  heap, plus the entity operator and the Schema Registry, about 2.6 GB), then ClickHouse (744 MiB); the six Postgres
  instances, PgBouncer and the nine Redis processes together are about 0.5 GB;
- `make k8s-data-health RESILIENCE=1`: a deleted broker came back on its own PVC with every partition in sync, and the
  deleted Postgres replica resumed streaming from its own volume, no new base backup;
- the failover drill on Kubernetes (`make k8s-pg-failover-drill`): 3.6 s and 4.3 s of write outage for the two
  promotions (stop 1.3-1.9 s, PgBouncer repoint 1.3 s), clients held by PgBouncer, not failed.
- The drill found one bug the compose drill had not: a pg_rewind right after a promotion copied the source's control
  file before its first checkpoint on the new timeline, and the rewound standby refused to start. Both failover
  scripts now run `CHECKPOINT` on the new primary after the promotion and on the source before every rewind.

## Consequences

- One command builds the data plane from nothing; `make k8s-data-health` checks it (topics with their partitions and
  RF 3, replica streaming, Sentinel agreement, ClickHouse) and, with `RESILIENCE=1`, kills a broker and the Postgres
  replica and checks both return with their data.
- Postgres failover is still a human (or a script) decision, as in Stage 6: Kubernetes restarting a pod is not a
  failover. A managed Postgres in the cloud would take that over (external mode).
- The rings and the core pair keep compose's topology, so the Stage 5-6 suites' assumptions hold in the cluster.

## Alternatives considered

- **Everything external** (compose or managed services, only the apps in the cluster): no RAM saving on one laptop
  (the systems still run), and the cluster would not exercise volumes, PDBs and drains, which Stage 7 must test.
- **A Postgres operator (CloudNativePG).** Better automation (automatic failover, backups to object storage); rejected
  for Stage 7 to keep the measured Stage 6 procedure. The natural next step for production, behind external mode or
  as a chart swap.
- **Bitnami charts for Kafka / Postgres / Redis.** Each brings its own topology and conventions; the Stage 6 configs
  could not be reused, and the image licensing changed in 2025.
