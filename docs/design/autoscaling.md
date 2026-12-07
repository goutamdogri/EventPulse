# Autoscaling (Stage 7, steps 6a-6c, S7-F4)

What scales on what, the numbers and why, and when autoscaling helps or hurts. Measurements:
`docs/generated/autoscaling.json` (k3d, `make autoscaling-int`) and `docs/generated/autoscaling-io-bound.json`
(compose, `make autoscaling-io-bound`). Every number is from one laptop: k6, the cluster and the data plane share one
CPU. The cloud run (Appendix A of the Stage 7 plan) measures them again.

## What scales on what

| Workload | Scaler | Signal | Min / max (local) | Why this signal |
| --- | --- | --- | --- | --- |
| ingest-api | HPA | CPU, % of the request | 2 / 4 (cloud 3 / 12) | Node is CPU bound on ingest (JSON, Avro, auth, limiter); the request rate follows CPU closely |
| query-api | HPA | CPU | 1 / 3 (cloud 2 / 6) | reads are CPU (decoding ClickHouse results, cursors); bursty: the slow scale-down keeps it from flapping |
| envoy | HPA | CPU | 2 / 4 | proxying is CPU; two replicas for availability |
| admin-api | none | - | 1 local, 2 cloud | low traffic; fixed |
| sink-clickhouse-raw / -agg / -late | KEDA | the role's consumer-group lag | 1 / partitions | consumers fall behind on lag, not CPU (a sink waits on ClickHouse inserts) |
| processor | KEDA | lag of group `processor` on events.raw | 1 / 6 | same; a new replica restores partitions from checkpoints first |
| notifier | KEDA | lag of group `notifier` on actions.pending | 1 / 6 | webhook calls are I/O; lag is what users feel (delivery SLO). Retry-tier consumers live in the same process and scale with it |
| rule-engine | KEDA | lag of group `rule-engine` on aggregates.out | 1 / 6 | partition-parallel since 6c ([ADR 0032](../adr/0032-partition-parallel-rule-engine.md)) |
| outbox-relay, partition-maint, tenant-migrator | none | - | fixed | singletons (leader lock): more replicas add standbys, not throughput |

Every chart value lives in `deploy/helm/<service>/values.yaml` (`autoscaling.hpa` / `autoscaling.keda`), the
defaults in the `ep-service` library (`_defaults.tpl`); per environment in `deploy/helm/environments/<env>/`.

## HPA (step 6a)

- **Target: utilization of the CPU request** (no CPU limit, ADR 0029). The request is what the scheduler reserves; the
  target says how much of it a pod may use on average before the HPA adds one. Because there is no limit, a pod can
  use more than its request, so a target above 100% is possible; we keep it below the CPU where latency degrades.
- **Measured target (ingest-api):** request **500m**, target **90%** (450m, ~330 events/s a pod). One pod, rate
  stepped up (`make autoscaling-calibrate`): idle 16m, ~1.3m per event/s, p99 under 50 ms up to 600/s (805m) and
  438 ms at 800/s (902m): one Node event loop saturates near 850m. 450m is about half of that, so a pod absorbs ~2x
  while the HPA reacts; idle is 3% of the request, so it scales back down. The first values (100m, 60%) put the
  target at ~40 events/s: the HPA sat at its maximum for good (idle pods use 14-94m). query-api: idle ~30m on a 50m
  request sat at its 70% target, so its request is 100m (not calibrated under query load).
- **Behavior** (every HPA, ep-service default and the Envoy chart):
  - up: no stabilization; per 15 s at most +100% or +4 pods, whichever is more (`selectPolicy: Max`). A load step is
    answered within one or two HPA syncs (15 s each) plus pod start-up.
  - down: a 300 s stabilization window (the highest recommendation of the last 5 minutes wins), then at most one pod
    per 60 s (`selectPolicy: Min`). A dip in load does not remove capacity it will need again a minute later.
- **New pods take traffic only when ready:** ingest's readiness waits for the Kafka producer (step 1b), and Envoy
  sends only to ready endpoints (STRICT_DNS on the headless Service, active `/readyz` checks). Existing keep-alive
  connections move to new pods through Envoy's `max_connection_duration` (600 s) and, sooner, the per-request
  balancing over upstream connections Envoy already holds.
- **Scale-down without failed requests:** a removed pod turns Terminating, DNS stops listing it, its preStop sleep
  (8 s) keeps it serving meanwhile, then SIGTERM drains it (step 1b). Envoy needs `ignore_health_on_host_removal`:
  by default it keeps a host that left DNS while the host still passes the active health check, and `/readyz`
  answers 200 during the preStop sleep, so Envoy sent requests until the listener closed (first run: 23 x 503).
- **Scale-up without failed requests:** Envoy's least-request balancing sends a host that just joined (0 requests in
  flight) nearly every new request; a cold ingest pod got ~450/s four seconds after turning ready and 34 requests hit
  the 2 s timeout (504). Envoy's slow start (30 s window) ramps a new host's share instead.
- **Envoy itself** exits on SIGTERM without draining its downstream connections (its drain needs an admin POST, and
  the distroless image has no client for a preStop hook): a request in flight on a connection to an Envoy pod being
  removed fails. Seen once (1 network error in ~10 000 requests) and not in the next run; a known limitation.

### Known limitation: CPU does not see an I/O-bound slowdown (for experiment I11)

At a fixed 50 events/s through one ingest-api, adding 30 ms to every reply of its idempotency Redis (Toxiproxy;
there is no Kafka proxy, the brokers advertise their own addresses, so Redis stands in for the I/O dependency):

| | CPU per pod | % of the 100m request | p50 | p99 |
| --- | --- | --- | --- | --- |
| baseline | 80m | 80% | 8.0 ms | 71 ms |
| +30 ms on Redis | 76m | 76% | 69.3 ms | 127.6 ms |

p50 went up 8.6x, p99 1.8x, and the HPA's metric went *down* 5%: a CPU-based HPA does not add a pod while latency
climbs (and adding one would not help: the time is spent waiting on Redis). An I/O-bound slowdown needs a latency or
concurrency signal (in-flight requests per pod, the latency SLO's burn rate) or a fix at the dependency. Recorded
here; the experiment itself is I11.

## KEDA on Kafka lag (step 6b)

- **ScaledObject per consumer** (ep-service template; sink-clickhouse: one per role: `raw`, `agg`, `late`, each its
  own Deployment from one image with `SINK_ROLES`, each its own consumer group).
- **maxReplicaCount = the topic's partitions** (`kafka.topics.<topic>.partitions`, passed by helmfile from the same
  numbers ep-data creates the topics with). A value above fails `helm template`: "maxReplicaCount 12 exceeds the 6
  partitions of events.raw". A consumer beyond the partitions gets none and sits idle.
- **lagThreshold** = the lag one pod clears in about 20 s, the time new pods take to arrive (KEDA's 15 s poll + pod
  start): a backlog one pod clears faster is gone before extra pods would help. Measured on k3d (`make
  autoscaling-keda`, 2026-12-07, per-pod record counters read every 2 s): sink-clickhouse-raw 4 460 events/s a pod
  -> **90 000**; processor 3 740 -> **75 000**. The first values (6 000) were ~1.5 s of one pod: the 27 000-event
  test backlog was drained by the single pod before KEDA's first poll. agg, late, notifier and rule-engine keep
  their starting values (not measured; their lag is a small share of events.raw's). KEDA wants
  `ceil(lag / lagThreshold)` replicas; `limitToPartitionsWithLag: true` caps it at the partitions that have lag
  (with `allowIdleConsumers: false`), so a burst on two partitions never starts six pods.
- **pollingInterval 15 s, cooldownPeriod 300 s** (cooldown matters only for scaling to zero, which we never do:
  `minReplicaCount: 1`). Scale-down goes through the HPA behavior KEDA writes (`advanced.horizontalPodAutoscalerConfig`):
  300 s stabilization, one pod per minute. Scale-up: no stabilization, +100% / +4 pods per 15 s.
- **Field names verified against KEDA 2.21.1** (the installed version): `lagThreshold`, `activationLagThreshold`,
  `offsetResetPolicy`, `allowIdleConsumers`, `limitToPartitionsWithLag` (the ScaledObjects are Ready and their
  scalers active in the cluster).
- **Authentication:** none locally. A `TriggerAuthentication` (SASL / TLS from the Kafka Secret) is referenced with
  `autoscaling.keda.authenticationRef` when the cloud values turn broker auth on (step 8a).
- **Pausing:** `autoscaling.keda.pausedReplicas` (or `kubectl annotate scaledobject <name>
  autoscaling.keda.sh/paused-replicas=N`) parks a consumer at N replicas: the lag test, a drain, an incident.

### Rebalances

Every scale event of a consumer is a rebalance of its group. Our consumers use the eager round-robin assignor (the
plan expected cooperative-sticky from step 1b; it was not switched there, and switching every consumer's rebalance
callbacks is a change of its own): every member pauses while partitions move. That is the cost the slow scale-down
and the 300 s window keep rare. `ep_consumer_rebalances_total` is on the Autoscaling dashboard next to the replica
changes.

### Downstream protection: concurrency at maxReplicaCount

| Consumer | Per pod | At maxReplicaCount (6) | Bound downstream |
| --- | --- | --- | --- |
| sink-clickhouse-raw / -agg / -late | one buffered INSERT per assigned partition (`CONSUMER_PARTITIONS_CONCURRENTLY` 6, batches of up to 10 000 rows or 1 s) | still at most 6 inserts in flight per role: a partition has one owner, so more pods spread the same 6 partitions | 18 concurrent inserts over the three roles; ClickHouse's concurrency limits are the server defaults (not set here) |
| processor | checkpoint pool max 4 | 24 client connections | PgBouncer transaction pool: `default_pool_size` 20 server connections per database/user; clients beyond wait in PgBouncer |
| rule-engine | pool max 4 per database (the core pool and each shard pool of the shard router) | 24 per database | the same PgBouncer pools |
| notifier | pool max 16; 3 partitions processed concurrently (`NOTIFIER_PARTITIONS_CONCURRENTLY`); per-endpoint bulkheads and the per-tenant action concurrency (Redis, global) | 96 client connections; webhook calls bounded by the per-tenant cap, not by the pod count | PgBouncer pool 20; the endpoints' own limits |

Inserts into ClickHouse do not grow with replicas (one owner per partition). Postgres connections do, and PgBouncer
absorbs them: `max_client_conn` 2000 accepts them, 20 server connections per pool serve them, the rest wait. What
grows at the maximum is wait time, visible as `pgbouncer_pools_client_waiting_connections` (Data plane dashboard).

### The processor's state on scale-out

A new processor replica restores each assigned partition from its latest checkpoint (Stage 4) and replays what came
after it before it is ready. That restore time is the floor of a useful scale-up: measured below. Scaling out a
processor whose lag comes from a burst of a few seconds costs more (restore + rebalance) than it gains.

## The rule engine (step 6c)

[ADR 0032](../adr/0032-partition-parallel-rule-engine.md): aggregates.out partitioned by tenant, every engine a group
member owning partitions, writes fenced per partition. KEDA scales it like any consumer; its lag is small in records
(aggregates, not events), so its threshold is low.

**Watermark punctuation.** Before 6c one engine took the minimum watermark over every busy partition, so the busy
tenants moved time forward for everyone. After 6c a partition carries only its own tenants' records, and a window
closes only on a later record of its partition: an engine whose partitions hold only quiet tenants never closed
their windows (6 engines on k3d: the smoke alert never fired; with 5 it took 103 s because one engine also owned a
busy partition). The processor now sends a watermark-only record (`kind: watermark`) to every partition when its
published watermark advances (`AGG_PUNCTUATION_MS`, 1 s): the engine moves that partition's watermark, the agg sink
skips it. The alert then arrived in 32 s with 6 engines.

Hot (salted) tenants: their K partials per window all go to the tenant's one partition. A partial is one record per
window per source partition per version (early updates are throttled to one per second per window), so even K = 16
adds tens of records per second per hot tenant, nothing an engine notices.

## Memory and quota at the maximum

- **The processor catching up** is its memory peak, and it was a crash loop at first: every restart in a
  240 000-event catch-up was killed again. Measured in the pod (`/proc/1/smaps`): librdkafka's prefetch and fetch
  buffers (64 MB queue, 50 MB fetches by default) and glibc's per-thread malloc arenas (~42 threads) outside the V8
  heap, and inside it the event-id dedup index (~600 B an id; 585 000 ids, ~300 MiB live, in one pod: the Stage 4
  horizon kept every id for the largest window + lateness, so its size was the event rate x one hour). Fixes: consumer
  buffers capped at 16 MB (`packages/kafka-config`, every consumer), `MALLOC_ARENA_MAX=2`, 768Mi with a 40% heap, and
  the dedup index bounded by time (`PROCESSOR_DEDUP_HORIZON_MS`, 10 min, never below smallest window + lateness) and by count (`PROCESSOR_DEDUP_MAX_IDS`,
  30 000 per partition). An event the index can no longer check is refused from every window (side output,
  `possible_duplicate`), never counted twice; under load the effective horizon shrinks.
- **The namespace quota** (ep-app, local) was 4Gi requests / 8Gi limits; every Deployment at its maximum needs about
  9.3Gi / 20Gi, so KEDA's pods were refused long before the maximums. Now 10Gi / 22Gi (limits are a ceiling, not a
  reservation).

## When autoscaling helps, and when it hurts

Helps:

- steady growth and daily curves: the HPA follows CPU, KEDA follows lag, both within a minute or two;
- a backlog after an outage or a pause (KEDA): lag above the threshold for longer than the start-up and rebalance
  time drains faster with more pods.

Hurts or does nothing:

- **short bursts** (seconds): pods arrive after the burst; the rebalance (consumers) or the cold start (APIs) costs
  more than the burst. The fast scale-up does not help; capacity at the minimum has to absorb them.
- **I/O-bound slowdowns**: CPU stays flat (measured above); lag-based scaling of a consumer whose downstream is the
  bottleneck adds pressure on that downstream (more concurrent inserts into a struggling ClickHouse).
- **beyond the partitions**: a consumer cannot use more pods than partitions; the guard makes that a render error.
- **flapping**: without the 5-minute window, a load that oscillates around the target adds and removes pods every
  minute, and every consumer change is a stop-the-world rebalance.
- **on one laptop**: every new pod competes for the same CPU as the load generator and the data plane, so the
  measured scale-up times are pessimistic and the CPU numbers optimistic about headroom.

## Measurements

k3d on one laptop, 2026-12-07 (`docs/generated/autoscaling.json`; laptop numbers, the cloud run measures again).

**ingest-api, one pod, rate stepped up** (`make autoscaling-calibrate`; request then 100m):

| events/s | CPU | p99 (server) |
| --- | --- | --- |
| 50 | 141m | 20 ms |
| 200 | 341m | 20 ms |
| 400 | 467m | 22 ms |
| 600 | 805m | 36 ms |
| 800 | 902m | 438 ms |

**HPA** (`make autoscaling-hpa`, 900 events/s step from 2 pods): reacted in 22 s, first new pod ready 34 s, peak 4,
0 failed of 159 597. Back to 20/s: first pod removed at 306 s, one a minute, no flapping, 0 failed of 10 199.

**KEDA** (`make autoscaling-keda`, consumers parked while k6 produced, then resumed):

| | per-pod drain | lagThreshold | scale-out |
| --- | --- | --- | --- |
| sink-clickhouse-raw | 4 460 events/s | 90 000 | 2 pods at 53 s (226 000 lag) |
| processor | 3 740-7 400 events/s | 75 000 | 2 pods at 83 s: the first pod ran out of memory (fixed since, not re-run) |
| rule-engine | - | 2 000 (20 in the test) | 4-6 engines at 24-28 s, each partition owned once, 0 fenced |

Processor restore per partition: p50 0.7-3 s. Scale-down: back to 1 with no scale-up after it began. Audit through
the cycle: 241 374 accepted, 241 374 stored, 0 duplicates, Path B equal to the reference.
