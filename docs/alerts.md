# Alerts (Stage 7, S7-F9)

Every alert of [deploy/observability/rules](../deploy/observability/rules/), the one rule source compose and
Kubernetes both load. The inventory table is generated (`make slo-gen`); `make slo-check` fails when it is stale, or
when a `page` has no runbook in `docs/runbooks/` with the required sections (Symptoms, Impact, Likely causes,
Diagnosis, Mitigation, Escalation, Verification, Related).

## The rule: only symptoms page

A page wakes someone up, so it must mean users are hurt now or will be within the hour. Severities:

| Severity | Meaning | Routed to |
| --- | --- | --- |
| `page` | user-visible symptom: an SLO burning its budget fast, an acknowledged event lost, the data plane gone, two primaries | `pager` |
| `ticket` | a cause, or a slow burn, with no user impact by itself yet: look at it the next working day | `tickets` |
| `info` | context for dashboards and investigations | nowhere |
| `heartbeat` | the Watchdog: always firing, proves the alerting pipeline works | the deadman checker |

## What changed in step 4b, and why

Stages 3-6 alerted on causes, at `warning` (and one `critical`). Each was reviewed against the rule above:

| Alerts (stage-6.yml) | Was | Now | Why |
| --- | --- | --- | --- |
| `ReplicaLagHigh`, `ReplicaNotStreaming`, `ReplicationSlotWalRetainedHigh`, `ReplicationHeartbeatStale` | warning | ticket | the primary keeps serving; a lagging or stopped replica costs read freshness on the tolerant reads and failover safety, not availability. The freshness SLO pages if users see stale data |
| `CoreSplitBrain` | critical | **page** | two primaries accept writes: data diverges silently, with no SLO able to see it. The only Stage 6 alert that stays a page ([core-split-brain](runbooks/core-split-brain.md)) |
| `PartitionCoverageLow`, `PartitionDefaultHasRows`, `PartitionMaintStale`, `PartitionMaintDown`, `PartitionCountHigh` | warning | ticket | partitions are created days ahead: a stopped partition-maint has days of runway before anything fails |
| `RedisRingNodeDown`, `RingMembershipSkew`, `RingMembershipConflict` | warning | ticket | a ring node down costs a reshard window (the limiter falls back to its policy, the cache to Postgres); the ingest SLOs page if that hurts |
| `ShardMapStale` | warning | ticket | routers keep serving from their cached map |
| `MigrationStuck`, `MigrationVerificationMismatch`, `MigrationCutoverBackingOff`, `RebalancePlanPaused`, `FencedWritesAfterCutover` | warning | ticket | an operator-started tenant move needs attention, but the tenant keeps being served from its source shard (or fails loudly, and the SLOs see that) |
| `KafkaPartitionSkewHigh`, `KafkaPartitionLagSkewHigh`, `ShardLoadSkewHigh`, `ShardKeyBalancedLoadImbalanced`, `RingNodeSkewHigh`, `RouterEpochSkew` | warning | ticket | skew is a capacity and fairness problem; it becomes user-visible as freshness or latency, which page on their own |
| `PartitionRetentionBlocked`, `LimiterStateMoveFailing`, `ScatterGatherPartial`, `MigrationFreezeLong`, `HotTenantDetected` | info | info | unchanged: context, not action |
| `PrometheusHeadSeriesGrowth` (stage-7.yml) | ticket | ticket | unchanged: the TSDB grows, nothing is down |

New in Stage 7: the SLO burn-rate alerts (generated), `AcknowledgedEventLost` (page) and `CanaryStalled` (ticket),
`KafkaBrokersDown` and `PostgresCoreDown` (pages that name the cause and inhibit the SLO pages they cause), and the
`Watchdog`.

Kubernetes adds kube-prometheus-stack's own rules (pods crash-looping, nodes not ready, targets down...). They carry
`warning` / `critical` severities, which are not routed to `pager` (only `severity="page"` is): they land in `tickets`.
A crash loop that hurts users pages through the SLOs.

## Inventory

<!-- GENERATED:alert-inventory -->
| Severity | Alert | Rule file | Summary | Runbook |
| --- | --- | --- | --- | --- |
| page | `ErrorBudgetFastBurn` (freshness) | rules/slo.generated.yml | freshness: error budget burning at 14.4x or more (over 1h and 5m) | [freshness.md](runbooks/freshness.md) |
| page | `ErrorBudgetFastBurn` (ingest-availability) | rules/slo.generated.yml | ingest-availability: error budget burning at 14.4x or more (over 1h and 5m) | [ingest-availability.md](runbooks/ingest-availability.md) |
| page | `ErrorBudgetFastBurn` (ingest-latency) | rules/slo.generated.yml | ingest-latency: error budget burning at 14.4x or more (over 1h and 5m) | [ingest-latency.md](runbooks/ingest-latency.md) |
| page | `ErrorBudgetFastBurn` (notification-delivery) | rules/slo.generated.yml | notification-delivery: error budget burning at 14.4x or more (over 1h and 5m) | [notification-delivery.md](runbooks/notification-delivery.md) |
| page | `ErrorBudgetSlowBurn` (freshness) | rules/slo.generated.yml | freshness: error budget burning at 6x or more (over 6h and 30m) | [freshness.md](runbooks/freshness.md) |
| page | `ErrorBudgetSlowBurn` (ingest-availability) | rules/slo.generated.yml | ingest-availability: error budget burning at 6x or more (over 6h and 30m) | [ingest-availability.md](runbooks/ingest-availability.md) |
| page | `ErrorBudgetSlowBurn` (ingest-latency) | rules/slo.generated.yml | ingest-latency: error budget burning at 6x or more (over 6h and 30m) | [ingest-latency.md](runbooks/ingest-latency.md) |
| page | `ErrorBudgetSlowBurn` (notification-delivery) | rules/slo.generated.yml | notification-delivery: error budget burning at 6x or more (over 6h and 30m) | [notification-delivery.md](runbooks/notification-delivery.md) |
| page | `CoreSplitBrain` | rules/stage-6.yml | Both core nodes accept writes | [core-split-brain.md](runbooks/core-split-brain.md) |
| page | `AcknowledgedEventLost` | rules/stage-7.yml | An event ingest-api acknowledged (202) is not in ClickHouse after the canary's grace period | [acknowledged-event-lost.md](runbooks/acknowledged-event-lost.md) |
| page | `KafkaBrokersDown` | rules/stage-7.yml | Only {{ $value }} Kafka broker(s) in the cluster: below min.insync.replicas, every write fails | [kafka-brokers-down.md](runbooks/kafka-brokers-down.md) |
| page | `PostgresCoreDown` | rules/stage-7.yml | No write reaches the core Postgres primary through PgBouncer | [pg-primary-down.md](runbooks/pg-primary-down.md) |
| ticket | `ErrorBudgetBurnTicket` (freshness) | rules/slo.generated.yml | freshness: error budget burning at 1x or more (over 3d and 6h) | [freshness.md](runbooks/freshness.md) |
| ticket | `ErrorBudgetBurnTicket` (ingest-availability) | rules/slo.generated.yml | ingest-availability: error budget burning at 1x or more (over 3d and 6h) | [ingest-availability.md](runbooks/ingest-availability.md) |
| ticket | `ErrorBudgetBurnTicket` (ingest-latency) | rules/slo.generated.yml | ingest-latency: error budget burning at 1x or more (over 3d and 6h) | [ingest-latency.md](runbooks/ingest-latency.md) |
| ticket | `ErrorBudgetBurnTicket` (notification-delivery) | rules/slo.generated.yml | notification-delivery: error budget burning at 1x or more (over 3d and 6h) | [notification-delivery.md](runbooks/notification-delivery.md) |
| ticket | `FencedWritesAfterCutover` | rules/stage-6.yml | {{ $labels.job }} keeps hitting the moved fence on {{ $labels.shard }} | [tenant-migration.md](runbooks/tenant-migration.md) |
| ticket | `KafkaPartitionLagSkewHigh` | rules/stage-6.yml | {{ $labels.consumergroup }} on {{ $labels.topic }}: the most lagging partition is {{ $value \| humanize }}x the average | [skew.md](runbooks/skew.md) |
| ticket | `KafkaPartitionSkewHigh` | rules/stage-6.yml | {{ $labels.topic }} partition {{ $labels.partition }} gets {{ $value \| humanize1024 }}B/s, over 2x the topic's average | [skew.md](runbooks/skew.md) |
| ticket | `MigrationCutoverBackingOff` | rules/stage-6.yml | {{ $value }} cutovers backed off in 30 minutes | [tenant-migration.md](runbooks/tenant-migration.md) |
| ticket | `MigrationStuck` | rules/stage-6.yml | migration {{ $labels.migration }} ({{ $labels.tenant }}) has been {{ $labels.state }} for 30 minutes | [tenant-migration.md](runbooks/tenant-migration.md) |
| ticket | `MigrationVerificationMismatch` | rules/stage-6.yml | a tenant migration found rows that differ between source and target | [tenant-migration.md](runbooks/tenant-migration.md) |
| ticket | `PartitionCountHigh` | rules/stage-6.yml | {{ $labels.db }}/{{ $labels.table }} has {{ $value }} partitions | [partition-maint.md](runbooks/partition-maint.md) |
| ticket | `PartitionCoverageLow` | rules/stage-6.yml | {{ $labels.db }}/{{ $labels.table }}: partitions exist only {{ $value \| humanizeDuration }} ahead | [partition-maint.md](runbooks/partition-maint.md) |
| ticket | `PartitionDefaultHasRows` | rules/stage-6.yml | {{ $labels.db }}/{{ $labels.table }}: {{ $value }} rows in the DEFAULT partition | [partition-maint.md](runbooks/partition-maint.md) |
| ticket | `PartitionMaintDown` | rules/stage-6.yml | partition-maint is not running | [partition-maint.md](runbooks/partition-maint.md) |
| ticket | `PartitionMaintStale` | rules/stage-6.yml | partition-maint: no successful pass on {{ $labels.db }} for {{ $value \| humanizeDuration }} | [partition-maint.md](runbooks/partition-maint.md) |
| ticket | `RebalancePlanPaused` | rules/stage-6.yml | rebalance plan {{ $labels.plan }} has been paused for 10 minutes ({{ $labels.reason }}) | [tenant-migration.md](runbooks/tenant-migration.md) |
| ticket | `RedisRingNodeDown` | rules/stage-6.yml | Redis ring node {{ $labels.instance }} is down | [redis-add-node.md](runbooks/redis-add-node.md) |
| ticket | `ReplicaLagHigh` | rules/stage-6.yml | Core replica {{ $labels.server }} is {{ $value \| humanize }}s behind the primary | [failover.md](runbooks/failover.md) |
| ticket | `ReplicaNotStreaming` | rules/stage-6.yml | No standby is streaming from the core primary | [failover.md](runbooks/failover.md) |
| ticket | `ReplicationHeartbeatStale` | rules/stage-6.yml | Nobody writes the replication heartbeat ({{ $value \| humanize }}s old on the primary) | [failover.md](runbooks/failover.md) |
| ticket | `ReplicationSlotWalRetainedHigh` | rules/stage-6.yml | Slot {{ $labels.slot_name }} retains {{ $value \| humanize1024 }}B of WAL | [failover.md](runbooks/failover.md) |
| ticket | `RingMembershipConflict` | rules/stage-6.yml | ring {{ $labels.ring }}: a membership changed without an epoch bump | [redis-add-node.md](runbooks/redis-add-node.md) |
| ticket | `RingMembershipSkew` | rules/stage-6.yml | ring {{ $labels.ring }}: processes route with different membership epochs | [redis-add-node.md](runbooks/redis-add-node.md) |
| ticket | `RingNodeSkewHigh` | rules/stage-6.yml | ring {{ $labels.ring }}: node {{ $labels.node }} runs {{ $value \| humanize }} commands/s, over 2x the ring's average | [skew.md](runbooks/skew.md) |
| ticket | `RouterEpochSkew` | rules/stage-6.yml | shard routers disagree on the map epoch for 2 minutes | [skew.md](runbooks/skew.md) |
| ticket | `ShardKeyBalancedLoadImbalanced` | rules/stage-6.yml | shard {{ $labels.shard }} is hot while tenants per shard are even | [skew.md](runbooks/skew.md) |
| ticket | `ShardLoadSkewHigh` | rules/stage-6.yml | shard {{ $labels.shard }} takes {{ $value \| humanize }} routings/s, over 1.5x the shards' average | [skew.md](runbooks/skew.md) |
| ticket | `ShardMapStale` | rules/stage-6.yml | {{ $labels.job }} {{ $labels.instance }}: shard map not confirmed by the directory for {{ $value \| humanizeDuration }} |  |
| ticket | `CanaryStalled` | rules/stage-7.yml | The canary acknowledged nothing for 10 minutes: event loss would go unnoticed | [acknowledged-event-lost.md](runbooks/acknowledged-event-lost.md) |
| ticket | `PrometheusHeadSeriesGrowth` | rules/stage-7.yml | Prometheus head series up {{ $value \| humanizePercentage }} in 1 h |  |
| info | `HotTenantDetected` | rules/stage-6.yml | tenant {{ $labels.tenant }} is salted over {{ $value }} buckets ({{ $labels.source }}) | [skew.md](runbooks/skew.md) |
| info | `LimiterStateMoveFailing` | rules/stage-6.yml | ring {{ $labels.ring }}: {{ $value }} moved tenants could not take their limiter state along | [redis-add-node.md](runbooks/redis-add-node.md) |
| info | `MigrationFreezeLong` | rules/stage-6.yml | cutover write freezes reach {{ $value \| humanize }}s (p99, last hour) | [tenant-migration.md](runbooks/tenant-migration.md) |
| info | `PartitionRetentionBlocked` | rules/stage-6.yml | {{ $labels.db }}/{{ $labels.table }}: expired partitions kept ({{ $labels.reason }}) | [partition-maint.md](runbooks/partition-maint.md) |
| info | `ScatterGatherPartial` | rules/stage-6.yml | cross-tenant admin reads missed a shard ({{ $labels.mode }}) |  |
| heartbeat | `Watchdog` | rules/stage-7.yml | Always firing: the heartbeat of the alerting pipeline (Prometheus -> Alertmanager -> deadman) | [watchdog.md](runbooks/watchdog.md) |
<!-- /GENERATED:alert-inventory -->
