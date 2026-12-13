# Runbook: skew (Stage 6, step 8, S6-F8)

Skew = load (or data) piling up on one member of a group that should share it: one Kafka partition of a topic, one
Postgres shard, one Redis ring node. Every ratio is **max / average** over the group's members: 1 is even, N is
everything on one of N members.

Rules: `deploy/observability/rules/stage-6.yml`, group `stage-6-skew` (promtool tests in
`deploy/observability/tests/stage-6.test.yml`). Dashboard: `infra/observability/dashboards/stage-6/skew.json`.
Every rule groups by `env`: only the integration tests' scrape job sets it (`env="test"`), so test processes never mix
into the dev ratios.

| Ratio | Members | Raw series |
| --- | --- | --- |
| `ep:kafka_partition_bytes:skew{topic}` | a topic's partitions | `ep_ingest_produced_bytes_total{topic,partition}` (ingest-api client statistics, every partition incl. idle ones) |
| `ep:kafka_partition_messages:skew{topic}` | a topic's partitions | `kafka_topic_partition_current_offset` (kafka-exporter: all producers) |
| `ep:kafka_partition_lag:skew{topic,consumergroup}` | a group's partitions | `kafka_consumergroup_lag` |
| `ep:shard_load:skew` | active + draining shards | `ep_shard_route_total{shard,kind}` (every service's router; 0 series created for every routable shard) |
| `ep:shard_tenants:skew` | active shards | `ep_shard_tenants{shard,state}` (every router reports its map: `max by (shard)`) |
| `ep:ring_node_ops:skew{ring}` / `ep:ring_node_keys:skew{ring}` | nodes with write ownership > 0 | `redis_commands_processed_total`, `redis_db_keys` (job `redis-ring`), `ep_ring_ownership_ratio{ring,node}` |
| `ep:router_epoch_skew` / `ep:ring_epoch_skew{ring}` | every router | `ep_shard_map_epoch`, `ep_ring_epoch` (a difference, not a ratio) |

Also exported for the dashboard: `ep_shard_tx_duration_seconds{shard}`, `ep_pg_table_bytes{table}` per database
(postgres-exporter), PgBouncer pools per database, `ep_ingest_tenant_class_events_total{tenant_class}`.

## kafka-partition

`KafkaPartitionSkewHigh`: one partition of a topic gets over 2x the topic's average bytes for 10 minutes (and the topic
carries more than 1 KiB/s). The alert's `partition` label is the hot one.

1. Which tenant: with `KAFKA_KEY_MODE=tenant` a partition's traffic is the traffic of the tenants hashed to it. Top
   tenants by rate: `topk(5, sum by (tenant) (rate(ep_ratelimit_requests_total{decision="allowed"}[5m])))`.
2. Is it salted? `GET /v1/admin/hot-tenants`. The detector salts tenants above `HOT_TENANT_SHARE x
   HOT_PARTITION_CAPACITY_EPS` after `HOT_DETECT_FOR` intervals; a tenant below that threshold but still skewing the
   topic can be salted by hand: `PUT /v1/admin/tenants/:id/salting {"buckets": 16}` ([hot tenants](../hot-tenants.md)).
3. Salted and still skewed: the K bucket keys collide on partitions (K = 8 over 8 partitions used 5-6 of them). Raise
   K (2-4x the partition count); ADR 0026 lists the explicit-partitioner alternative.

Measured (`docs/generated/skew.json`, tests/skew): a tenant sending half the traffic of an 8-partition topic gives a
skew of ~4.5 unsalted and under 2 at K = 32.

## kafka-lag

`KafkaPartitionLagSkewHigh`: a consumer group's lag is concentrated on a few partitions (max over 5x the average, max
over 1000 messages, 10 minutes). Either a hot partition (check `KafkaPartitionSkewHigh` for the same topic) or one
slow consumer instance owning those partitions (processor lanes: `ep_processor_*{partition}`; a stuck lane shows a
growing lag on exactly its partitions). Restarting the instance moves its partitions; a hot key needs salting.

## shard-load

`ShardLoadSkewHigh`: one shard takes over 1.5x the active shards' average routings for 15 minutes (the `shard` label
is the hot one). Routings count every tenant transaction and read of every service.

1. Tenants per shard even too? Then it is `ShardKeyBalancedLoadImbalanced` (below).
2. Otherwise placement is uneven by count: new tenants are placed on the ring over active shards; an added shard only
   receives new tenants. Move tenants with a rebalance (step 9) or one by one (`make migrate-tenant`).

## key-balanced-load-imbalanced

`ShardKeyBalancedLoadImbalanced`: the hot shard (load skew > 1.5) while tenants per shard are even (tenant skew < 1.2):
the S11 signature. Placing by count cannot fix it; a few heavy tenants are the cause.

1. Heavy tenants on that shard: rate per tenant from the ingest side (above) joined with placements
   (`make shards-show`, `GET /v1/admin/tenants/:id/placement`).
2. Move the heaviest one to the coolest shard ([tenant migration](tenant-migration.md)). Measured in tests/skew: a
   tenant with 25 % of the routings on a shard at 62.5 % (skew 1.875); after its move the skew is 1.31.

## ring-node

`RingNodeSkewHigh`: one ring node runs over 2x its ring's average commands/s for 15 minutes. Nodes without write
ownership (spares, draining nodes) are left out.

- `ep:ring_node_keys:skew` even too: a hot tenant. All of a tenant's limiter keys share the `{tenant}` hash tag, so one
  tenant is one node by design (single-node Lua scripts), and salting does not apply to Redis. Usually acceptable (a
  limiter decision is a few commands); a node weight change only helps if it moves that tenant's arc to another node.
- keys uneven too: ownership is uneven (`ep_ring_ownership_ratio`; 256 vnodes per weight keeps it within a few %).
  Check the membership (`make ring-show`) for a wrong weight.

## router-epoch

`RouterEpochSkew`: two routers (any services) have routed with different shard-map epochs for 2 minutes. One missed
`config.changed kind=shard_map` and its poll (`SHARD_MAP_POLL_MS`) fails: `ep_shard_map_age_seconds` of that process
grows, its log says `[shard-router] map refresh failed`. Its writes of moved tenants hit the moved fence and are
retried after a refresh (`FencedWritesAfterCutover` when it lasts). Fix its directory connection; restarting it loads
the current map. The ring equivalent is `RingMembershipSkew` ([Redis ring runbook](redis-add-node.md#skew)).

## hot-tenant

`HotTenantDetected` (info): a tenant is in the hot list (salted). Nothing to do; it says why that tenant's per-tenant
order is per bucket only and its windows are merged from partials. Unsalt when it calms down: the detector does it for
`auto` entries after `HOT_UNSALT_FOR` intervals below half the threshold; a `manual` entry stays until
`DELETE /v1/admin/tenants/:id/salting`.

## Related alerts (built in earlier steps)

`MigrationStuck` and `FencedWritesAfterCutover` (step 6b, the plan's "FencedWritesSustained") are in group
`stage-6-migration`, runbook [tenant migration](tenant-migration.md).

## On Kubernetes (Stage 7)

The `make` targets above talk to the compose host ports. Against the k3d cluster (or the cloud, with its context) the
same checks are:

| Compose | Kubernetes |
| --- | --- |
| make shards-show / ring-show | the shard-migrator image as a one-off pod (see redis-add-node), or on the host against a port-forward of `svc/pgbouncer` |
| the skew dashboards | Grafana on :13000 (k3d): the Stage 7 Consumers and Data plane dashboards |

Logs of any service: `kubectl --context k3d-eventpulse -n ep-app logs deploy/<service> --tail 200`, or Loki `{service="<service>"}` in Grafana.
