# The shard directory and the shard router (S6-F5, steps 5b and 5c)

`pg-directory` (database `directory`, `directory_test` for tests; migrations `db/directory-migrations/0002`) maps
every tenant to the Postgres shard that holds its data, with operator pins for big tenants. Every service that routes
by tenant holds a `ShardRouter` (`packages/shard-router`) with the whole map cached in memory.

```bash
make shards-show                      # registry, map epoch, tenants per shard (ARGS="--env test")
make directory-seed                   # register s1..s3 (active) + s4 (spare) and the seed Redis rings
make shard-bootstrap                  # + every existing tenant placed on s1, every API key indexed (make up does it)
make keys-reconcile                   # api_key_index vs the shards' api_keys (ARGS="--dry-run")
curl -s -H "authorization: Bearer $ADMIN_API_KEY" localhost:8020/v1/admin/shards/map | jq
```

Dashboard: *EventPulse Stage 6 - Shard directory and routing* (`infra/observability/dashboards/stage-6/shards.json`).

## What is in the directory

| Table | What | Who changes it |
| --- | --- | --- |
| `shards` | shard id, PgBouncer DSNs (transaction, session, replica; **no credentials**), weight, state `active` / `draining` / `spare` / `retired` | admin-api `POST/PATCH /v1/admin/shards`, `shard-migrator directory seed` |
| `shard_map_epoch` | one row: +1 on every change | every change |
| `tenant_placement` | where a tenant's data **is** (`active` / `migrating`) | tenant creation (placement), the migrator (step 6) |
| `tenant_override` | operator pins | admin-api `PUT/DELETE /v1/admin/tenants/:id/override` |
| `api_key_index` | key hash -> tenant, global (the key row with its revocation lives on the tenant's shard) | admin-api API keys (index first on create, shard first on revoke), `shard-migrator bootstrap` / `keys reconcile` |
| `ring_membership` | the Redis ring memberships (step 5a) + node addresses | `shard-migrator ring ...` |
| `hot_tenants` | step 7a: tenants whose events.raw key is salted (K buckets, source auto / manual); see [hot-tenants.md](hot-tenants.md) | admin-api `PUT/DELETE /v1/admin/tenants/:id/salting`, the hot detector (tenant-migrator) |
| `leader_lease` | step 7a: single-leader leases (the hot detector) | the lease holder |
| `directory_audit` | operator, action, epoch, detail | every change |
| `outbox` | `config.changed` kind `shard_map` / `ring` / `hot_list` (partitioned by day, partition-maint keeps it) | every change |

**One change = one transaction:** the change, `shard_map_epoch + 1`, an audit row and the outbox row commit together or
not at all (`DirectoryStore.change`). A no-op (a tenant another node placed first) rolls back: the epoch moves only
when the map does. The epoch row lock serializes changes, so concurrent placements of one new tenant end with one row.

**Events:** outbox-relay relays the directory too (step 5c: one `PollingRelay` per database, the directory and every
shard, each with its own lock on that database; step 5b ran a separate `directory-relay` on `:8023`). It publishes the
directory's outbox to `config.changed`, key and `tenant_id` `__directory__`, `version` = the new
map epoch, header `kind` = `shard_map` | `ring` | `hot_list` (step 7a). `kind` is a string with a default in schema v2, so no new schema
version was needed. Consumers that apply tenant snapshots skip these kinds (the rule engine and the notifier filter by
the header; the config invalidator hands them to `onDirectory`).

DSNs carry no credentials: each service adds the user and password of its own `DATABASE_URL` (`withCredentials`), so
the directory never stores a secret and a password rotation does not touch it.

## Routing

| Question | Answer |
| --- | --- |
| Where is tenant T's data? `shardFor(T)` | its **placement**. An override never redirects traffic: data does not move by pinning. |
| Where should T be? `targetShardFor(T)` | **override > placement > ring** (the hash ring over `active` shards, by weight) |
| A new tenant? `placeNewTenant(T)` | override, else the ring; written to `tenant_placement` (idempotent) |

Pinning a tenant that is placed elsewhere answers `202` with a planned move (`from`, `to`); the tenant migrator of
step 6 runs it. Until then the tenant is served from where its data is.

**Refresh:** the map (shards, placements, overrides, epoch) is read whole at start in one `REPEATABLE READ` snapshot,
then:

| Trigger | When | Cost |
| --- | --- | --- |
| `event` | `config.changed kind=shard_map` with an epoch above the local one (a stale or equal one is ignored) | one map read |
| `poll` | every `SHARD_MAP_POLL_MS` (5 s): read the epoch, reload if it moved (a lost event converges) | one row |
| `miss` | a tenant not in the cached map (placed after the last refresh) | one row, cached |

Measured (`tests/sharding/test/shard-directory.int-spec.ts`, `docs/generated/shard-directory.json`): change committed
-> 3 routers on the new epoch through relay, Kafka and the invalidation consumer in **median 29 ms** (max 58 ms); a
router without the consumer converges by its poll (300 ms in the test: median 298 ms). One machine: relative numbers.

## Directory down

The data plane keeps working: placed tenants route from the cached map (shards are reached through PgBouncer
directly, the directory is not on the request path). What fails:

- placing a new tenant: `POST /v1/admin/tenants` answers **503 `directory_unavailable`** and creates nothing;
- a tenant missing from the cache (placed after the last refresh, elsewhere): `directory_unavailable`;
- map changes are not seen until it is back.

`ep_shard_map_age_seconds` grows; alert `ShardMapStale` (> 60 s for 2 min). A router that **starts** while the
directory is down has no map and answers `directory_unavailable` until its poll loads it. Tested with Toxiproxy
`pg-directory`.

What to do: bring `pg-directory` back (`docker compose ... up -d pg-directory`); the routers' polls confirm the map
within `SHARD_MAP_POLL_MS`; nothing to replay (the outbox kept the changes made before the outage).

## Skew

Alert `RouterEpochSkew` (step 8; `ShardMapEpochSkew` before, 5 minutes): routers disagree on the epoch for 2 minutes, i.e. one missed the event and its poll fails.
Check that process's log (`[shard-router] map refresh failed`) and its connection to the directory.

## Environment

| Variable | Default | Who |
| --- | --- | --- |
| `DIRECTORY_URL` | derived from `DATABASE_URL` when it points at PgBouncer: database `directory` (`directory_test` for a test database) | admin-api, ingest-api, query-api, rule-engine, partition-maint |
| `SHARD_MAP_POLL_MS` | 5000 | routers |
| `RING_SOURCE` | `directory` | services with a Redis ring (step 5a; `file` = the rings file) |
| `DIRECTORY_CONFIG_TOPIC` | `CONFIG_TOPIC` | admin-api |
| `PARTITION_MAINT_DIRECTORY_URL` | the derived directory; `off` = none | partition-maint |

## Step 5c: tenant data on the shards

What every service does with the map is in [sharding-strategy.md](sharding-strategy.md): `TenantDb` for every tenant
row, the outbox and the rule engine's offsets per shard, scatter-gather for cross-tenant admin reads
(`GET /v1/admin/tenants`, `GET /v1/admin/alerts`), and [ADR 0024](adr/0024-shard-directory-and-placement.md) for
placement vs override.
