# Sharding strategy (Stage 6)

The main write-up of Stage 6 (scaling the data layer). What is sharded and why, the shard key, how a tenant is
mapped to a shard and found again, how the map changes safely (directory and epochs), how a tenant moves (migration
state machine, fencing), how shards are added and drained (measured), how hot tenants and skew are handled, and what
was deliberately not sharded ([ADR 0027](adr/0027-what-we-did-not-shard-and-why.md)). Guarantees: G26 to G33 in
[delivery guarantees](delivery-guarantees.md). Companions: [shard directory](shard-directory.md),
[ADR 0024](adr/0024-shard-directory-and-placement.md), [hash ring](hashring.md),
[Redis rings](adr/0023-redis-client-side-sharding.md), [Postgres notes](postgres-notes.md),
[hot tenants](hot-tenants.md).

> **Realism caveat.** Every Postgres (core, its replica, three shards, a spare, the directory), PgBouncer, every Redis
> node and every Kafka broker run on ONE machine. The measurements below show behaviour and relative costs (what a
> move costs the writers, how many tenants move, where time goes), not production capacity: shards share a CPU and a
> disk, so "a hot shard" here slows its neighbours in a way separate machines would not.

## The layers at a glance

| Layer | What spreads the load | Placement | Moves |
| --- | --- | --- | --- |
| Postgres reads (core) | streaming replica, lag-aware routing per read class (step 2b) | - | failover script (`scripts/pg-failover.sh`) |
| Postgres connections | PgBouncer in transaction mode in front of every database (step 1) | - | - |
| Postgres growth | time partitions of the growing tables, retention by DETACH + DROP (steps 3a, 3b) | partition key in every PK / UNIQUE | partition-maint |
| Postgres tenant data | shards by `tenant_id` (step 5c) | directory: placement, overrides, ring for new tenants | tenant-migrator (step 6), rebalance plans (step 9) |
| Redis | two hash rings (limiter, cache) by the `{tenant}` hash tag (step 5a) | the ring, membership with an epoch in the directory | dual-read / drain strategies |
| Kafka `events.raw` | partitions by tenant key; hot tenants salted over K buckets (step 7) | the producer's partitioner | a hot-list change (epoch) |

## What is sharded, and by what

**Shard key: `tenant_id`.** Everything a tenant owns lives on ONE shard, so every request of a tenant is a
single-shard transaction (the admin write path, the rule engine's tick, the notifier's delivery bookkeeping); only
operator reads cross shards (scatter-gather).

| Where | Tables | Why |
| --- | --- | --- |
| **every shard** (s1 = the core database, s2, s3; s4 spare) | `tenants`, `tenant_config`, `tenant_limits`, `api_keys`, `rules`, `webhook_endpoints`, `alerts`, `alert_transitions`, `actions`, `action_log`, `endpoint_breaker_state`, `webhook_security_audit`, `outbox`, `rule_engine_offsets` | tenant-scoped (or, for the outbox and the offsets, written in the same transactions as tenant rows) |
| **core only** (s1) | `dlq_meta`, `dlq_replays`, `processor_checkpoint`, `processor_state`, `replication_heartbeat`, the Stage 3 archive | global: per Kafka partition or per dead letter, not per tenant |
| **pg-directory** | `shards`, `shard_map_epoch`, `tenant_placement`, `tenant_override`, `api_key_index`, `ring_membership`, `directory_audit`, its `outbox` | the control plane |

Schemas: `db/shard-migrations` on every shard (`make migrate-shards`, parity tested), `db/migrations` on the core,
`db/directory-migrations` on the directory.

## How a service finds a tenant

1. **Placement** (`tenant_placement`, the directory): where the tenant's data IS. Every service holds the whole map
   in memory (`packages/shard-router` ShardRouter), refreshed by `config.changed kind=shard_map` (median ~30 ms) and a
   poll (`SHARD_MAP_POLL_MS`, 5 s); a tenant missing from the cache costs one row read.
2. **TenantDb** (`packages/shard-router`): the only door to tenant rows: `withTx(tenant)`, `read(tenant, ...)`
   (step 2b's replica routing on the tenant's shard; only s1 has a replica today), `poolFor(tenant)`, `scatter`.
   `tests/sharding/test/sharding-lint.spec.ts` fails on tenant SQL anywhere else.
3. **New tenants** (`POST /v1/admin/tenants`): placed first (override > the hash ring over active shards by weight),
   then created on that shard. Directory down: 503 `directory_unavailable`, nothing created.
4. **API keys**: `api_key_index` (directory, global) maps the key hash to the tenant; the key row (label,
   revocation) lives on the tenant's shard and is what the lookup finally reads. Create = index first, then shard;
   revoke = shard first (the key stops at that commit), then index; `shard-migrator keys reconcile` repairs drift.

| Component | Tenant data |
| --- | --- |
| admin-api | every service through `TENANT_DB`; writes in `TenantWriteService` (one transaction on the tenant's shard, with its outbox row) |
| ingest-api, query-api | config snapshot and API key through the Stage 5 caches, loaded on the tenant's shard (`tenantScopedReads`, `apiKeyReads`) |
| rule-engine | rules, states, transitions, actions and offsets per shard (`ShardedRuleStore`) |
| notifier | `action_log`, `actions`, breaker state, endpoints, audit on the action's tenant's shard |
| outbox-relay | one relay per database (directory + every shard), one leader each |
| processor, sink-clickhouse, DLQ tools | unchanged: core tables |

## Outbox per shard

A tenant's change and its `config.changed` row commit together on the tenant's shard; the directory's own changes
(`shard_map`, `ring`) on the directory. One relay process relays every database (`RELAY_SOURCES=directory`): one
`PollingRelay` per database, each with its own advisory lock ON that database, so two relay processes elect a leader
per database and a shard whose Postgres is down stops only its own relay. New shards are picked up from the map
(epoch poll) without a restart. Ordering per tenant is kept (one tenant = one shard = one relay leader).

## Rule engine offsets per shard

The engine's offsets of `aggregates.out` are written on EVERY shard, in the same transaction as that shard's part of
a tick. A crash between two shards' commits (crash point `rule-engine:between-shard-commits`) leaves one shard ahead:
on restart the engine resumes from the minimum offset over the shards; the shard that had committed sees its
tenants' records again, and nothing happens twice there (the rules' persisted states suppress evaluated windows, a
transition is a primary key). Crash-matrix scenario and `tests/rules` `[G22.shards]`: each shard ends with exactly its
golden transitions.

## Scatter-gather rules

- Only operator reads cross shards: `GET /v1/admin/tenants`, `GET /v1/admin/alerts`. Request paths never fan out.
- Every shard holding data (active, draining) is queried in parallel, each with its own timeout (`timeout_ms`).
- `mode=partial` (default): the shards that answered; `X-EP-Partial: true`, `X-EP-Failed-Shards`, `shards[]` in the
  body. `mode=all-or-error`: any missing shard is a 503 `scatter_incomplete` with the failed shards.
- A row counts only on its tenant's placement shard (a copy left by a migration in progress is not shown twice).
- Cost: the slowest shard, capped by the timeout (measured: `docs/generated/scatter-gather.json`).

## Failure costs

| Failure | Effect |
| --- | --- |
| directory down | data plane unaffected (cached map); new tenants 503; map changes and new keys wait; `ShardMapStale` |
| one shard down | that shard's tenants fail (admin 503, rule ticks for them retry); other tenants unaffected; that shard's relay stops alone |
| relay of one shard stuck | that shard's events wait; the others flow (`ep_outbox_oldest_unpublished_age_seconds{db}`) |
| directory event lost | the poll converges within `SHARD_MAP_POLL_MS` |

## Moving a tenant

`services/tenant-migrator` (:8100) runs migrations recorded in the directory (`tenant_migrations`, every state change
with timestamp, operator and lease token in `migration_transitions`):

```bash
make migrate-tenant TENANT=t1 TO=s3       # PLANNED (or PUT /v1/admin/tenants/t1/override: pins + plans)
make migrate-tenant-status [ID=m_...]
cd services/tenant-migrator && node dist/cli.js abort <id> --reason "..."
```

| State | What happens | Source / target |
| --- | --- | --- |
| PLANNED | target checked empty; capture ON (`migration_capture`, trigger `ep_capture_change` on every tenant table logs each change's key in the writing transaction); wait for write transactions already running | source authoritative |
| COPYING | one `REPEATABLE READ` snapshot; tables in FK order, keyset batches upserted on the target; cursor saved per batch; `MIGRATION_ROWS_PER_S` protects neighbours | source authoritative |
| DUAL_WRITE | the changelog is replayed: per key the CURRENT source row is re-read and upserted (or deleted) on the target, then the changelog rows are deleted; caught up -> VERIFYING (`MIGRATION_HOLD_AT=DUAL_WRITE` holds it here) | source authoritative, target in sync |
| VERIFYING | count + `sum` + `bit_xor` of a hash of every row (jsonb text) per table, in SQL on both sides; a mismatch is narrowed to keys, a key whose change is still in the changelog is in flight; real differences -> DUAL_WRITE, ABORTING after `VERIFY_MAX_RETRIES` | source authoritative |
| CUTOVER | freezing fence on the source (writes: `EP002`, retried), running writers waited for, changelog drained, exact verification, an old fence on the target removed, directory flip (token-guarded, epoch + `config.changed kind=shard_map`), moved fence (`EP001`), capture off; over `CUTOVER_MAX_FREEZE_MS` or a final mismatch: unfreeze, DUAL_WRITE | frozen <= 2 s, then target authoritative |
| CLEANUP -> DONE | after `MIGRATION_SAFETY_PERIOD_MS` (1 h) the source copy deleted in batches; the moved fence stays | target |
| ABORTING -> ABORTED | capture off, changelog cleared, a freeze lifted, the tenant's target rows deleted (refused after the flip: move it back instead) | source untouched |

- **Leases with fencing tokens:** a worker claims a migration (`lease_token + 1`); every directory write it makes is
  guarded by its token, so a worker that was paused past its lease cannot advance anything after another took over.
  An operator abort is a takeover too.
- **Crash points** `migrator:after-capture-before-state`, `migrator:mid-copy-batch`, `migrator:mid-catchup`,
  `migrator:mid-verify`, `migrator:after-freeze-before-drain`, `migrator:after-directory-flip-before-moved-fence`,
  `migrator:mid-cleanup`: every step is idempotent (capture upsert, upserted batches, re-read rows, fences checked
  before written, the flip a no-op once done), so a restart reaches DONE (crash matrix and `tests/migration`).
- **Fences** (`tenant_fence` on every shard, trigger `ep_fence` on every tenant table): `EP001` moved -> the router
  drops the cached placement, refreshes the map, retries once on the new shard; `EP002` frozen -> waits and retries
  for `FREEZE_RETRY_MS` (5 s; every fourth retry re-reads the placement), then admin-api answers 503
  `tenant_migrating`. `TenantDb.read` checks the fence in parallel with the query and re-reads a moved tenant on its
  new shard. The rule engine regroups a fenced shard's writes by the refreshed placements. The migrator's own writes
  pass with a transaction-local `ep.fence_bypass`. Writers must run READ COMMITTED (they all do).
- **Why the fence is needed:** with `MIGRATION_FENCING=off` (experiment knob) a router with a stale map writes to the
  old shard after the cutover (`docs/generated/migration-cutover.json`); with it, every such write is fenced and lands
  on the target.
- **Why capture is needed:** with `MIGRATION_CAPTURE=off` (experiment knob) the writes made during the copy are lost on
  the target (measured: 405 rows of 534 in `docs/generated/migration.json`).
- Capture cost: ~8 us/row for every tenant that is not being moved (the trigger's fast path), ~47 us/row for the one
  that is (`docs/generated/migration-capture.json`).

Runbook: [tenant migration](runbooks/tenant-migration.md); decision: [ADR 0025](adr/0025-tenant-migration-and-fencing.md).

## Why a directory, not just the ring

The hash ring (`packages/hashring`, murmur3 with virtual nodes, implemented in the repo: [hash ring](hashring.md))
answers "where SHOULD this tenant be"; the directory (`tenant_placement`) answers "where IS it". Only new tenants are
placed by the ring; an existing tenant moves only through a migration. Adding a shard to the ring therefore never
silently re-routes a tenant whose rows are still on the old shard: it makes a difference between desired and actual
placement, and a rebalance plan closes it. Overrides (pins) beat the ring for new placements and for rebalances.
Every map change bumps one epoch (`shard_map_epoch`), is audited, and is announced through the directory's own
outbox; routers apply a newer epoch only.

## Rebalancing (step 9)

A rebalance plan is a set of tenant migrations, planned together from one snapshot of the map and executed in
batches by the rebalancer (one leader among the tenant-migrators), with guard rails checked before each batch:

| Plan | Moves |
| --- | --- |
| `add-shard sN` | the tenants the ring WITH sN gives to sN (about weight(sN) / total weight), from wherever they are; pinned tenants stay. sN becomes `active` when the plan is DONE |
| `drain-shard sN` | every tenant of sN, to its pin or its owner on the ring without sN. sN is `draining` (no new tenants) during the plan and `retired` when empty |
| `rebalance` | every tenant whose pin or ring position differs from its placement (e.g. the tenants bootstrapped on s1) |

**Measured** ([report](reports/stage-6-rebalance.md), `docs/generated/rebalance.json`; `make rebalance-measure`,
SHORT run: 30 tenants with Zipf-sized metadata, 100 ingest events/s and 20 admin writes/s, batches of 5, 2 tenants in
parallel, the migrator SIGKILLed during the drain):

- add-shard moved 4, 6 and 7 of 30 tenants in three runs (the ring expects a quarter; 30 random ids vary), the plan
  took 6-13 s, a tenant ~2.8 s from release to its directory flip (copy, catch-up, verification, cutover);
- the cutover's write freeze was 16-89 ms per tenant; admin writes kept their p99 within a few ms of the baseline
  (max ~65 ms while tenants moved) and no request failed in any phase;
- the SIGKILL cost the drain the killed holder's migration lease (15 s) before the next tenant moved; the plan
  finished without any command.

Cost model: per tenant ~ copy (rows / `MIGRATION_ROWS_PER_S` when throttled) + catch-up until stable
(`CATCHUP_STABLE_MS`) + two verifications + the freeze; a plan ~ tenants / `max_parallel` x that, plus a guard check
per batch. The old copies are deleted after `MIGRATION_SAFETY_PERIOD_MS`, off the critical path.

## Hot tenants and skew (steps 7, 8)

- **Kafka:** a tenant above a share of one partition's capacity (or set by an operator) is salted: its key becomes
  `tenant:bucket` over K buckets. Order holds per bucket; the processor's per-partition partials are merged by every
  reader, and the processor stamps its published watermark so the rule engine never closes a window early (G30,
  [ADR 0026](adr/0026-kafka-hot-partition-mitigation.md)).
- **Skew** is measured per Kafka partition, per shard and per ring node as max / average, with alerts
  (`KafkaPartitionSkewHigh`, `ShardLoadSkewHigh`, `ShardKeyBalancedLoadImbalanced`, `RingNodeSkewHigh`,
  `RouterEpochSkew`) and the `stage-6/skew.json` dashboard ([skew runbook](runbooks/skew.md)). The ring evens tenant
  COUNTS: a few heavy tenants still make one shard hot (measured: a tenant with 25 % of the routings put its shard at
  1.875x; moving it brought the skew to 1.31). The fix is moving or pinning the heavy tenant, not adding shards.

## What was not sharded

The analytics store (ClickHouse, one node), Kafka beyond partitions, the processor's state (per Kafka partition, not
per tenant), the core's global tables, and the directory itself. [ADR 0027](adr/0027-what-we-did-not-shard-and-why.md)
gives the reasons and what would make each one worth sharding.
