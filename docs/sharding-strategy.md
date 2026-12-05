# Sharding strategy (Stage 6, S6-F5)

Started in step 5c, finished at the Stage 6 close-out. How tenant data is spread over Postgres shards, how every
service finds it, and what each failure costs. Companions: [shard directory](shard-directory.md),
[ADR 0024](adr/0024-shard-directory-and-placement.md), [Redis rings](adr/0023-redis-client-side-sharding.md),
[Postgres notes](postgres-notes.md).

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

## Not yet (later steps)

Hot-tenant handling (step 8), rebalancing existing tenants to their ring position (step 9). Until then existing
tenants stay on s1 (`shard-migrator bootstrap`) unless moved one by one, new ones are spread by the ring.
