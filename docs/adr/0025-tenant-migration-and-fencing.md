# ADR 0025: Tenant migration by change capture, a short freeze at cutover, fencing in the shard

- **Status:** Accepted for Stage 6.
- **Date:** 2026-12-05
- **Author:** Goutam Dogri
- **Stage:** 6, requirement S6-F6 (steps 6a, 6b)
- **Affects:** `db/shard-migrations` 0005-0006, `db/directory-migrations` (tenant_migrations), `packages/shard-router`
  (MigrationStore, ShardRouter.retryFenced), `services/tenant-migrator`, every service writing tenant rows,
  [runbook](../runbooks/tenant-migration.md), [sharding strategy](../sharding-strategy.md)

## Context

A tenant must move from one Postgres shard to another while it keeps reading and writing: nothing lost, nothing
written twice, a pause short enough that the tenant's requests only slow down. Every service holds a cached shard map
(ADR 0024), so at any moment some process may still route the tenant to the old shard.

## Options

### Keeping the target in sync during the copy

1. **Application dual write**: every service writes both shards while the move runs. Every write path changes, a
   failure between the two writes needs its own repair, and a service that missed the "dual write on" signal writes
   one side only.
2. **Change capture in the source (chosen)**: a trigger on every tenant table logs the changed key in the writing
   transaction (`migration_changelog`, only for tenants in `migration_capture`); the migrator re-reads the current
   source row per key and upserts or deletes it on the target. No service changes; a change commits with its log row
   or not at all.
3. Logical replication / Debezium: per table, not per tenant (filters exist but the slot sees the whole shard), a
   new component to run, and the cutover still needs the same freeze.

### Cutting over

1. **Short write freeze (chosen)**: fence the tenant on the source, wait for running writers, drain the changelog,
   verify exactly, flip the directory, fence as moved. Writes wait (retried) for the freeze only.
2. No freeze, flip and keep replaying: the last changes race with the flip; a write on the old shard after the final
   replay is lost.

### Stopping stale routers

1. Trust the map refresh (event + poll). A router whose refresh is broken writes to the old shard forever, silently.
2. **A fence in the shard (chosen)**: a `BEFORE` trigger on every tenant table rejects the tenant's writes once it
   moved (SQLSTATE `EP001`) or while it is frozen (`EP002`). A stale router fails loudly, refreshes its map and
   retries on the new shard. Reads check the fence too (in parallel with the query) and are redirected.
3. Epoch tokens on every statement: every query carries its map epoch and the shard compares. Needs the epoch in
   every shard and in every service's SQL.

## Decision

- **States** PLANNED -> COPYING -> DUAL_WRITE -> VERIFYING -> CUTOVER -> CLEANUP -> DONE, and ABORTING -> ABORTED
  from any state before the directory flip. Every change is a guarded transition in the directory with a history row
  (operator, lease token, detail).
- **Leases with fencing tokens** for the migrator workers; every directory write, the flip included, checks the token.
- **The changelog is a queue**, not a cursor: a transaction with a lower seq can commit after a higher one.
- **Verification** in SQL: count, `sum` and `bit_xor` of `hashtextextended(row as jsonb text)` per table (jsonb text is
  canonical; timestamps in UTC). While writes go on, a mismatch is narrowed to keys and each key is re-checked: a key
  whose change is still in the changelog is in flight, anything else is a real difference. The migrator never repairs
  a difference it cannot explain: back to DUAL_WRITE, then ABORT after `VERIFY_MAX_RETRIES`.
- **Cutover** in idempotent sub-steps (freezing fence, wait for running writers, drain, exact verification, remove an
  old fence on the target, directory flip, moved fence, capture off). Over `CUTOVER_MAX_FREEZE_MS` or a final
  mismatch: unfreeze, back to DUAL_WRITE. The routers retry `EP002` for `FREEZE_RETRY_MS` (5 s), longer than the
  freeze bound (2 s), so a cutover is a latency blip, not an error.
- **Abort is refused after the flip**: the tenant lives on the target; going back is a reverse migration.
- **Safety period** (`MIGRATION_SAFETY_PERIOD_MS`, 1 h): the source copy is deleted only after it, in batches. The
  moved fence stays until the tenant moves back to that shard, whose cutover removes it.
- The migrator's own writes pass the fence with a transaction-local `ep.fence_bypass`.

## Consequences

- No service changed its SQL: `TenantDb.withTx`/`retryFenced` and the router handle `EP001`/`EP002`; the rule
  engine regroups a fenced shard's writes by the refreshed placements.
- Cost on every tenant write: the capture trigger's fast path (~8 us/row, measured in 6a) and the fence lookup
  (one primary-key probe of a tiny table). Reads pay one extra lookup in parallel.
- Measured (docs/generated/migration-cutover.json): freeze, zero lost and zero duplicated under writes from three
  routers, a stale router corrected by the fence, and without the fence its writes land on the old shard.
- Writers must run READ COMMITTED (all services do): each statement then sees a fence committed after its transaction
  began. A REPEATABLE READ writer whose snapshot predates the fence would not see it.
- Kept out: moving many tenants in one plan and choosing which ones (step 9), hot-tenant handling (step 8).
