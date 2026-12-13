# Runbook: moving a tenant between shards (S6-F6)

**What it is:** `services/tenant-migrator` (:8100) moves one tenant's rows from its shard (source) to another (target)
while the tenant keeps working. Migrations live in the directory (`tenant_migrations`, every state change in
`migration_transitions`). Design: [ADR 0025](../adr/0025-tenant-migration-and-fencing.md); overview:
[sharding strategy](../sharding-strategy.md#moving-a-tenant).

```bash
make migrate-tenant TENANT=t1 TO=s3                  # plan it (PLANNED); or PUT /v1/admin/tenants/t1/override
make migrate-tenant-status [ID=m_...]                # state, progress, error, history
curl -s localhost:8100/debug/stats                   # what this migrator is working on, its knobs
cd services/tenant-migrator && node dist/cli.js abort <id> --reason "..."
cd services/tenant-migrator && node dist/cli.js resume <id>
```

Dashboard: Grafana *EventPulse Stage 6 - Tenant migration* (`infra/observability/dashboards/stage-6/migration.json`).

## What each state means

| State | What happens | Tenant traffic | Abort? |
| --- | --- | --- | --- |
| PLANNED | target checked empty, capture ON on the source, running writers waited for | source | yes |
| COPYING | one snapshot, keyset batches upserted on the target (`MIGRATION_ROWS_PER_S`) | source | yes |
| DUAL_WRITE | the changelog replayed on the target until caught up (`CATCHUP_MAX_ROWS` for `CATCHUP_STABLE_MS`); `MIGRATION_HOLD_AT=DUAL_WRITE` keeps it here | source | yes |
| VERIFYING | counts + checksums per table on both sides; differences narrowed to keys | source | yes |
| CUTOVER | freeze (writes get `EP002`, retried by every router), drain, exact verification, directory flip, moved fence (`EP001`) | paused <= `CUTOVER_MAX_FREEZE_MS`, then target | only before the flip |
| CLEANUP | waits `MIGRATION_SAFETY_PERIOD_MS` (1 h), then deletes the source copy in batches | target | no |
| DONE | the source holds only the moved fence | target | - |
| ABORTING -> ABORTED | capture off, changelog cleared, freeze lifted, target rows deleted | source | - |

## Start and watch

1. Pick the target: `make shards-show` (active, room). Plan it: `make migrate-tenant TENANT=<t> TO=<shard>`.
2. Watch `ep_migration_state` and the changelog lag on the dashboard, or `make migrate-tenant-status ID=<id>`.
3. A held migration (`MIGRATION_HOLD_AT=DUAL_WRITE`, e.g. to cut over in a quiet hour): restart the migrator without
   the knob; it verifies and cuts over on its own.
4. After DONE: `tenant_fence` on the source shows `moved`; the placement (`make shards-show`) shows the target.

## Stuck

Alert `MigrationStuck` (30 min in PLANNED, COPYING, VERIFYING, CUTOVER or ABORTING).

- `make migrate-tenant-status ID=<id>`: `error` holds the last handler failure; the migration is retried after
  `MIGRATION_RETRY_MS`. Typical: a shard down (wait), "target already holds rows" (abort, it cleans them, plan again),
  "write transactions running since capture started did not end" (a long transaction on the source: find it in
  `pg_stat_activity` and end it).
- No migrator running: start one (`node --env-file=.env dist/main.js`). It claims the migration when the old lease
  expires (`MIGRATION_LEASE_MS`).
- `resume <id>` clears the error and frees the lease at once.

## Mismatch

Alert `MigrationVerificationMismatch`: verification found rows that differ and are NOT pending changes.

- The migration went back to DUAL_WRITE (`progress.verify_failures`), and aborts after `VERIFY_MAX_RETRIES` (3).
  `progress.last_verify` and `error` list the tables and up to 20 keys with both sides' row hashes.
- Compare one key by hand on both shards (`make psql-shard SHARD=<s>`):
  `SELECT to_jsonb(x) FROM <table> x WHERE <pk> = ...`. Causes seen: a row written on the target by hand or by a
  stale process without the fence, a schema difference between shards (`make shard-parity-test`).
- The migrator never repairs a difference it cannot explain. After the abort the target is clean: fix the cause and
  plan again.

## Freeze

Alerts `MigrationFreezeLong`, `MigrationCutoverBackingOff`.

- The freeze = freezing fence -> directory flip (`ep_migration_freeze_seconds`, `progress.freeze_ms`). Writes of the
  tenant wait meanwhile (routers retry `EP002` for 5 s; admin-api answers 503 `tenant_migrating` after that).
- Over `CUTOVER_MAX_FREEZE_MS` the cutover unfreezes and returns to DUAL_WRITE (`progress.freeze_exceeded`; aborts
  after `VERIFY_MAX_RETRIES`). Causes: a big changelog at freeze time (verification started too early: raise
  `CATCHUP_STABLE_MS`), a long write transaction on the source (the freeze waits for it), slow shards.

## Fenced

Alert `FencedWritesAfterCutover`: a service keeps hitting the moved fence on the old shard.

- Each hit costs one failed attempt and a map refresh, then succeeds on the target. A process that keeps hitting it
  does not keep its map: compare `ep_shard_map_epoch` across services, check its directory connection
  (`ShardMapStale`), restart it.
- `ep_fenced_writes_total{reason="moved_read"}`: stale reads redirected (same cause).

## Abort

`node dist/cli.js abort <id> --reason "..."` (or `POST /migrations/<id>/abort`). Allowed until the directory flip;
afterwards it answers 409: the tenant lives on the target. The abort is a lease takeover; a migrator finishes it
(ABORTING -> ABORTED): capture off, changelog cleared, a freeze lifted, the tenant's target rows deleted.

## Rolling back after a cutover

Plan the reverse move: `make migrate-tenant TENANT=<t> TO=<old source>`. The old source still has the tenant's moved
fence (and, before CLEANUP ran, its old copy, which the target check reports: wait for CLEANUP / DONE first). The
reverse cutover removes that fence before its flip and fences the shard it leaves.

## Rebalance

Step 9 (S6-F9): a rebalance plan is a set of tenant migrations run in batches by the **rebalancer** (one leader
among the tenant-migrators, directory lease `rebalancer`). Plans and their migrations live in the directory
(`rebalance_plans`, `tenant_migrations.plan_id`); one plan is open at a time.

| Plan | Moves | At the end |
| --- | --- | --- |
| `make rebalance ARGS="add-shard --shard s4"` | the tenants the ring with s4 gives to s4 (~ weight(s4) / total), pinned tenants excluded | s4 `active`: the ring places new tenants on it |
| `make rebalance ARGS="drain-shard --shard s2"` | every tenant of s2, to its override or its owner on the ring without s2 (refused while a tenant is pinned TO s2) | s2 marked `draining` at the start (no new tenants), `retired` when empty |
| `make rebalance ARGS="rebalance"` | every tenant whose override or ring position is not its placement (bootstrapped tenants, pins) | nothing |

Options: `--batch 5` (tenants per batch), `--parallel 2` (moving at once), `--prefix x` (only tenants whose id starts
with it), `--plan-only` (PLANNED; `start` later). Watch: `make rebalance ARGS="show [--plan rb_...]"`, the migration
dashboard's "Rebalance plans" row, `GET :8100/rebalancer`.

**Guard rails.** Before each batch the rebalancer evaluates `REBALANCE_GUARDS` (default: ingest p99 <= 1 s, ingest
5xx ratio <= 5 %, core replica lag <= 5 s, shard transaction p99 <= 0.5 s; an empty answer passes). One over its bound
-> the plan is `PAUSED` with `paused_reason guard:<name>` (`totals.last_pause` has the value); the tenants moving
finish, nothing more is released. Alert `RebalancePlanPaused` after 10 minutes. Once the cause is gone:
`make rebalance ARGS="resume --plan rb_..."` (the guards are checked again before the next batch). `pause` does the
same by hand.

**Interruption.** Nothing to do: the plan stays `RUNNING` in the directory. A killed migrator's rebalancer lease
expires (`REBALANCE_LEASE_MS`) and the next tenant-migrator (or the restarted one) continues the plan; its migrations
are claimed again when their leases expire, each from its own state (sections above). Measured:
`docs/reports/stage-6-rebalance.md`.

**Abort.** `make rebalance ARGS="abort --plan rb_..."`: the plan is `ABORTED`, every migration of it before its
directory flip is aborted (target copy removed), the ones past the flip are **kept** (those tenants live on their new
shard: a placement like any other). An aborted add-shard leaves the new shard `spare` but holding the kept tenants:
`drain-shard` it to move them back, or start a new add-shard plan, which finishes the job.

## Manual recovery

Every sub-step is idempotent; restarting the migrator is always the first move. If you must act by hand:

| Situation | Check | Fix |
| --- | --- | --- |
| tenant frozen, no migration in CUTOVER | `SELECT * FROM tenant_fence WHERE tenant_id = '<t>'` on the source: `freezing` | `DELETE FROM tenant_fence WHERE tenant_id = '<t>' AND state = 'freezing'` |
| directory says target, source has no moved fence | placement vs `tenant_fence` | restart the migrator (CUTOVER after the flip writes it), or insert `('<t>', 'moved', '<target>', <epoch>, '<id>')` |
| capture left on for a tenant without a migration | `SELECT * FROM migration_capture` | `DELETE FROM migration_capture WHERE tenant_id = '<t>'; DELETE FROM migration_changelog WHERE tenant_id = '<t>'` |

## Experiment knobs (never in production)

- `MIGRATION_CAPTURE=off`: writes during the copy are lost on the target (6a test).
- `MIGRATION_FENCING=off`: no freeze and no moved fence; a router with a stale map writes to the old shard after the
  cutover, and CLEANUP deletes those rows (6b test, `docs/generated/migration-cutover.json`).

## On Kubernetes (Stage 7)

The `make` targets above talk to the compose host ports. Against the k3d cluster (or the cloud, with its context) the
same checks are:

| Compose | Kubernetes |
| --- | --- |
| make migrate-tenant / rebalance (shard-migrator) | as a one-off pod of the shard-migrator image (see redis-add-node); tenant-migrator itself runs as `deploy/tenant-migrator` |
| make psql-shard | `kubectl --context k3d-eventpulse -n ep-data exec -it pg-shard-2-0 -c postgres -- psql -U eventpulse -d eventpulse` |
| make shards-show | the shard-migrator `shards show` as a one-off pod, or admin-api `GET /v1/admin/shards` through a port-forward |

Logs of any service: `kubectl --context k3d-eventpulse -n ep-app logs deploy/<service> --tail 200`, or Loki `{service="<service>"}` in Grafana.
