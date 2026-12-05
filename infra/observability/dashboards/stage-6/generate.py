#!/usr/bin/env python3
"""Stage 6 dashboards, one per step that adds metrics (step 1: pgbouncer, step 2a/2b: replica, step 3b: partitions,
step 5a: ring, step 5b/5c: shards, step 6a/6b: migration, step 8: skew).

Same rendering as stage-5/generate.py (Grafana 13, schemaVersion 39, datasource uid "prometheus"), reused from there so
both stages look alike; tags say stage-6. Imported by hand like the other stage JSONs:
    python3 infra/observability/dashboards/stage-6/generate.py
"""
import importlib.util
import json
from pathlib import Path

HERE = Path(__file__).parent
_spec = importlib.util.spec_from_file_location("stage5_generate", HERE.parent / "stage-5" / "generate.py")
_s5 = importlib.util.module_from_spec(_spec)
# stage-5/generate.py writes its own JSONs when executed; import only its helpers.
_src = (HERE.parent / "stage-5" / "generate.py").read_text()
_helpers = _src.split('\nING = ')[0]
exec(compile(_helpers, str(HERE.parent / "stage-5" / "generate.py"), "exec"), _s5.__dict__)
q, p99, p50 = _s5.q, _s5.p99, _s5.p50


def dashboard(uid, title, description, rows):
    d = _s5.dashboard(uid, title, description, rows)
    d["tags"] = ["eventpulse", "stage-6"]
    return d


PGB = '{job="pgbouncer"}'

PGBOUNCER = dashboard("ep-stage6-pgbouncer", "EventPulse Stage 6 - PgBouncer (S6-F3)",
    "Transaction pooling in front of every Postgres: client vs server connections, waiting clients, throughput per "
    "PgBouncer database, and each service's node-postgres pool. docs/postgres-notes.md, ADR 0021. S1 / S2.", [
    ("Clients vs server connections", [
        {"title": "Clients active / waiting per database", "desc": "cl_waiting > 0 = clients queued for a server connection (pool_size reached). They fail after query_wait_timeout (10 s).",
         "targets": [q(f"sum by (database) (pgbouncer_pools_client_active_connections{PGB})", "active {{database}}"), q(f"sum by (database) (pgbouncer_pools_client_waiting_connections{PGB})", "waiting {{database}}")]},
        {"title": "Server connections active / idle per database", "desc": "What Postgres actually sees: bounded by pool_size (+ reserve_pool_size).",
         "targets": [q(f"sum by (database) (pgbouncer_pools_server_active_connections{PGB})", "active {{database}}"), q(f"sum by (database) (pgbouncer_pools_server_idle_connections{PGB} + pgbouncer_pools_server_used_connections{PGB})", "idle {{database}}")]},
        {"title": "Longest client wait (s)", "unit": "s", "desc": "SHOW POOLS maxwait: how long the oldest waiting client has waited.",
         "targets": [q(f"max by (database) (pgbouncer_pools_client_maxwait_seconds{PGB})", "{{database}}")]},
        {"title": "Client connections vs server connections (all databases)", "desc": "The multiplexing ratio: many clients, few servers.",
         "targets": [q(f"sum(pgbouncer_used_clients{PGB})", "clients"), q(f"sum(pgbouncer_used_servers{PGB})", "servers")]},
    ]),
    ("Throughput and time", [
        {"title": "Transactions and queries per database (/s)", "unit": "ops",
         "targets": [q(f"sum by (database) (rate(pgbouncer_stats_totals_sql_transactions_pooled_total{PGB}[1m]))", "tx {{database}}"), q(f"sum by (database) (rate(pgbouncer_stats_totals_queries_pooled_total{PGB}[1m]))", "queries {{database}}")]},
        {"title": "Average client wait per transaction (ms)", "unit": "ms", "desc": "Time clients spent waiting for a server connection, per pooled transaction.",
         "targets": [q(f"1000 * sum by (database) (rate(pgbouncer_stats_totals_client_wait_seconds_total{PGB}[1m])) / clamp_min(sum by (database) (rate(pgbouncer_stats_totals_sql_transactions_pooled_total{PGB}[1m])), 1e-9)", "{{database}}")]},
        {"title": "Average transaction time on the server (ms)", "unit": "ms",
         "targets": [q(f"1000 * sum by (database) (rate(pgbouncer_stats_totals_server_in_transaction_seconds_total{PGB}[1m])) / clamp_min(sum by (database) (rate(pgbouncer_stats_totals_sql_transactions_pooled_total{PGB}[1m])), 1e-9)", "{{database}}")]},
        {"title": "Server parses vs client parses (/s)", "desc": "Protocol-level prepared statements (max_prepared_statements): server parses > client parses = statements re-prepared on new server connections.",
         "targets": [q(f"sum(rate(pgbouncer_stats_totals_client_parses_total{PGB}[1m]))", "client"), q(f"sum(rate(pgbouncer_stats_totals_server_parses_total{PGB}[1m]))", "server")]},
    ]),
    ("Service pools (packages/pg) and Postgres", [
        {"title": "node-postgres pool clients by state", "desc": "ep_pg_pool_clients: waiting > 0 = the service's own pool (max) is the bottleneck, before PgBouncer.",
         "targets": [q("sum by (job, pool, state) (ep_pg_pool_clients)", "{{pool}} {{state}}")]},
        {"title": "Postgres backends by state (core)", "desc": "pg_stat_activity through postgres-exporter: stays near the PgBouncer pool sizes however many service processes run.",
         "targets": [q('sum by (state) (pg_stat_activity_count{job="postgres", datname=~"eventpulse.*"})', "{{state}}")]},
    ]),
])

CORE = 'server=~"postgres(-replica)?:5432"'

REPLICA = dashboard("ep-stage6-replica", "EventPulse Stage 6 - Core read replica and failover (S6-F2)",
    "The core pair postgres / postgres-replica: who is primary, lag in seconds (heartbeat) and bytes (WAL), slot WAL, "
    "replay conflicts, the services' own lag probe. scripts/pg-failover.sh, docs/runbooks/failover.md. S3.", [
    ("Roles", [
        {"title": "Primary / standby per node", "type": "stat", "w": 8, "desc": "ep_pg_replica_in_recovery: 0 = primary, 1 = standby. Two zeros = split brain (alert CoreSplitBrain).",
         "targets": [q(f"ep_pg_replica_in_recovery{{{CORE}}}", "{{server}}")]},
        {"title": "Standbys streaming", "type": "stat", "w": 8, "desc": "Connected standbys of the current primary (ReplicaNotStreaming when 0).",
         "targets": [q('sum(ep_pg_replication_streaming{state="streaming"}) or vector(0)', "streaming")]},
        {"title": "Heartbeat age per node (s)", "w": 8, "unit": "s", "desc": "now() - replication_heartbeat.ts on each node. Primary ~ the write interval (1 s); a rising primary age = nobody writes it (ReplicationHeartbeatStale).",
         "targets": [q(f"ep_pg_heartbeat_age_seconds{{{CORE}}}", "{{role}} {{server}}")]},
    ]),
    ("Lag", [
        {"title": "Replica lag, seconds (heartbeat)", "unit": "s", "desc": "ep:pg_replica_lag_seconds = replica heartbeat age - primary heartbeat age. ReplicaLagHigh above 5 s for 2 min.",
         "targets": [q("ep:pg_replica_lag_seconds", "{{server}}")]},
        {"title": "Replica lag, bytes (WAL sent but not replayed)", "unit": "bytes",
         "targets": [q("ep:pg_replica_lag_bytes", "{{application_name}}")]},
        {"title": "pg_stat_replication write / replay lag (s)", "unit": "s", "desc": "Measured by Postgres when WAL is applied; 0 when idle and caught up.",
         "targets": [q("max by (application_name) (ep_pg_replication_replay_lag_seconds)", "replay {{application_name}}"), q("max by (application_name) (ep_pg_replication_write_lag_seconds)", "write {{application_name}}")]},
        {"title": "Lag seen by the services (app-side probe, s)", "unit": "s", "desc": "ep_pg_replica_observed_lag_seconds: what the read router compares with REPLICA_MAX_LAG_MS (step 2b). probe_up 0 = probe failing or the replica URL reaches a primary.",
         "targets": [q("max by (service) (ep_pg_replica_observed_lag_seconds)", "{{service}}"), q("min by (service) (ep_pg_replica_probe_up)", "probe up {{service}}")]},
    ]),
    ("Read routing (step 2b)", [
        {"title": "Reads by target and reason (/s)", "unit": "reqps", "stack": True, "desc": "ep_pg_read_route_total: replica ok = served by the replica; primary with lag / probe_down / no_replica = the replica was skipped; min_version / not_found / rejected / replica_error = the replica answered but the primary was read instead.",
         "targets": [q("sum by (target, reason) (rate(ep_pg_read_route_total[1m]))", "{{target}} {{reason}}")]},
        {"title": "Share of tolerant reads served by the replica", "unit": "percentunit",
         "targets": [q('sum by (service) (rate(ep_pg_read_route_total{class="tolerant",target="replica"}[5m])) / clamp_min(sum by (service) (rate(ep_pg_read_route_total{class="tolerant"}[5m])), 1e-9)', "{{service}}")]},
        {"title": "Freshness fallbacks by route (/min)", "w": 24, "desc": "The replica answered, but older than the caller needed (min_version), nothing for a lookup of something just created (not_found), refused by the call site (rejected), or failed (replica_error).",
         "targets": [q('60 * sum by (route, reason) (rate(ep_pg_read_route_total{reason=~"min_version|not_found|rejected|replica_error"}[5m]))', "{{route}} {{reason}}")]},
    ]),
    ("Slots and conflicts", [
        {"title": "WAL retained by each slot", "unit": "bytes", "desc": "Alert ReplicationSlotWalRetainedHigh above 1 GiB; the slot is invalidated at max_slot_wal_keep_size (4 GB).",
         "targets": [q("max by (slot_name) (pg_replication_slots_pg_wal_lsn_diff)", "{{slot_name}}")]},
        {"title": "Replica queries cancelled by replay (/min)", "desc": "pg_stat_database_conflicts on the standby: snapshot = vacuum removed rows a replica query needed (hot_standby_feedback off).",
         "targets": [q(f"60 * rate(ep_pg_replica_conflicts_snapshot{{{CORE}}}[5m])", "snapshot {{server}}"), q(f"60 * rate(ep_pg_replica_conflicts_lock{{{CORE}}}[5m])", "lock {{server}}"), q(f"60 * rate(ep_pg_replica_conflicts_bufferpin{{{CORE}}}[5m])", "bufferpin {{server}}")]},
    ]),
])

PARTITIONS = dashboard("ep-stage6-partitions", "EventPulse Stage 6 - Time partitions (S6-F1)",
    "services/partition-maint: partitions per table and database, coverage ahead, DEFAULT rows, retention drops and "
    "what blocked them, DDL time. docs/runbooks/partition-maint.md, ADR 0022. S4.", [
    ("Coverage", [
        {"title": "Coverage ahead per table (days)", "desc": "How far ahead of now partitions exist without a gap. Alert PartitionCoverageLow below 2 days.",
         "targets": [q("min by (db, table) (ep_partition_future_coverage_seconds) / 86400", "{{db}} {{table}}")]},
        {"title": "Rows in DEFAULT", "desc": "Should be 0: rows of a period that had no partition. The next pass moves them out (PartitionDefaultHasRows after 30 min).",
         "targets": [q("max by (db, table) (ep_partition_default_rows)", "{{db}} {{table}}")]},
        {"title": "Partitions per table", "targets": [q("max by (db, table) (ep_partition_count)", "{{db}} {{table}}")]},
        {"title": "Last successful pass (s ago)", "unit": "s", "targets": [q("time() - max by (db) (ep_partition_maint_last_success_timestamp)", "{{db}}")]},
    ]),
    ("Retention and DDL", [
        {"title": "Partition DDL per hour (op, result)", "desc": "create / split (DEFAULT repair) / detach / drop; result locked = another instance had the table or lock_timeout hit.",
         "targets": [q("sum by (op, result) (increase(ep_partition_ops_total[1h]))", "{{op}} {{result}}")]},
        {"title": "Expired partitions kept, by reason (per hour)", "desc": "unpublished_rows (outbox), unreplayed_dead_letters (dlq_meta), lock_timeout, detached_not_expired.",
         "targets": [q("sum by (db, table, reason) (increase(ep_partition_retention_skipped_total[1h]))", "{{db}} {{table}} {{reason}}")]},
        {"title": "DDL duration p99", "unit": "s", "targets": [q(p99("ep_partition_ddl_duration_seconds", "op", "15m"), "{{op}}")]},
        {"title": "Bytes per table (sum of partitions)", "unit": "bytes", "targets": [q("sum by (db, table) (ep_partition_bytes)", "{{db}} {{table}}")]},
    ]),
])

RING = dashboard("ep-stage6-ring", "EventPulse Stage 6 - Redis rings (S6-F5)",
    "packages/redis-ring: limiter buckets (ring limiter, redis-rl-*) and cache L2 (ring cache, redis-cache-*) placed by the "
    "hash ring. Spread, membership epochs per process, reshard windows and what moved. docs/runbooks/redis-add-node.md, ADR 0023. S5, S6.", [
    ("Spread and membership", [
        {"title": "Keys routed per node (ops/s)", "desc": "ep_ring_lookups_total: requests sent to each node. Even spread = the ring is balanced for this traffic (hot tenants show up here).",
         "targets": [q("sum by (ring, node) (rate(ep_ring_lookups_total[1m]))", "{{ring}} {{node}}")]},
        {"title": "Membership epoch per process", "desc": "Every process should show the same epoch per ring within RING_POLL_MS of a change; a lagging process is membership skew.",
         "targets": [q("ep_ring_epoch", "{{ring}} {{instance}} {{job}}")]},
        {"title": "Reshard window open", "desc": "1 while a process keeps the previous ring (RING_DUAL_READ_WINDOW_MS after a change).",
         "targets": [q("max by (ring) (ep_ring_reshard_window_active)", "{{ring}}")]},
        {"title": "Membership offers (per 5 min)", "desc": "applied / same / stale / conflict (same epoch, other fingerprint: a membership edited without an epoch bump) / invalid.",
         "targets": [q("sum by (ring, result) (increase(ep_ring_membership_changes_total[5m]))", "{{ring}} {{result}}")]},
        {"title": "Keys per node (redis-exporter)", "desc": "DBSIZE of every ring node (job redis-ring).",
         "targets": [q('sum by (instance) (redis_db_keys{job="redis-ring"})', "{{instance}}")]},
        {"title": "Memory per node (redis-exporter)", "unit": "bytes",
         "targets": [q('redis_memory_used_bytes{job="redis-ring"}', "{{instance}}")]},
    ]),
    ("State that moves", [
        {"title": "Limiter state moved on first touch (per min)", "desc": "dual-read / drain: migrated (state carried over), present (new owner already had it), absent (nothing to move), error.",
         "targets": [q("sum by (ring, result) (increase(ep_limiter_state_migrated_total[1m]))", "{{ring}} {{result}}")]},
        {"title": "Limiter state resets (per min)", "desc": "A moved tenant starting with a full bucket: moved_no_state (strategy immediate) or migrate_error. Each one is at most one extra burst.",
         "targets": [q("sum by (ring, reason) (increase(ep_limiter_state_reset_total[1m]))", "{{ring}} {{reason}}")]},
        {"title": "Cache L2 reshard fallback (per min)", "desc": "A miss on the new owner read on the previous owner: hit (adopted), miss, stale (older than the version floor, not served), error.",
         "targets": [q("sum by (result) (increase(ep_cache_l2_reshard_fallback_total[1m]))", "{{result}}")]},
        {"title": "Reshard traffic per node (ops/s)", "desc": "migrate_take / migrate_restore (limiter first touch).",
         "targets": [q("sum by (ring, node, op) (rate(ep_redis_shard_ops_total[1m]))", "{{ring}} {{node}} {{op}}")]},
        {"title": "Keys left on draining nodes", "desc": "ep_ring_drain_keys_remaining: the node can be removed at 0 (shard-migrator ring drain --move --remove does it).",
         "targets": [q("max by (ring, node) (ep_ring_drain_keys_remaining)", "{{ring}} {{node}}")]},
        {"title": "Limiter breaker (worst node)", "desc": "0 closed, 1 half-open, 2 open. Per node in /debug and /readyz (breakers).",
         "targets": [q("max by (limiter) (ep_ratelimit_breaker_state)", "{{limiter}}")]},
    ]),
])

SHARDS = dashboard("ep-stage6-shards", "EventPulse Stage 6 - Shard directory and routing (S6-F5)",
    "pg-directory and packages/shard-router: the map epoch every process routes with, how fresh its map is, refreshes "
    "(event / poll / miss), routing per shard and errors. Step 5c adds tenant traffic per shard and scatter-gather. "
    "docs/shard-directory.md.", [
    ("Map", [
        {"title": "Map epoch per process", "desc": "Every router should show the directory's epoch within the event path (~30 ms measured) or SHARD_MAP_POLL_MS. Alert RouterEpochSkew (step 8).",
         "targets": [q("ep_shard_map_epoch", "{{job}} {{instance}} {{service}}")]},
        {"title": "Map age (s since the directory confirmed it)", "unit": "s", "desc": "Grows while the directory is down: routing continues from cache, new tenants get 503. Alert ShardMapStale above 60 s.",
         "targets": [q("max by (job, instance, service) (ep_shard_map_age_seconds)", "{{job}} {{instance}} {{service}}")]},
        {"title": "Map refreshes (per 5 min)", "desc": "trigger start | event | poll | miss | manual, result ok | error | stale.",
         "targets": [q("sum by (trigger, result) (increase(ep_shard_map_refresh_total[5m]))", "{{trigger}} {{result}}")]},
        {"title": "Directory outbox unpublished", "desc": "config.changed kind=shard_map | ring waiting for the directory relay (:8023).",
         "targets": [q('max by (job, instance) (ep_outbox_unpublished{instance=~".*8023"})', "{{instance}}")]},
    ]),
    ("Routing", [
        {"title": "Routings per shard (per s)", "desc": "ep_shard_route_total by shard and pool kind (txn | session | read).",
         "targets": [q("sum by (shard, kind) (rate(ep_shard_route_total[1m]))", "{{shard}} {{kind}}")]},
        {"title": "Routing errors (per 5 min)", "desc": "not_placed (a tenant without a placement), unknown_shard, directory_unavailable (a miss or a placement while the directory is down).",
         "targets": [q("sum by (reason) (increase(ep_shard_route_errors_total[5m]))", "{{reason}}")]},
        {"title": "Directory writes (per 5 min)", "desc": "admin-api: tenant creation, shard register / patch, overrides (ep_admin_writes_total).",
         "targets": [q('sum by (kind, outcome) (increase(ep_admin_writes_total{kind=~"tenant|shard|override"}[5m]))', "{{kind}} {{outcome}}")]},
        {"title": "Directory database connections", "desc": "pg-directory backends (postgres-exporter-stage6).",
         "targets": [q('sum by (datname) (pg_stat_database_numbackends{datname=~"directory.*"})', "{{datname}}")]},
    ]),
    ("Outbox per shard and scatter-gather (5c)", [
        {"title": "Outbox unpublished per database", "desc": "One relay leader per database (directory, s1, s2, ...): a stuck shard shows here alone.",
         "targets": [q("max by (db) (ep_outbox_unpublished)", "{{db}}")]},
        {"title": "Oldest unpublished per database (s)", "unit": "s",
         "targets": [q("max by (db) (ep_outbox_oldest_unpublished_age_seconds)", "{{db}}")]},
        {"title": "Relay leader per database", "desc": "Exactly one relay process should be leader for each database.",
         "targets": [q("sum by (db) (ep_outbox_relay_is_leader)", "{{db}}")]},
        {"title": "Scatter: per-shard p99 (s)", "unit": "s", "desc": "One shard's part of a cross-tenant admin read; result timeout / error = that shard missed.",
         "targets": [q(p99("ep_scatter_shard_duration_seconds", "shard", "15m"), "{{shard}}")]},
        {"title": "Scatter: gather p99 (s)", "unit": "s", "desc": "About the slowest shard, capped by timeout_ms.",
         "targets": [q(p99("ep_scatter_gather_duration_seconds", "mode", "15m"), "{{mode}}")]},
        {"title": "Scatter: partial gathers (per 15 min)", "desc": "partial answers (mode partial) or 503 (all-or-error). Alert ScatterGatherPartial.",
         "targets": [q("sum by (mode) (increase(ep_scatter_partial_total[15m]))", "{{mode}}")]},
    ]),
])

MIG = '{job="eventpulse-tenant-migrator"}'

MIGRATION = dashboard("ep-stage6-migration", "EventPulse Stage 6 - Tenant migration (S6-F6)",
    "services/tenant-migrator: migrations by state, the copy, the changelog catch-up, verification, the cutover's "
    "write freeze, the cleanup, and the fences every service's router hits. docs/runbooks/tenant-migration.md, ADR 0025.", [
    ("State and copy", [
        {"title": "Migrations by state", "desc": "ep_migration_state: 1 for the state each migration worked on by this migrator is in.",
         "targets": [q(f"sum by (state) (ep_migration_state{MIG})", "{{state}}")]},
        {"title": "Rows copied (per s) by table", "unit": "ops", "desc": "COPYING: keyset batches upserted on the target (MIGRATION_ROWS_PER_S caps it).",
         "targets": [q(f"sum by (table) (rate(ep_migration_rows_copied_total{MIG}[1m]))", "{{table}}")]},
        {"title": "Changelog lag (rows)", "desc": "DUAL_WRITE: captured changes not applied to the target yet. Verification starts once it stays at CATCHUP_MAX_ROWS for CATCHUP_STABLE_MS.",
         "targets": [q(f"max by (migration) (ep_migration_changelog_lag_rows{MIG})", "{{migration}}")]},
        {"title": "Changelog keys applied (per s)", "unit": "ops",
         "targets": [q(f"sum(rate(ep_migration_changelog_applied_total{MIG}[1m]))", "applied")]},
    ]),
    ("Verification and cutover (6b)", [
        {"title": "Verifications (per 15 min)", "desc": "phase pre (VERIFYING, writes going on) | final (in the freeze); result match | in_flight (differences explained by pending changes) | mismatch (alert MigrationVerificationMismatch).",
         "targets": [q(f"sum by (phase, result) (increase(ep_migration_verify_total{MIG}[15m]))", "{{phase}} {{result}}")]},
        {"title": "Cutover freeze p50 / p99 (s)", "unit": "s", "desc": "The tenant's writes wait (EP002 retries in every router) from the freezing fence to the directory flip. CUTOVER_MAX_FREEZE_MS bounds it.",
         "targets": [q(f"histogram_quantile(0.5, sum by (le) (rate(ep_migration_freeze_seconds_bucket{MIG}[1h])))", "p50"), q(f"histogram_quantile(0.99, sum by (le) (rate(ep_migration_freeze_seconds_bucket{MIG}[1h])))", "p99")]},
        {"title": "Cutovers (per 30 min)", "desc": "flipped | freeze_exceeded | final_mismatch (the last two back off to DUAL_WRITE).",
         "targets": [q(f"sum by (result) (increase(ep_migration_cutover_total{MIG}[30m]))", "{{result}}")]},
        {"title": "Phase duration p99 (s)", "unit": "s",
         "targets": [q(p99("ep_migration_duration_seconds", "phase", "1h"), "{{phase}}")]},
    ]),
    ("Fences and cleanup", [
        {"title": "Fenced writes by service and reason (per 5 min)", "desc": "moved = a stale map hit the old shard (refreshed, retried on the target), frozen = a write waited out a freeze, moved_read = a stale read redirected. Alert FencedWritesAfterCutover.",
         "targets": [q("sum by (job, reason) (increase(ep_fenced_writes_total[5m]))", "{{job}} {{reason}}")]},
        {"title": "Fenced by shard (per 5 min)",
         "targets": [q("sum by (shard, reason) (increase(ep_fenced_writes_total[5m]))", "{{shard}} {{reason}}")]},
        {"title": "Old-shard rows deleted by cleanup (per 5 min)", "desc": "CLEANUP after MIGRATION_SAFETY_PERIOD_MS: the source copy, children first.",
         "targets": [q(f"sum by (table) (increase(ep_migration_cleanup_rows_deleted_total{MIG}[5m]))", "{{table}}")]},
        {"title": "Lease losses and handler errors (per 15 min)", "desc": "A lease loss = another worker or an operator abort took over; handler errors are retried after MIGRATION_RETRY_MS.",
         "targets": [q(f"sum(increase(ep_migration_lease_lost_total{MIG}[15m]))", "lease lost"), q(f"sum by (state) (increase(ep_migration_handler_errors_total{MIG}[15m]))", "error {{state}}")]},
    ]),
    ("Rebalance plans (step 9)", [
        {"title": "Plan tenants by state", "stack": True, "desc": "ep_rebalance_tenants: queued (waiting for their batch), moving, moved (past the directory flip), aborted. From the rebalancer leader.",
         "targets": [q(f"max by (plan, state) (ep_rebalance_tenants{MIG})", "{{plan}} {{state}}")]},
        {"title": "Paused plans", "desc": "ep_rebalance_paused: reason guard:<name> = a guard rail was over its bound before a batch (alert RebalancePlanPaused after 10 min).",
         "targets": [q(f"max by (plan, reason) (ep_rebalance_paused{MIG})", "{{plan}} {{reason}}")]},
        {"title": "Guard rail values", "desc": "ep_rebalance_guard_value at the last batch boundary (REBALANCE_GUARDS; defaults: ingest p99 and 5xx ratio, replica lag, shard tx p99).",
         "targets": [q(f"max by (guard) (ep_rebalance_guard_value{MIG})", "{{guard}}")]},
        {"title": "Rows moved by plans (per min)", "unit": "ops",
         "targets": [q(f"sum(increase(ep_rebalance_rows_moved_total{MIG}[1m]))", "rows")]},
        {"title": "Per-tenant move p50 / p99 (s)", "unit": "s", "desc": "Released by the rebalancer -> directory flip.",
         "targets": [q(f'histogram_quantile(0.5, sum by (le) (rate(ep_rebalance_duration_seconds_bucket{{job="eventpulse-tenant-migrator", scope="tenant"}}[30m])))', "p50"), q(f'histogram_quantile(0.99, sum by (le) (rate(ep_rebalance_duration_seconds_bucket{{job="eventpulse-tenant-migrator", scope="tenant"}}[30m])))', "p99")]},
        {"title": "Rebalancer leader", "type": "stat", "desc": "ep_rebalancer_leader: exactly one tenant-migrator runs the plans.",
         "targets": [q(f"sum(ep_rebalancer_leader{MIG})", "leaders")]},
    ]),
])



def heatmaps(d, titles):
    """Turn the named timeseries panels into heatmaps of their series (one row per series, e.g. per partition)."""
    for p in d["panels"]:
        if p.get("title") in titles:
            p["type"] = "heatmap"
            p["options"] = {"calculate": False, "cellGap": 1, "color": {"mode": "scheme", "scheme": "Oranges", "steps": 64},
                            "yAxis": {"axisPlacement": "left"}, "rowsFrame": {"layout": "auto"}, "legend": {"show": True},
                            "tooltip": {"mode": "single", "yHistogram": False}}
    return d


SKEW = heatmaps(dashboard("ep-stage6-skew", "EventPulse Stage 6 - Skew (S6-F8)",
    "Load piling up on one member of a group that should share it: Kafka partitions, Postgres shards, Redis ring nodes, "
    "and routers on different epochs. Ratios are max / avg over the group (1 = even). Rules in group stage-6-skew; "
    "docs/runbooks/skew.md. The integration tests' processes carry env=\"test\" and are filtered out here.", [
    ("Skew ratios", [
        {"title": "Kafka partition bytes skew by topic", "w": 8, "desc": "ep:kafka_partition_bytes:skew (producer statistics, ingest-api). KafkaPartitionSkewHigh above 2 for 10 min.",
         "targets": [q('ep:kafka_partition_bytes:skew{env=""}', "{{topic}}"), q('ep:kafka_partition_messages:skew{env=""}', "{{topic}} (msgs, broker offsets)")]},
        {"title": "Shard load / tenant skew", "w": 8, "desc": "Load skew over 1.5 with tenant skew under 1.2 = ShardKeyBalancedLoadImbalanced (S11): heavy tenants, not too many.",
         "targets": [q('ep:shard_load:skew{env=""}', "load"), q('ep:shard_tenants:skew{env=""}', "tenants")]},
        {"title": "Ring node skew (ops, keys)", "w": 8, "desc": "ep:ring_node_ops:skew (RingNodeSkewHigh above 2) and ep:ring_node_keys:skew per ring.",
         "targets": [q('ep:ring_node_ops:skew{env=""}', "ops {{ring}}"), q('ep:ring_node_keys:skew{env=""}', "keys {{ring}}")]},
    ]),
    ("Kafka partitions", [
        {"title": "Bytes in per partition (heatmap)", "w": 24, "unit": "Bps", "desc": "ep_ingest_produced_bytes_total per partition of events.raw (every ingest-api). A hot tenant unsalted = one bright row.",
         "targets": [q('sum by (partition) (rate(ep_ingest_produced_bytes_total{env="", topic=~"events.raw.*"}[1m]))', "p{{partition}}")]},
        {"title": "Consumer lag per partition (heatmap)", "w": 24, "desc": "kafka_consumergroup_lag of events.raw, every group (processor, sink-clickhouse ...).",
         "targets": [q('sum by (consumergroup, partition) (kafka_consumergroup_lag{topic=~"events.raw.*"})', "{{consumergroup}} p{{partition}}")]},
        {"title": "Messages in per partition (broker offsets)", "unit": "ops", "desc": "rate(kafka_topic_partition_current_offset): all producers.",
         "targets": [q('sum by (topic, partition) (rate(kafka_topic_partition_current_offset{topic=~"events.raw.*|aggregates.out.*"}[1m]))', "{{topic}} p{{partition}}")]},
        {"title": "Events by tenant class (per s)", "unit": "ops", "stack": True, "desc": "ep_ingest_tenant_class_events_total: hot = salted tenants (the hot list).",
         "targets": [q('sum by (tenant_class) (rate(ep_ingest_tenant_class_events_total{env=""}[1m]))', "{{tenant_class}}")]},
    ]),
    ("Postgres shards", [
        {"title": "Routings per shard (per s)", "unit": "ops", "desc": "ep_shard_route_total of every service (txn | session | read).",
         "targets": [q('sum by (shard) (rate(ep_shard_route_total{env=""}[1m]))', "{{shard}}")]},
        {"title": "Tenants per shard", "desc": "ep_shard_tenants (max over the routers: they report the same map).",
         "targets": [q('max by (shard, state) (ep_shard_tenants{env=""})', "{{shard}} {{state}}")]},
        {"title": "Tenant transaction p99 per shard (s)", "unit": "s", "desc": "ep_shard_tx_duration_seconds: one withTenantTx attempt, connect .. COMMIT.",
         "targets": [q(p99("ep_shard_tx_duration_seconds", "shard", "5m", '{env=""}'), "{{shard}}")]},
        {"title": "Table bytes per database", "unit": "bytes", "desc": "ep_pg_table_bytes (postgres-exporter: partitions folded into their table). postgres = core and s1, pg-shard-N = sN.",
         "targets": [q('sum by (server) (ep_pg_table_bytes{server!~"pg-directory.*"})', "{{server}}")]},
        {"title": "PgBouncer server connections per database", "desc": "Connections per shard database (pgbouncer-exporter).",
         "targets": [q('sum by (database) (pgbouncer_pools_server_active_connections{job="pgbouncer"} + pgbouncer_pools_server_idle_connections{job="pgbouncer"})', "{{database}}")]},
        {"title": "PgBouncer waiting clients per database", "desc": "cl_waiting > 0: that shard's pool is full.",
         "targets": [q('sum by (database) (pgbouncer_pools_client_waiting_connections{job="pgbouncer"})', "{{database}}")]},
    ]),
    ("Redis ring nodes", [
        {"title": "Commands per node (per s)", "unit": "ops", "desc": "redis-exporter, job redis-ring (spares included: they should stay near 0).",
         "targets": [q('sum by (ring, instance) (rate(redis_commands_processed_total{job="redis-ring"}[1m]))', "{{ring}} {{instance}}")]},
        {"title": "Keys per node", "targets": [q('sum by (ring, instance) (redis_db_keys{job="redis-ring"})', "{{ring}} {{instance}}")]},
        {"title": "Memory per node", "unit": "bytes", "targets": [q('redis_memory_used_bytes{job="redis-ring"}', "{{ring}} {{instance}}")]},
        {"title": "Ownership per node (hash space)", "unit": "percentunit", "desc": "ep_ring_ownership_ratio of the write ring; 256 vnodes per weight keeps it within a few % of 1/N.",
         "targets": [q('max by (ring, node) (ep_ring_ownership_ratio{env=""})', "{{ring}} {{node}}")]},
        {"title": "Lookups per node (per s, app side)", "unit": "ops", "desc": "ep_ring_lookups_total: keys the processes routed to each node.",
         "targets": [q('sum by (ring, node) (rate(ep_ring_lookups_total{env=""}[1m]))', "{{ring}} {{node}}")]},
    ]),
    ("Routers and hot tenants", [
        {"title": "Shard map epoch per process", "desc": "RouterEpochSkew when they differ for 2 min.",
         "targets": [q('ep_shard_map_epoch{env=""}', "{{job}} {{instance}} {{service}}")]},
        {"title": "Ring epoch per process", "desc": "RingMembershipSkew when they differ for 5 min.",
         "targets": [q('ep_ring_epoch{env=""}', "{{ring}} {{job}} {{instance}}")]},
        {"title": "Hot tenants (K)", "desc": "ep_hot_tenant_buckets: the hot list as the ingest nodes salt with it (HotTenantDetected).",
         "targets": [q('max by (tenant, source) (ep_hot_tenant_buckets{env=""})', "{{tenant}} ({{source}})")]},
        {"title": "Hot detector decisions (per 5 min)", "desc": "tenant-migrator: salt | unsalt | noop | error | skipped.",
         "targets": [q("sum by (decision) (increase(ep_hot_detect_decisions_total[5m]))", "{{decision}}")]},
    ]),
]), ["Bytes in per partition (heatmap)", "Consumer lag per partition (heatmap)"])

for name, d in [("pgbouncer", PGBOUNCER), ("replica", REPLICA), ("partitions", PARTITIONS), ("ring", RING), ("shards", SHARDS), ("migration", MIGRATION), ("skew", SKEW)]:
    (HERE / f"{name}.json").write_text(json.dumps(d, indent=2) + "\n")
    print(f"wrote {name}.json: {sum(1 for p in d['panels'] if p['type'] != 'row')} panels")
