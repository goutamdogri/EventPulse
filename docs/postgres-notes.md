# Postgres notes (Stage 6)

How the services reach Postgres and what that implies. Sections are added by the Stage 6 steps that build them
(`docs/plans/stage-6-server-build-plan.md`): pooling (step 1), the read replica (step 2a), read routing (step 2b),
partitioning and retention (steps 3a, 3b).

Realism note: every Postgres, PgBouncer and service runs on one machine. Numbers here show mechanisms and relative
behavior, not capacity.

## Pooling: PgBouncer in transaction mode (S6-F3, step 1)

Decision and alternatives: [ADR 0021](adr/0021-pgbouncer-transaction-mode.md).

```
service ──► DATABASE_URL          localhost:6432/<db>           pool_mode=transaction  (all request traffic)
        └─► DATABASE_URL_SESSION  localhost:6432/<db>_session   pool_mode=session      (leader lock, LISTEN only)
tools/pg-migrate, psql ──► DATABASE_URL_DIRECT  localhost:5434/<db>                     (Postgres itself)
```

PgBouncer (`ep-pgbouncer`, :6432) fronts every Postgres:

| PgBouncer database | Postgres | Mode | `pool_size` |
| --- | --- | --- | --- |
| `eventpulse`, `eventpulse_test` | `postgres` (core, shard s1; the current core PRIMARY, step 2a) | transaction | 20 each |
| `eventpulse_session`, `eventpulse_test_session` | `postgres` | session | 6 each |
| `directory`, `directory_test` | `pg-directory` | transaction | 8 each |
| `directory_session`, `directory_test_session` | `pg-directory` | session | 3 each |
| `shard{2,3,4}`, `shard{2,3,4}_test` | `pg-shard-N` (`eventpulse`, `eventpulse_test`) | transaction | 10 each |
| `shard{2,3,4}_session`, `shard{2,3,4}_test_session` | `pg-shard-N` | session | 3 each |

Admin console: `make pgbouncer-admin ARGS="SHOW POOLS"`, `make pgbouncer-pools`. Metrics: job `pgbouncer`
(`pgbouncer_pools_client_waiting_connections`, `pgbouncer_pools_server_active_connections`, `pgbouncer_stats_*`) and,
per service, `ep_pg_pool_clients{pool,state}` / `ep_pg_pool_max{pool}` (packages/pg). Dashboard:
`infra/observability/dashboards/stage-6/pgbouncer.json`.

### Sizing

Postgres does its best work with a few active connections per core; idle connections still cost memory and
snapshot work. PgBouncer's pool sizes bound the server connections per Postgres, whatever the number of clients:

| Postgres | `max_connections` | PgBouncer pools (dev + test) | Reserve (+5 per transaction entry while clients wait) | Left for direct connections |
| --- | --- | --- | --- | --- |
| `postgres` | 100 | 20 + 6 + 20 + 6 = 52 | up to 10 | 38: migrations, the exporter, psql, tests that inspect `pg_locks` |
| `pg-shard-N` | 60 | 10 + 3 + 10 + 3 = 26 | up to 10 | 24 |
| `pg-directory` | 60 | 8 + 3 + 8 + 3 = 22 | up to 10 | 28 |

Clients are cheap: `max_client_conn = 2000`. A client that cannot get a server connection waits up to
`query_wait_timeout = 10 s` and then fails, which shows pool starvation as errors and `cl_waiting`, not as a hang.
`pool_size` per entry is the knob S1 sweeps.

### Compatibility list (transaction mode)

Every row was found in this codebase or proved by `tests/sharding/test/pgbouncer.int-spec.ts`
(`make sharding-int`). `tests/sharding/test/pgbouncer-lint.spec.ts` (`make test`) keeps the broken patterns out.

| Pattern | What happens in transaction mode | Where it was | Fix |
| --- | --- | --- | --- |
| `statement_timeout` (or `options`, `lock_timeout`...) as a connection option | node-postgres sends it as a startup parameter; PgBouncer refuses the connection: `unsupported startup parameter` (tested) | `services/admin-api/src/db.module.ts` | `packages/pg` never sends one. Transactions: `SET LOCAL statement_timeout` (`withTx`, admin-api `TenantWriteService`). Reads: client-side `query_timeout`. PgBouncer `query_timeout = 30 s` as server backstop. Lint rule |
| Session advisory lock for leader election (`pg_try_advisory_lock` outside a transaction) | The lock stays on the server connection after the statement; PgBouncer gives that connection to other clients, which then also "hold" the lock (two leaders, tested); the original client's liveness check (`SELECT 1`) may run on another connection; the lock outlives the client | `packages/outbox/src/relay.ts`, `services/rule-engine/src/store.ts` | Session pool (`<db>_session`): the relay takes its leader client from `sessionPool`, the rule engine's `LeaderLock` connects to `DATABASE_URL_SESSION`. Lint rule: session advisory locks only in these two files |
| A crashed session client's lock | In session mode PgBouncer reuses the server connection; without a reset the lock (and LISTEN) would survive the client | (PgBouncer config) | `server_reset_query = DISCARD ALL` (session pools only): a killed leader's lock is released and a standby takes over (tested; outbox e2e kill test passes) |
| `LISTEN outbox_new` | The LISTEN is registered on a server connection the client no longer owns: notifications are lost | `packages/outbox/src/relay.ts` | LISTEN client from the session pool. `NOTIFY` (inside the writer's transaction) works through the transaction pool (tested) |
| Session `SET` (no `LOCAL`) | Stays on the server connection and leaks to the next client (tested with `search_path`). `application_name` is the exception: PgBouncer tracks it and re-applies each client's own | none found | Only `SET LOCAL`. Lint rule against session `SET` / `RESET` |
| Named (protocol-level) prepared statements | Work with `max_prepared_statements > 0` (PgBouncer >= 1.21 prepares them on whichever server connection the client gets); with `0` they fail with `prepared statement "..." does not exist` (both tested) | none used today | Keep `max_prepared_statements = 200`; S2 flips it to 0 |
| A client idle inside a transaction | Pins a server connection for as long as it idles: with a small pool, everyone else waits | possible in any service after a bug | `idle_transaction_timeout = 30 s` disconnects it (tested with 1 s) |
| Temp tables, `WITH HOLD` cursors | Session objects: gone or visible to others | none found | Lint rule |
| Migrations (node-pg-migrate) | Hold a session advisory lock for the whole run | `tools/pg-migrate` | `DATABASE_URL_DIRECT` (`-d DATABASE_URL_DIRECT`); the shard and directory runner use direct ports too |
| `pg_stat_activity.application_name` lookups (tests) | `application_name_add_host` would append the client address | `tests/stream/test/checkpoint-atomicity.e2e-spec.ts` | `application_name_add_host = 0` |
| `pg_terminate_backend` of a service's backend (tests) | Kills a PgBouncer server connection; the client in that transaction gets an error and retries (unchanged behavior, tested by checkpoint atomicity) | tests | none needed |

### Which services use what

| Component | Request pool (transaction) | Session pool | Direct |
| --- | --- | --- | --- |
| admin-api | yes (`queryTimeoutMs` = `PG_STATEMENT_TIMEOUT_MS`, `SET LOCAL` in writes) | | |
| outbox-relay | yes (claim, publish, backlog) | leader lock + LISTEN (2 clients) | |
| rule-engine | yes | leader lock (1 client) | |
| notifier, processor, sink-clickhouse | yes | | |
| ingest-api, query-api (config / API key cache origin) | yes (`packages/config-invalidator`) | | |
| tools/pg-migrate | | | yes |
| tools (dlq-replay, processor-reset, audit) | whatever `DATABASE_URL` they get (both work) | | |

## The read replica (S6-F2, step 2a)

Operations (promotion, fencing, rebuilding, lag): [runbooks/failover.md](runbooks/failover.md).

- **Topology.** `postgres` and `postgres-replica` are the same image with the same settings (either can be primary),
  started through `infra/compose/postgres/node-entrypoint.sh`, which takes the role from `pg-directory` `core_primary`.
  Asynchronous streaming replication through a physical slot per node (`ep_postgres`, `ep_postgres_replica`).
- **Settings that matter.** `wal_log_hints=on` (pg_rewind), `wal_keep_size=512MB` (WAL a rewound node needs from
  before its slot existed), `max_slot_wal_keep_size=4GB` (a gone standby cannot fill the disk),
  `hot_standby_feedback=off` (replica queries can be cancelled by replay; knob `PG_HOT_STANDBY_FEEDBACK`),
  `max_standby_streaming_delay=30s` (knob `PG_MAX_STANDBY_STREAMING_DELAY`), `track_commit_timestamp=on`.
- **Lag, three ways.**

| Where | Metric | Meaning |
| --- | --- | --- |
| Postgres (built-in exporter collector) | `pg_stat_replication_pg_wal_lsn_diff`, rule `ep:pg_replica_lag_bytes` | WAL bytes sent but not replayed, per standby |
| Heartbeat (exporter query) | `ep_pg_heartbeat_age_seconds{role}`, rule `ep:pg_replica_lag_seconds` | replica heartbeat age - primary heartbeat age; meaningful when idle |
| Application (packages/pg `ReplicaLagProbe`) | `ep_pg_replica_observed_lag_seconds{service}` | now() - heartbeat on the replica, as each service sees it; an upper bound (includes one heartbeat interval, ~1 s when healthy). What the read router uses (step 2b), independent of Prometheus |

  `pg_stat_replication.replay_lag` (`ep_pg_replication_replay_lag_seconds`) is also exported; it is only updated when
  WAL is applied, so it reads 0 when idle and does not grow while replay is stalled.
- **Heartbeat.** `replication_heartbeat` (core, `db/migrations/0019`), rewritten every second by admin-api
  (`HEARTBEAT_INTERVAL_MS`). The exporter query reads it through `query_to_xml` only where the table exists, because
  the same exporter scrapes shards and the directory too.
- **PgBouncer during a promotion** holds clients (`PAUSE` / `RESUME`) and `server_login_retry = 1`: with the default
  (15 s) PgBouncer kept failing clients with a cached login error for 15 s after it had already been repointed.

## Read routing (S6-F2, step 2b)

`packages/pg` `ReadRouter`: every read that may use the replica names its call site (`route`) and its class.

- **primary**: always the primary.
- **tolerant**: the replica when it is fresh enough, else the primary. Before the query: a replica is configured
  (`DATABASE_URL_REPLICA`, default PgBouncer `<db>_ro`; `READ_REPLICA=off` turns it off), the lag probe has a reading
  younger than 3 × `LAG_PROBE_MS`, and that reading is ≤ `REPLICA_MAX_LAG_MS` (3000). After the query, the replica's
  answer is replaced by a primary read when the replica errored (`replica_error`), when it found nothing and the call
  site sets `primaryOnEmpty` (`not_found`), when its row's version is below the caller's `minVersion`
  (`min_version`), or when the call site's `accept()` refuses it (`rejected`).
- **admin**: admin-api's own resources: primary by default (read-your-writes), tolerant for a request with
  `?consistency=eventual` (anything else than `strong` / `eventual` is a 400).

`REPLICA_MAX_LAG_MS` must stay above the heartbeat interval: the probe's reading is an upper bound that includes up to
one interval (about 1 s when healthy).

**The min-version path (cache populate race).** A `config.changed` invalidation for version N reaches a node before
the replica has replayed N. Without care, the cache's next miss reads N-1 from the replica; the version guard (Stage 5)
refuses to cache it, but the caller is still served N-1, and every miss repeats that until the replica catches up.
Now the cache passes the highest invalidated version to its loader (`packages/cache` `LoadContext.minVersion`) and the
loader asks the router for at least that version: N-1 from the replica is replaced by a primary read.

Every HTTP response of admin-api and query-api that read Postgres carries `X-EP-Read-Source: primary | replica | mixed`
(absent when nothing was read from Postgres, e.g. served from cache). Metric:
`ep_pg_read_route_total{service,route,class,target,reason}` (dashboard `stage-6/replica.json`, row *Read routing*).

### Every routed read

Kept in sync with the code by `tests/sharding/test/read-routes.spec.ts` (a route in the code missing here, or listed
here and gone from the code, fails it).

| Route | Where | Class | Checks after a replica read | Why |
| --- | --- | --- | --- | --- |
| `cfg.snapshot` | packages/tenant-config (ingest-api config cache origin) | tolerant | minVersion (invalidation), primaryOnEmpty | Cached anyway; min-version closes the populate race; a new tenant is found at once |
| `auth.api_key` | packages/tenant-auth (ingest-api, query-api key cache origin) | tolerant | minVersion (invalidation), primaryOnEmpty | A just-created key authenticates at once; a revocation the replica has not replayed is read from the primary |
| `tenant_config.get` | admin-api | admin | | read-your-writes |
| `limits.tenant_exists` | admin-api | admin | primaryOnEmpty | a tenant created a moment ago is not a 404 |
| `limits.get` | admin-api | admin | | read-your-writes |
| `rules.tenant_exists` | admin-api | admin | primaryOnEmpty | as above |
| `rules.list` | admin-api | admin | | read-your-writes |
| `rules.get` | admin-api | admin | | read-your-writes |
| `endpoints.list` | admin-api | admin | | read-your-writes |
| `endpoints.get` | admin-api | admin | | read-your-writes |
| `api_keys.tenant_exists` | admin-api | admin | primaryOnEmpty | as above |
| `api_keys.list` | admin-api | admin | | read-your-writes |
| `usage.tenant_exists` | admin-api (usage dashboard) | tolerant | primaryOnEmpty | dashboard; a new tenant is not a 404 |
| `alerts.tenant_exists` | admin-api, query-api (packages/alert-reads, Stage 9) | tolerant | primaryOnEmpty | as above |
| `alerts.rules` | admin-api, query-api | tolerant | | dashboard: seconds of staleness are fine |
| `alerts.current` | admin-api, query-api (`/v1/alerts`, Redis mirror miss) | tolerant | | dashboard |
| `alerts.transitions` | admin-api, query-api (`/v1/alerts/history`) | tolerant | | dashboard (history) |
| `rules.summary` | query-api (`/v1/rules`, Stage 9) | tolerant | | dashboard labels: a rule created a moment ago may show a few seconds late |
| `endpoints.health_breakers` | admin-api (endpoint health) | tolerant | | dashboard |
| `endpoints.health_deliveries` | admin-api | tolerant | | dashboard |
| `endpoints.health_last_error` | admin-api | tolerant | | dashboard |
| `notifier.endpoint` | notifier (endpoint cache origin) | dynamic: primary right after this call folded in a secret rotation, else tolerant | minVersion (endpoint version from the invalidation), primaryOnEmpty, accept: no rotation due | Signing must never use a secret the primary already dropped |
| `notifier.is_delivered` | notifier | primary | | the dedup decision must see the latest delivery |
| `notifier.action_concurrency` | notifier | tolerant | | a cap changed seconds ago may apply a moment later |
| `notifier.dlq_sizes` | notifier | tolerant | | a gauge |
| `endpoints.tenant_exists` | admin-api (endpoints) | primary | | S6-F5: on the tenant's shard before a write (create / update); was the request-pool helper |
| `actions.rate` | rule-engine (action limiter) | tolerant | | S6-F5: tenant_limits.action_rate_per_min on the tenant's shard, cached 60 s by the caller |

Since step 5c (S6-F5) every route above runs on the TENANT's shard (packages/shard-router TenantDb, step 2b routing per
shard: only s1 has a replica today, the other shards read their primary).

### Reads that are not routed (primary by construction)

| Component | Reads | Why primary |
| --- | --- | --- |
| admin-api `TenantWriteService` and every write path | inside the write transaction | the transaction is on the primary |
| admin-api readyz | request pool | a primary health check |
| rule-engine (`RuleStore` per shard: rule reload, alert state, offsets) | each shard's primary pool | a rule reload must match the `config.changed` it reacts to; offsets and alert state are written in the same transactions (S6-F5: one per shard) |
| outbox-relay, processor (checkpoints), sink-clickhouse (DLQ) | primary pool | writers and control paths |
| notifier writes (`action_log`, breakers, audit, auto-disable) | primary pool | writes |

## Time partitioning (S6-F1, step 3a)

Decision and the dedup reasoning: [ADR 0022](adr/0022-partitioning-keys-and-dedup.md). Maintenance (creating partitions
ahead, retention by `DETACH` + `DROP`, the default partition): step 3b.

| Table | Database | Partition key | Granularity | PK / UNIQUE | Dedup |
| --- | --- | --- | --- | --- | --- |
| `outbox` | every shard | `created_at` | day | `PRIMARY KEY (id, created_at)` | none (id from one sequence) |
| `alert_transitions` | every shard | `window_start` | month | `PRIMARY KEY (rule_id, alert_id, seq, window_start)` | a replayed transition: same window, same row |
| `action_log` | every shard | `window_start` (the action's window) | month | `PRIMARY KEY (idempotency_key, window_start)` | one action, one row (notifier) |
| `webhook_security_audit` | every shard | `at` | month | `PRIMARY KEY (id, at)` | none |
| `dlq_meta` | core | `source_ts` (Kafka timestamp of the source record) | month | `PRIMARY KEY (id, source_ts)`, `UNIQUE (source_topic, source_partition, source_offset, source_ts)` | one source record, one row |

- Partition names: `<table>_pYYYYMMDD` (day), `<table>_pYYYYMM` (month), `<table>_default`; boundaries in UTC. Helper
  functions in the database: `ep_ensure_partition_for(parent, granularity, t)`, `ep_ensure_partitions(parent,
  granularity, from, to)` (created by both migration sets; step 3b uses them).
- Pruning: a query with the partition key reads one partition (`EXPLAIN` checked in
  `tests/sharding/test/partitioning.int-spec.ts`); the notifier passes `window_start`, the relay `created_at`. Lookups
  without it read every partition (`action_log_key_idx`, `dlq_meta_source_idx` keep that cheap).
- Partition keys read back by the application are kept as **text** (`created_at::text`): a JS `Date` loses the
  microseconds and an equality on it matches nothing.
- `tests/correctness` storage inventory lists parents only (`relispartition` excluded).

## Partition maintenance and retention (S6-F1, step 3b)

`services/partition-maint` (:8110), [runbook](runbooks/partition-maint.md). Per database (core: tenant tables +
`dlq_meta`; shards: tenant tables) and table, every 10 minutes and at start:

| Table | Ahead | Retention (whole partitions, by their newest possible row) | Safety before a drop |
| --- | --- | --- | --- |
| `outbox` | 7 days | 7 days | no unpublished row (`published_at IS NULL`) |
| `alert_transitions` | 3 months | 395 days | |
| `action_log` | 3 months | 183 days | |
| `webhook_security_audit` | 3 months | 90 days | |
| `dlq_meta` | 3 months | 90 days | no unreplayed dead letter, until 365 days |

- **Retention is `DETACH` then `DROP`**, in two transactions (a crash between them leaves a detached table the next
  pass drops). `DETACH ... CONCURRENTLY` is not available: Postgres refuses it on a table with a `DEFAULT` partition.
  The safety check runs before the detach and again inside its transaction, under the lock.
- **The outbox's row-level DELETE is off** (`RELAY_RETENTION_MS` default 0 since step 3b): partitions are dropped
  instead. Measured on the test database: deleting 200 000 rows took 149 ms and leaves 200 000 dead tuples for vacuum;
  detaching and dropping a 200 000-row partition took 64 ms for the whole pass and leaves nothing (S4 measures it at
  100M rows).
- **`lock_timeout` (2 s) on every DDL transaction:** DDL that waits for a lock queues every later writer of the table
  behind it. After one lock timeout the rest of that table's DDL waits for the next pass, so writers are held at most
  once per pass (measured: a writer queued behind a blocked DETACH waited 0.8 s with a 1 s timeout; before that rule the
  pass held writers once per pending DDL, ~6 s in total).
- **DEFAULT repair:** one transaction per period found in DEFAULT: detach DEFAULT, create the partition, move the rows,
  re-attach DEFAULT. It runs before "create ahead" (creating a partition whose period has rows in DEFAULT fails).
- **Single active instance per table** without a session: `pg_try_advisory_xact_lock` in each DDL transaction (works
  through PgBouncer's transaction pool).
