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
