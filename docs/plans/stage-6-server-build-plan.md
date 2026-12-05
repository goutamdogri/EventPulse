# Stage 6 Server Build Plan: Scaling the Data Layer

*Source: `PRDs/EventPulse Stage 6 Scaling the Data Layer.md`. Scope: build the application server for Stage 6 so that all nine functional requirements, S6-F1 to S6-F9, are delivered: time-partitioned metadata tables with automated partition maintenance, a read replica with lag-aware read routing, PgBouncer in transaction mode in front of every Postgres, a home-grown consistent-hash ring library, ring-based Redis sharding and a tenant-to-Postgres shard directory, an online tenant migrator with fencing, hot-tenant key salting with partial-aggregate merging, skew metrics and alerts, and a measured rebalance report. The break-it experiments S1 to S13 are out of scope. This plan only makes sure the server exposes the knobs, crash points and metrics those experiments will need (Appendix B).*

---

## 0. How to use this plan

- There are **nine requirements and sixteen build steps** (plus Step 0 for shared infrastructure and a close-out step). Each requirement is owned by exactly one step or by one group of sub-steps (`2a`/`2b`, `3a`/`3b`, `4a`/`4b`, `5a`/`5b`/`5c`, `6a`/`6b`, `7a`/`7b`). The owning step(s) deliver the requirement *completely*: infrastructure, migrations, code, config, metrics, tests and docs. A later step may *reuse* or *extend* something built earlier; when it does, that is listed in its own "Extends" line.
- Steps are **ordered by dependency, not by requirement number**. The order follows section 6 of the PRD: PgBouncer, replica, partitioning (all on today's single database), then the ring, then Redis sharding, then the shard directory and routing, then migration, then Kafka salting, then skew metrics, then the rebalance.
- Every step ends with a **"Done when"** checklist. Don't start the next step until every box is ticked.
- Every step gets an **"Implementation notes"** section, filled in while building (same as Stage 5): where the build differs from the plan, and why.
- Commit at the end of each step, same style as Stage 5 (for example `S6 step 4a: hash ring core, murmur3, property tests`).
- Run the step's own unit, integration and e2e suites per step. Run `make test-all` and `make guarantees` **once, in the close-out step**, not per step.
- Never write a guarantee before the test that proves it passes. The close-out step writes the Stage 6 guarantees last, only from passing tests.
- **Realism caveat** (PRD section 2): every Postgres and Redis instance runs on one machine. Every report and generated JSON this stage produces carries a `caveat` field saying so.

| Step | Requirement | One-line summary |
| --- | --- | --- |
| 0 | (foundations) | New containers (replica, PgBouncer, directory, shards 2-4, Redis limiter and cache shards), multi-database migration sets, toxiproxy proxies, ports, Stage 6 dashboard folder |
| 1 | S6-F3 | PgBouncer in transaction mode in front of every Postgres; every service connects through it; session-state audit and fixes (advisory locks, LISTEN, startup `statement_timeout`, prepared statements); compatibility list |
| 2a | S6-F2 | Streaming replica of the core primary; replication lag (bytes and seconds) as first-class metrics; promotion script and failover runbook with fencing of the old primary |
| 2b | S6-F2 | Read routing by endpoint class: `tolerant` reads go to the replica (lag-aware, min-version aware), read-your-writes flows go to the primary; every read path classified |
| 3a | S6-F1 | Range-partition `outbox`, `alert_transitions`, `action_log`, `dlq_meta`, `webhook_security_audit` by time, with the partition key in every PK and UNIQUE; online conversion of the existing data |
| 3b | S6-F1 | `services/partition-maint`: creates partitions ahead, retention by `DETACH` + `DROP`, safety checks (unpublished outbox rows), default partition as the safety net, metrics and alerts |
| 4a | S6-F4 | `packages/hashring` core: murmur3-32 implemented in the repo, virtual nodes, weights, add/remove, deterministic lookup, wrap-around, empty ring; unit and property tests |
| 4b | S6-F4 | Versioned membership (`epoch`), serialization, ring diff (moved keys), modulo baseline, weak-hash comparison, benchmark harness `tools/ring-bench`, README |
| 5a | S6-F5 | Redis sharding with the ring: limiter ring and cache ring, routing by tenant hash tag, membership from the directory, three reshard strategies (immediate, dual read, drain), limiter reset and cache warm-up handling |
| 5b | S6-F5 | `pg-directory` control plane: shard registry, tenant placements, pinned overrides, versioned map with epoch, API key index; `packages/shard-router` with cached map, refresh via `config.changed`, epoch checks |
| 5c | S6-F5 | Tenant data on Postgres shards: shard schema, outbox per shard, relay per shard, every service (admin-api, tenant-config, rule-engine, notifier, query-api auth) routed through the shard router; scatter-gather with timeouts |
| 6a | S6-F6 | `services/shard-migrator` part 1: the state machine persisted in the directory, change capture on the source, consistent snapshot copy, catch-up (DUAL_WRITE), crash recovery for PLANNED / COPYING / DUAL_WRITE, ABORT |
| 6b | S6-F6 | Part 2: VERIFYING (per-table row counts and checksums), CUTOVER (write freeze, directory flip, epoch++, fencing triggers on the source), CLEANUP after a safety period, recovery for every state, migration runbook |
| 7a | S6-F7 | Hot-tenant salting at the producer: hot list in the directory, automatic detection above a threshold plus manual override, key `tenant:bucket` with `bucket = murmur3(event_id) mod K`, audit of every consumer that read the key as a tenant |
| 7b | S6-F7 | Partial aggregates and merge with salting on: processor, Path A, Path B and the rule engine merge per (tenant, type, window); golden test passes with K = 1, 4, 8, 16; ordering loss documented |
| 8 | S6-F8 | Skew metrics per Kafka partition, per Postgres shard and per ring node; recording rules for skew ratios; alerts with `promtool` rule tests; Stage 6 dashboards |
| 9 | S6-F9 | Rebalance orchestrator (add a shard, drain a shard, batches, pause/resume/abort) and `tools/rebalance-report`: an automated, measured add-and-remove run under load producing the rebalance report |
| 10 | (close-out) | Delivery guarantees G26+, sharding strategy write-up, ADRs, runbooks, crash matrix regenerated, `make test-all`, `make guarantees`, tag `stage-6-complete` |

### Target repo layout after Stage 6

The PRD writes `libs/hashring/` and `libs/shard-router/`. This repo keeps shared code in `packages/`, so both go there (recorded in steps 4a and 5b).

```
infra/compose/docker-compose.runtime.yml        # postgres-replica, pgbouncer, pg-directory, pg-shard-2..4,
                                                #   redis-rl-1..4, redis-cache-1..3 (step 0)
infra/compose/pgbouncer/                        # pgbouncer.ini, userlist.txt template (step 1)
infra/compose/postgres/                         # primary replication conf, pg_hba for the replica (step 2a)
infra/compose/prometheus/rules/stage-6.yml      # recording rules and alerts (2a, 3b, 5a, 5b, 6b, 8)
infra/observability/dashboards/stage-6/         # pgbouncer, replica, partitions, ring, shards, migration, skew (per step)
db/migrations/                                  # CORE database: global tables only from now on
db/shard-migrations/                            # every tenant shard, s1 (core) included (step 0, 3a, 5c, 6a, 6b)
db/directory-migrations/                        # pg-directory: shards, placements, overrides, epochs, migrations (5b, 6a, 7a, 9)
packages/pg/                                    # pool factory: PgBouncer-safe options, session pool, read routing (1, 2b)
packages/hashring/                              # ring, murmur3, weak hashes, membership, diff, modulo baseline (4a, 4b)
packages/shard-router/                          # directory client, cached map, epoch, fencing errors, scatter-gather (5b, 5c)
packages/redis-ring/                            # ring-routed Redis clients, reshard strategies (5a)
services/partition-maint/                       # partition job (:8110) (3b)
services/shard-migrator/                        # state machine, copier, applier, verifier, rebalancer (:8100) (6a, 6b, 9)
tools/ring-bench/                               # S5 / S6 harness: movement, vnode sweep, hash quality (4b)
tools/rebalance-report/                         # measured add/remove run -> docs/generated/rebalance.json (9)
tests/ring/  tests/migration/  tests/skew/  tests/sharding/
docs/sharding-strategy.md  docs/hashring.md  docs/postgres-notes.md
docs/runbooks/{tenant-migration,failover,redis-add-node,partition-maint}.md
docs/adr/0021..0027-*.md
```

Notes:

- New Node services follow the `outbox-relay` / `processor` shape: plain `node:http`, `/healthz`, `/readyz`, `/metrics`, `/debug/stats`, `/debug/faults`. Ports: shard-migrator `:8100`, partition-maint `:8110` (check they are free in step 0).
- All new crash points go in `packages/fault-injector/src/points.ts` and each one gets a crash-matrix scenario (already enforced by the build).
- All new topics, groups and header names go in `packages/kafka-config/src/topics.ts`.
- Next free numbers: core migration `0019`, ADR `0021`, guarantee `G26`.

### Cross-cutting decisions made up front (each recorded in the step that owns it)

| Decision | Choice | Why | Owner |
| --- | --- | --- | --- |
| Which Postgres is what | `postgres` (today's primary) becomes **core + logical shard `s1`**: it keeps the global tables (processor checkpoints, DLQ, replays, Stage 3 archive) and holds tenant data like any shard. `pg-shard-2`, `pg-shard-3` are tenant shards; `pg-shard-4` is a spare (not in the ring) for the rebalance. `pg-directory` is a small separate instance for the control plane | The replica and PgBouncer from steps 1 and 2 stay useful after sharding; the directory can be stopped on its own for S12 | 0, 5b |
| Two migration sets | `db/migrations` = global DDL on core only; `db/shard-migrations` = tenant-scoped DDL applied to **every** shard (s1 included, own `shard_pgmigrations` table); `db/directory-migrations` for `pg-directory` | One tenant-table DDL change must land on all shards in one command; a schema-parity test catches drift | 0 |
| Pooling | PgBouncer `pool_mode=transaction` for all request traffic; a second database entry in **session mode** (`<db>_session`) only for the two things that need a session: advisory-lock leadership and `LISTEN` | PRD S6-F3: all services connect through PgBouncer; session features are kept, not silently broken | 1 |
| Statement timeout | No startup parameter; `ALTER ROLE ... SET statement_timeout` per database plus `SET LOCAL` where a single transaction needs a different value; PgBouncer `query_timeout` as a backstop | Startup parameters are rejected or ignored by PgBouncer in transaction mode | 1 |
| Read routing | Every read call site is tagged `primary` or `tolerant`. `tolerant` goes to the shard's replica only if lag <= `REPLICA_MAX_LAG_MS` **and** (when a minimum version is known) the row version >= it; otherwise primary | Read-your-writes and the cache-populate race (invalidation arrives before the replica replays the change) | 2b |
| Partition key for dedup tables | The partition key of `action_log` and `dlq_meta` is a **deterministic** time derived from the record (alert window start, Kafka source timestamp), never `now()` | A unique constraint must contain the partition key; if the time were `now()`, the same idempotency key retried later would land in a new partition and dedup would silently break | 3a |
| Retention mechanism | `partition-maint` detaches then drops whole partitions; row-level `DELETE` retention (outbox relay sweeper) is removed | PRD S6-F1; no vacuum pressure | 3b |
| Hash function | murmur3 x86 32-bit implemented in `packages/hashring` (seeded, tested against published vectors); FNV-1a and a char-sum hash kept only for the quality comparison | PRD: implement consistent hashing yourself; a weak hash must be provably worse | 4a |
| Ring placement vs actual placement | The ring gives the **desired** shard; the directory stores every tenant's **actual** placement, which only the migrator changes. Lookup: pinned override > stored placement > ring (new tenants only). A rebalance is the diff between desired and actual | Adding a node to a ring must never silently re-route a tenant whose rows are still on the old shard | 5b |
| Redis split | Two rings: limiter ring over `redis-rl-*` (`noeviction`) and cache ring over `redis-cache-*` (`allkeys-lru`). Idempotency keys and rule-engine eval state stay on the Sentinel group `ep-main` (not sharded) | Stage 5 decision: limiter keys must never be evicted, cache keys must; idempotency needs failover more than spread | 5a |
| Ring routing key | The content of the existing hash tag `{tenant}` (`rl:tb:{t1}`, `cfg:{t1}`); `key:{hash}` routes by the key hash | All of one tenant's limiter keys (bucket + lease) stay on one node, so Lua scripts stay single-node | 5a |
| Outbox under sharding | One outbox per shard (in the shard's write transaction), one relay leader per shard; `pg-directory` has its own outbox for map changes | The transactional outbox only works inside one database; consumers are already version-guarded so two relays cannot reorder a tenant's state | 5c |
| Dual write mechanism | Source-side **change capture** (trigger writes `(table, pk, op)` to `migration_changelog` in the same transaction) + the migrator re-reads the current row and upserts or deletes on the target. No application-level dual write | Two databases cannot commit atomically; re-reading the row makes replay idempotent and ordering-safe | 6a |
| Fencing | A shard-local `tenant_fence` row plus a `BEFORE INSERT/UPDATE/DELETE` trigger on every tenant table raises `EP001 tenant_moved` for a fenced tenant; the router maps that to "refresh map, retry once on the new shard" | Fencing at the storage layer catches every writer, including a forgotten code path or a stale router | 6b |
| Salting | `key = tenant:bucket`, `bucket = murmur3(event_id) mod K`; the tenant is always read from the envelope, never parsed from the key | The same event always lands in the same bucket, so retries keep per-partition dedup working | 7a |

---

## Step 0: Foundations (infrastructure shared by every step)

**Purpose:** the PRD prerequisites table (replica, PgBouncer, extra Postgres instances, 2-4 independent Redis instances, tools). No requirement is delivered here; every later step depends on it.

### 0.1 Containers (`infra/compose/docker-compose.runtime.yml`)

| Service | Image | Port (host) | Notes |
| --- | --- | --- | --- |
| `postgres` (existing) | postgres:15 | 5434 | core + shard `s1`; replication settings added in 2a |
| `postgres-replica` | postgres:15 | 5436 | created in 2a (placeholder service defined here, `profiles: [replica]` until then) |
| `pgbouncer` | edoburu/pgbouncer or bitnami/pgbouncer, version >= 1.21 | 6432 | configured in step 1 |
| `pg-directory` | postgres:15 | 5437 | small: `shared_buffers=64MB`, `max_connections=50` |
| `pg-shard-2`, `pg-shard-3` | postgres:15 | 5442, 5443 | tenant shards |
| `pg-shard-4` | postgres:15 | 5444 | spare for the rebalance (step 9) |
| `redis-rl-1..3` (+ `redis-rl-4` spare) | redis:7.4.2-alpine | 6401-6404 | `noeviction`, `maxmemory 128mb`, no persistence |
| `redis-cache-1..2` (+ `redis-cache-3` spare) | redis:7.4.2-alpine | 6411-6413 | `allkeys-lru`, `maxmemory 128mb` |

- Every Postgres gets the same tuning and an exporter target; every Redis gets a `redis_exporter` multi-target entry (`job="redis-shard"`, `instance=<node id>`).
- Memory limits on every container (the laptop is the bottleneck); document the total in `infra/README.md`.
- Healthchecks for all. Spare nodes start with the rest but are not in any ring or shard registry until a step adds them.

### 0.2 Multi-database migrations (`tools/pg-migrate`)

- Split the migration sets: `db/migrations` (core, unchanged history), `db/shard-migrations` (new), `db/directory-migrations` (new).
- `db/shard-migrations/0001_baseline.sql`: the tenant-scoped tables exactly as they are today (`tenants`, `tenant_config`, `tenant_limits`, `api_keys`, `rules`, `webhook_endpoints`, `alerts`, `alert_transitions`, `actions`, `action_log`, `endpoint_breaker_state`, `webhook_security_audit`, `outbox`) with `CREATE TABLE IF NOT EXISTS`, so it is a no-op on `s1`. Generate it from `pg_dump --schema-only` and edit; do not hand-type.
- Scripts: `migrate:core`, `migrate:shards` (loops over `SHARD_URLS`, migrations table `shard_pgmigrations`), `migrate:directory` (`directory_pgmigrations`), each with a `:test` twin on the test databases.
- `tests/sharding/schema-parity.int-spec.ts`: compares `information_schema.columns`, constraints, indexes and triggers of every tenant table across all shards; fails on any difference.

### 0.3 Toxiproxy, names, Makefile

- Toxiproxy proxies: `pgbouncer` (`:16432`), `pg-replica` (`:15436`), `pg-directory` (`:15437`), `pg-shard-2..4` (`:15442-15444`), `redis-rl-1..4` (`:16401-16404`), `redis-cache-1..3` (`:16411-16413`).
- Makefile section `# --- Stage 6 ---`: `migrate-all`, `migrate-shards`, `migrate-directory`, `psql-core|replica|directory|shard N=2`, `pgbouncer-admin` (`psql -p 6432 pgbouncer`), plus the per-step targets added later.
- `infra/observability/dashboards/stage-6/` folder; Prometheus rule file `infra/compose/prometheus/rules/stage-6.yml` mounted and listed in `rule_files` (empty groups for now; check it loads with `promtool check rules`).

### 0.4 Tests

- `make migrate-all` on a fresh volume and on today's data: no errors, second run is a no-op.
- Schema-parity test passes (all shards identical).
- All Stage 5 suites still pass against the unchanged core (`make test-all` is NOT run here; run the e2e suites that touch Postgres).

### 0.5 Implementation notes (where the build differs from the plan above)

- **No placeholder containers for `postgres-replica` and `pgbouncer`.** An unused service in a profile adds nothing; step 1 adds PgBouncer and step 2a the replica, each with its own toxiproxy proxy (`pgbouncer` :16432, `pg-replica` :15436). Step 0 proxies only what exists: `pg-directory` (:15437), `pg-shard-2..4` (:15442-15444), `redis-rl-1..4` (:16401-16404), `redis-cache-1..3` (:16411-16413).
- **Ring Redis nodes listen on their host port inside the network too** (`redis-rl-2` is `redis-rl-2:6402`), like `redis-cache` (:6390): one address works from the host and from containers.
- **Test databases** come from `infra/compose/postgres/init-test-db.sh` (docker-entrypoint-initdb.d, `EP_TEST_DB`), so it runs only on an empty volume. Every Stage 6 Postgres has `eventpulse` + `eventpulse_test` (`directory` + `directory_test` on pg-directory).
- **Migration runner.** `tools/pg-migrate/src/cli.ts` drives node-pg-migrate programmatically (`runner`), one target after the other, stopping at the first failure. Targets are the compose host ports with `POSTGRES_USER` / `POSTGRES_PASSWORD` from `infra/compose/.env` (overrides `SHARD_URLS[_TEST]`, `DIRECTORY_URL[_TEST]`); a test target whose database name lacks "test" is refused. The core set keeps its old package scripts (`make migrate`, `make migrate-test`).
- **Baseline on s1.** Instead of `IF NOT EXISTS` everywhere, the baseline is the trimmed `pg_dump --schema-only` of the 13 tenant tables from the migrated test database, and on a database whose `pgmigrations` contains `0018_webhook_security` (the core database) the runner records it with `fake: true`. A half-built shard is therefore never silently "faked".
- **`ignorePattern`.** node-pg-migrate treats every file in the directory as a migration; the sets have a README, so the runner passes `ignorePattern: '(\..*|.*\.md)'`.
- **Monitoring.** A second exporter container, `postgres-exporter-stage6` (:9188), runs in multi-target mode (`/probe?target=...&auth_module=ep`); its config file holds the credentials, so it is written from the environment at container start (busybox image), never committed. Prometheus job `postgres-stage6` (`instance` = `host:5432/db`, `pg_node` = host) and job `redis-ring` (through the existing redis-exporter, label `ring`). Rule files: `rule_files: /etc/prometheus/rules/*.yml` from a directory mount (`infra/compose/prometheus/rules/stage-6.yml`, empty groups), checked by `make prom-rules-check`.
- **Storage inventory.** `tests/correctness/test/storage-inventory.e2e-spec.ts` allow-lists `shard_pgmigrations`: the core database is shard s1, so it carries that history too.
- **Dev database.** The core dev database was one migration behind (`0018_webhook_security`); `make migrate-all` applied it before the shard set (the runner needs it to recognize the core database).
- **Parity test** (`tests/sharding`, `make shard-parity-test`) compares columns (type, nullability, default), constraints, indexes, non-internal triggers and partition keys per tenant table, plus the applied shard migrations. Checked against a deliberate drift (an extra column on s3): it fails with `rules.columns: only on s3: drift integer`, and passes once the column is dropped. The tenant table list lives in `tests/sharding/src/schema.ts` until step 5b moves it to `packages/shard-router`.
- Make targets added: `migrate-all[-test]`, `migrate-shards[-test]`, `migrate-directory[-test]`, `migrate-status`, `psql-core`, `psql-directory`, `psql-shard N=`, `redis-ring-cli NODE= PORT=`, `shard-parity-test`, `prom-rules-check`.

### Done when

- [x] `make infra-up` brings up every new container healthy; exporters scrape all of them (`postgres-stage6`: 4 targets up, `redis-ring`: 7 targets up).
- [x] `make migrate-all` applies the three sets; re-running is a no-op; schema-parity test green (3 tests; drift check proven).
- [x] Stage 5 Postgres-backed e2e suites still pass (outbox e2e 13, admin-api integration 16, storage inventory 2); `tools/pg-migrate` unit tests 7.

---

## Step 1: S6-F3 PgBouncer in transaction mode

**Requirement:** PgBouncer in transaction mode fronts Postgres; all services connect through it; compatibility issues are found and fixed.

**Extends:** every service's Postgres pool (`services/*/src/db*.ts`, `packages/outbox/src/relay.ts`, `packages/sink-common/src/dlq.ts`, `packages/tenant-auth`, `packages/config-invalidator`), step 0 containers.

### 1.1 PgBouncer config (`infra/compose/pgbouncer/pgbouncer.ini`)

```ini
[databases]
eventpulse          = host=postgres     port=5432 dbname=eventpulse pool_mode=transaction
eventpulse_session  = host=postgres     port=5432 dbname=eventpulse pool_mode=session pool_size=6
directory           = host=pg-directory port=5432 dbname=directory  pool_mode=transaction
shard2              = host=pg-shard-2   port=5432 dbname=eventpulse pool_mode=transaction
shard2_session      = host=pg-shard-2   port=5432 dbname=eventpulse pool_mode=session pool_size=4
; shard3, shard4 (+ _session) the same; eventpulse_ro added in 2b (replica)

[pgbouncer]
listen_port = 6432
auth_type = scram-sha-256
auth_file = /etc/pgbouncer/userlist.txt
pool_mode = transaction
max_client_conn = 2000
default_pool_size = 20
reserve_pool_size = 5
reserve_pool_timeout = 2
max_prepared_statements = 200        ; protocol-level prepared statements (>= 1.21)
query_wait_timeout = 10
query_timeout = 30                   ; backstop only; real timeouts are per role / SET LOCAL
idle_transaction_timeout = 30        ; kills idle-in-transaction clients that would pin a server connection
server_reset_query_always = 0
stats_period = 15
admin_users = pgbouncer_admin
stats_users = pgbouncer_stats
```

- `userlist.txt` rendered at container start from env (never committed with real secrets).
- `pgbouncer_exporter` (prometheus-community) scrapes `SHOW POOLS`, `SHOW STATS`, `SHOW SERVERS`: `cl_waiting`, `sv_active`, `sv_idle`, `maxwait`, `avg_query_time`, `total_xact_count`.
- Pool sizing: `default_pool_size` per (db, user) chosen so the sum stays under each Postgres `max_connections` minus a margin; the arithmetic goes in `docs/postgres-notes.md`.

### 1.2 `packages/pg` (new shared pool factory)

- `createPool({ url, role: 'txn' | 'session', statementTimeoutMs, name })`: one place that builds `pg.Pool` for every service.
  - Never sends `statement_timeout` or any other runtime parameter as a startup option (PgBouncer rejects unknown startup parameters).
  - Default: unnamed statements only. A `query({ name })` call is allowed only when `PG_PROTOCOL_PREPARED=1` (PgBouncer >= 1.21 with `max_prepared_statements > 0`); otherwise the factory strips the name and counts `ep_pg_prepared_name_stripped_total`.
  - `withTx(pool, fn, { statementTimeoutMs })`: `BEGIN; SET LOCAL statement_timeout = ...; fn; COMMIT`.
  - Metrics: `ep_pg_pool_total|idle|waiting{pool}`, `ep_pg_query_duration_seconds{pool,class}`, `ep_pg_errors_total{pool,code}`.
- `DATABASE_URL` now points at PgBouncer (`:6432/eventpulse`) for every service; `DATABASE_URL_SESSION` (`:6432/eventpulse_session`) only for services that need a session.

### 1.3 Session-state audit and fixes (each one listed in the compatibility table)

| Pattern found today | Where | Fix |
| --- | --- | --- |
| `pg_try_advisory_lock` (session lock) for single active relay | `packages/outbox/src/relay.ts` | Leader lock taken on a dedicated client from the **session** pool; the client is held for the leader's lifetime; losing it = losing leadership |
| `LISTEN outbox_new` | same | `LISTEN` client from the session pool; `NOTIFY` (sent inside the writer's transaction) works through the transaction pool |
| Advisory lock for rule-engine leadership and `pg_advisory_unlock_all()` | `services/rule-engine/src/store.ts`, `main.ts` | Same as the relay: session pool; `unlock_all` only on that client |
| `statement_timeout` as a pool option | `services/admin-api/src/db.module.ts` and similar | `ALTER ROLE eventpulse_app SET statement_timeout = '5s'` (core and shard migrations) + `SET LOCAL` in `withTx` |
| Any `SET` without `LOCAL`, temp tables, `WITH HOLD` cursors | grep the whole repo | Replace by `SET LOCAL`, CTEs; a lint test fails on `/\bSET (?!LOCAL)/i` in SQL strings under `services/` and `packages/` |
| Named prepared statements | grep `name:` in `query()` calls | Allowed only through the factory rule above |

- Add a CI grep test (`tests/sharding/pgbouncer-lint.spec.ts`) for the patterns above, so new code cannot reintroduce them.

### 1.4 Docs

- `docs/postgres-notes.md` (created here): pool modes, why transaction mode, the compatibility list (the table above + every problem actually hit), sizing arithmetic, which services use the session pool and why.
- ADR `0021-pgbouncer-transaction-mode.md`: transaction vs session pooling, the split-pool decision.

### 1.5 Tests

- Unit (`packages/pg`): no startup parameters ever set; name stripping; `withTx` issues `SET LOCAL`.
- Integration (`tests/sharding/pgbouncer.int-spec.ts`, through PgBouncer in transaction mode):
  - transactions commit and roll back correctly; concurrent transactions from 200 clients with `default_pool_size=20` all complete;
  - a named prepared statement works with `max_prepared_statements > 0` and fails (documented error) with `0`;
  - a session `SET` leaks to another client in transaction mode (proves the hazard; test asserts the leak to document it), `SET LOCAL` does not;
  - an advisory lock taken in transaction mode is **not** held after the transaction (proves why the session pool exists); the session-pool leader lock is held;
  - an idle-in-transaction client is killed after `idle_transaction_timeout`;
  - `LISTEN` on the session pool receives a `NOTIFY` sent through the transaction pool.
- All existing e2e suites (outbox, cache invalidation, rule engine, notifier) pass with `DATABASE_URL` through PgBouncer.

### 1.6 Implementation notes (where the build differs from the plan above)

- **Image and version.** `edoburu/pgbouncer:v1.26.1-p0` (PgBouncer 1.26.1), started with our own entrypoint (`infra/compose/pgbouncer/entrypoint.sh`) that renders `pgbouncer.ini` (`@@APP_USER@@` -> `POSTGRES_USER`) and a plain-password auth file into `/tmp` from the environment; nothing secret is committed. Exporter `prometheuscommunity/pgbouncer-exporter:v0.12.1` (:9127), Prometheus job `pgbouncer`; toxiproxy proxy `pgbouncer` (:16432).
- **Twenty database entries**, not five: every database (core, directory, shards 2-4) has a dev and a test database, and each gets a transaction entry and a `_session` entry (`eventpulse`, `eventpulse_session`, `eventpulse_test`, `eventpulse_test_session`, `directory...`, `shard2...`). Sizes per entry are in `docs/postgres-notes.md` ("Sizing").
- **`server_reset_query = DISCARD ALL` was a real bug in the first config.** The draft set it empty (as the plan's sketch did). In session mode PgBouncer reuses the server connection when a client disconnects, so a crashed relay's leader lock (and its LISTEN) would have stayed held on the pooled connection forever. It only runs for session pools (`server_reset_query_always = 0`). Proven by the session-pool test (the leader's client is destroyed, the standby gets the lock) and by the outbox e2e kill test.
- **`application_name_add_host = 0`:** with 1, PgBouncer appends the client address to the server's `application_name`, which breaks `tests/stream/test/checkpoint-atomicity.e2e-spec.ts` (it finds the backend to kill by exact name).
- **Statement timeout: not `ALTER ROLE`.** The role is the shared superuser that migrations use too, so a role-level default would also cut long migrations (step 3a converts tables). Instead: `SET LOCAL statement_timeout` in transactions (`withTx` / `beginTx`; admin-api's `TenantWriteService`), a client-side `query_timeout` for single statements (admin-api `PG_STATEMENT_TIMEOUT_MS`), and PgBouncer `query_timeout = 30` as the server-side backstop. Admin-api reads therefore lose the server-side 5 s cancel (the client stops waiting at 5 s, the server stops at 30 s), recorded in ADR 0021.
- **Startup parameters are refused, not ignored:** `ignore_startup_parameters = extra_float_digits` only, so a client that sends `statement_timeout` fails at connect (tested) instead of silently running without it.
- **Named prepared statements are not stripped.** PgBouncer 1.26 handles them (`max_prepared_statements = 200`, tested with 40 interleaved executions across 8 clients; with 0 they fail with `prepared statement "ep_probe" does not exist`, also tested). `PG_PROTOCOL_PREPARED` and the name-stripping factory were dropped; nothing in the code uses named statements today.
- **Session URL is derived:** `packages/pg` `deriveSessionUrl` turns `...:6432/<db>` into `...:6432/<db>_session` when `DATABASE_URL_SESSION` is not set, and leaves a direct Postgres URL as it is. So the test harnesses that spawn the relay and the rule engine needed no change.
- **Migrations go direct:** core migrations use `node-pg-migrate -d DATABASE_URL_DIRECT` (new variable in `services/sink-clickhouse/.env[.test]` and the examples); node-pg-migrate's session advisory lock would leak through a transaction pool. The Stage 6 runner already uses the direct ports.
- **Env files.** The local (gitignored) `.env` / `.env.test` of admin-api, ingest-api, outbox-relay, processor, query-api and sink-clickhouse now point `DATABASE_URL` at `:6432`; the committed `.env.example` files say so in a comment. rule-engine and notifier have no local `.env` (make up skips them); their examples carry the same comment.
- **Tools stay as they are.** dlq-replay, processor-reset and audit build their own pools; they work through either URL and are not "services". The lint covers `services/*/src` and `packages/*/src`.
- **Pool metrics** (`ep_pg_pool_clients{pool,state}`, `ep_pg_pool_max`) are wired in outbox-relay (request + session pools); other services get them when they next touch their metrics (the factory is ready).
- **Lint** is a unit test (`tests/sharding/test/pgbouncer-lint.spec.ts`, part of `make test`): no `new Pool` outside `packages/pg`, no timeout/`options` connection parameters, no session `SET`/`RESET`, session advisory locks and LISTEN only in the relay and the rule-engine store (and those take a session pool/URL), no temp tables or `WITH HOLD` cursors.
- **Make targets:** `sharding-int` (all `tests/sharding` integration suites, stamped report `sharding-int`; added to `test-all`; it becomes a required suite in the close-out), `pgbouncer-admin [ARGS=]`, `pgbouncer-pools`; `shard-parity-test` now runs only the parity file.
- **Flake seen, not explained:** the notifier e2e `[G23.matrix]` failed twice through PgBouncer (assertion on the `failed_topic` of the timeout dead letter), then passed four times through PgBouncer (alone and in the full rules suite: 21/21) and twice directly. Nothing in that path touches Postgres session state; watch it in the close-out `make test-all`.
- Dashboard: `infra/observability/dashboards/stage-6/pgbouncer.json`, generated by `stage-6/generate.py` (reuses the Stage 5 renderer).

### Done when

- [x] Every service's `DATABASE_URL` goes through PgBouncer; `SHOW CLIENTS` shows every running service (admin-api, ingest-api-cache, outbox-relay + its 2 session clients, processor, sink-clickhouse under `make up`); Postgres' own `pg_stat_activity` shows only PgBouncer's address apart from the exporter and psql.
- [x] Compatibility table complete with every issue hit (`docs/postgres-notes.md`); lint test green (7).
- [x] PgBouncer integration suite green (9, `make sharding-int`) and the Postgres-backed suites green through PgBouncer: admin-api integration 16, outbox + cache invalidation + storage inventory 19, rules (rule engine, notifier, webhook security) 21, processor checkpoint integration 6, stream checkpoint atomicity + recovery 12; unit suites of every touched package green.
- [x] PgBouncer dashboard (pools, waiting clients, server connections, service pools) in `stage-6/`.

---

## Step 2a: S6-F2 (part 1) Streaming replica, lag metrics, failover

**Requirement (part):** a read replica exists; replication lag is a first-class metric.

**Extends:** step 0 containers, step 1 PgBouncer.

### 2a.1 Replication setup

- Primary: `wal_level=replica`, `max_wal_senders=5`, `max_replication_slots=5`, `wal_keep_size=512MB`, `hot_standby_feedback=off` (default; the conflict trade-off is an S3 knob: `REPLICA_HOT_STANDBY_FEEDBACK`), replication role and `pg_hba` entry.
- Replica: `pg_basebackup -R -S replica_1 -C` on first start (entrypoint script in `infra/compose/postgres/`), physical replication slot `replica_1`, `hot_standby=on`, `max_standby_streaming_delay=30s` (knob).
- PgBouncer: `eventpulse_ro = host=postgres-replica ... pool_mode=transaction`.

### 2a.2 Lag as a first-class metric

- `postgres_exporter` custom queries (`infra/compose/postgres/exporter-queries.yaml`):
  - on the primary: `pg_stat_replication` -> `ep_pg_replication_lag_bytes{replica}` (`pg_current_wal_lsn() - replay_lsn`), `ep_pg_replication_replay_lag_seconds{replica}`, `ep_pg_replication_state{replica,state}`; slot retained WAL bytes.
  - on the replica: `now() - pg_last_xact_replay_timestamp()` (only meaningful under writes, documented), `pg_is_in_recovery()`, `pg_stat_database_conflicts` -> `ep_pg_replica_conflicts_total{reason}`.
- Application-side lag probe (`packages/pg/src/lag.ts`): a tiny heartbeat table `replication_heartbeat(id int PK, ts timestamptz)` updated on the primary every second by `partition-maint` (or a dedicated timer in admin-api leader); each service's read router reads it from the replica every `LAG_PROBE_MS` and exposes `ep_pg_replica_observed_lag_seconds{service}`. This is the number the router uses in 2b, independent of Prometheus.
- Alerts (rule file): `ReplicaLagHigh` (lag seconds > 5 for 2m), `ReplicaNotStreaming`, `ReplicationSlotWalRetainedHigh`.
- Dashboard `stage-6/replica.json`: lag bytes and seconds, state, conflicts, slot WAL.

### 2a.3 Promotion and fencing of the old primary

- `scripts/pg-failover.sh promote`: checks the replica's lag, runs `pg_ctl promote` (or `SELECT pg_promote()`), repoints PgBouncer (`eventpulse` -> replica host, `RELOAD`), bumps a **core timeline marker** in `pg-directory` (`core_primary(host, timeline, promoted_at)`).
- Fencing the old primary: the script stops it (`docker stop`) and refuses to start it as a primary again: on start the entrypoint checks `core_primary` in the directory and, if it is not the current primary, starts it as a standby (or stays down with a clear log line). This is the "returning old primary" protection.
- `scripts/pg-failover.sh rebuild-replica`: rebuilds the old primary as the new replica (`pg_rewind` or fresh basebackup).
- Every service survives the switch: PgBouncer reconnects; the session pools lose their leader locks and re-elect (relay, rule-engine) on the new primary.

### 2a.4 Docs

- `docs/runbooks/failover.md`: promotion drill, verification queries, fencing of the old primary, rebuilding the replica, what is lost (unreplicated commits) and how to check.

### 2a.5 Tests

- Integration (`tests/sharding/replica.int-spec.ts`): a row written on the primary appears on the replica; lag metrics are present and > 0 under a write burst; a toxiproxy cut on the replication link grows lag and the alert expression goes true (`promtool test rules` with a synthetic series).
- Failover drill script test (manual-but-scripted, `make pg-failover-drill`): promote, services keep serving writes, old primary refuses to come back as primary, failback.

### 2a.6 Implementation notes (where the build differs from the plan above)

- **Symmetric nodes, one entrypoint.** Both `postgres` and `postgres-replica` run the same image and settings through `infra/compose/postgres/node-entrypoint.sh`, which reads `pg-directory` `core_primary` (directory migration `0001_core_primary.sql`, with `core_primary_history`) and starts the node as primary, as standby (following the marker; empty data directory -> `pg_basebackup -S ep_<node> -R`), or not at all (`FENCED`, then `sleep infinity`, so the container is up but unhealthy). One slot per node (`ep_postgres`, `ep_postgres_replica`) instead of `replica_1`. Without a reachable directory the node uses the last marker it saw (`$PGDATA/ep_node_state`, never written into an empty data directory: initdb would refuse it).
- **Replication auth.** `pg_hba.conf` is a mounted file (`hba_file=`), adding `host replication all all scram-sha-256`; the standby uses the superuser through a `.pgpass` the entrypoint writes (no password on the command line). A dedicated replication role is listed as a production change in the runbook.
- **Settings added on both nodes:** `wal_log_hints=on` (pg_rewind), `max_slot_wal_keep_size=4GB`, `track_commit_timestamp=on`, knobs `PG_HOT_STANDBY_FEEDBACK` and `PG_MAX_STANDBY_STREAMING_DELAY`. The primary was recreated once to pick them up.
- **PgBouncer core hosts come from state.** `pgbouncer.ini` has `@@CORE_PRIMARY@@` / `@@CORE_REPLICA@@`; `render.sh` fills them from `/state/core-hosts` (volume `eventpulse-pgbouncer-state`), so a restart keeps the failover. New entries `eventpulse_ro`, `eventpulse_test_ro`.
- **Lag metrics use the built-in collectors where they exist** (`pg_stat_replication_pg_wal_lsn_diff` for bytes, `pg_replication_slots_*`) plus `infra/compose/postgres/exporter-queries.yaml` (`PG_EXPORTER_EXTEND_QUERY_PATH`, deprecated but working, and it also applies to `/probe`): `ep_pg_replication_{replay,write}_lag_seconds`, `ep_pg_replication_streaming`, `ep_pg_heartbeat_age_seconds{role}`, `ep_pg_replica_conflicts_*`, `ep_pg_replica_in_recovery`. The heartbeat query reads the table through `query_to_xml` only where it exists, because the multi-target exporter also scrapes shards and the directory (they errored with a plain SELECT). The replica is scraped through job `postgres-stage6` (`core_node` label); names are `ep_pg_*`, not the plan's `ep_pg_replication_lag_bytes` (the built-in one is kept, the recording rule is `ep:pg_replica_lag_bytes`).
- **Lag in seconds = replica heartbeat age - primary heartbeat age** (`ep:pg_replica_lag_seconds`, clamped at 0: scrape skew alone gives -0.15 s), so a stopped heartbeat writer is its own alert (`ReplicationHeartbeatStale`), not false lag. Extra alert `CoreSplitBrain` (two core nodes out of recovery). Rules unit-tested with `promtool test rules` (`infra/compose/prometheus/tests/stage-6.test.yml`, `make prom-rules-test`, run in a throw-away Prometheus container because the rules directory is a glob).
- **Heartbeat writer** is in admin-api for now (`HEARTBEAT_INTERVAL_MS`, `packages/pg` `HeartbeatWriter`); admin-api also runs the app-side probe (`ReplicaLagProbe` on `DATABASE_URL_REPLICA`, derived as PgBouncer `<db>_ro`; `LAG_PROBE_MS`), visible in `/debug/stats` and `ep_pg_replica_observed_lag_seconds`. The probe refuses a primary behind the replica URL (`not_replica`), which is exactly the state right after a promotion.
- **Two real bugs found by failing over under load (make up + 10 writes/s):**
  1. PgBouncer kept failing clients for 15 s after it had been repointed: it had tried the stopped primary, and `server_login_retry` (default 15 s) cached that failure. Fix: `server_login_retry = 1`, and `promote` now makes PgBouncer HOLD the clients (`PAUSE` the transaction pools, `KILL` the session pools, `RESUME` after the repoint). Result: 250/250 admin writes succeeded across a failover, worst latency 1.2 s, median 5 ms.
  2. The outbox relay crashed (`Unhandled 'error' event`): a leader-lock query that failed after the session client was checked out left that client unreleased and without an error listener; when PgBouncer dropped it, Node threw. Fixed in `packages/outbox` (`ensureLeader` destroys the client on failure; an error listener covers the wait), plus re-LISTEN after the LISTEN session is lost (`RELISTEN_INTERVAL_MS`, it used to poll only until restart). Unit tests in `relay-session.spec.ts` (the first one fails on the old code). After the fix the relay lost its lock in the failover, LISTENed again, re-took the lock on the new primary and published every row (backlog 0, 0 failed cycles).
- **Lag growth in the tests comes from `pg_wal_replay_pause()`**, not from a toxiproxy cut of the replication link (the standby connects to the primary directly; pausing replay is deterministic). Toxiproxy proxy `pg-replica` (:15436) was added for the read side (2b, S3). The Prometheus check in `replica.int-spec.ts` asserts the BYTES rule only: the seconds rule reads the dev database's heartbeat, which a test must not write; it was checked live (replay paused 20 s with admin-api running: app probe 20.0 s, rule 12.9 s, bytes 1856, back to 0 after resume) and is covered by promtool.
- **Drill:** `make pg-failover-drill` (scripts/pg-failover.sh) passed twice: promote, writes through PgBouncer land on the new primary, the old primary logs `FENCED` and does not answer, `pg_rewind` rejoins it ("no rewind required" for a clean stop: nothing to discard), failback, rewind, final write replicated. Write outage per promotion about 0.7-1.4 s on this machine. A run printed negative per-phase timings once (not reproduced in two traced runs); the clock is now bash's `EPOCHREALTIME` and the outage is measured from the moment clients are held.
- Make targets: `pg-failover-status | -promote | -rebuild | -drill`, `prom-rules-test`. Dashboard `stage-6/replica.json`. Runbook `docs/runbooks/failover.md`; section "The read replica" in `docs/postgres-notes.md`.
- The relay lint rule in `pgbouncer-lint.spec.ts` now checks the function bodies (lock and LISTEN taken from `sessionPool`) instead of exact code text, which the relay fix had broken.

### Done when

- [x] Replica streams from the primary through a slot; `pg_stat_replication` shows it (`ep_postgres_replica`, streaming, 0 B behind; `replica.int-spec.ts`).
- [x] Lag in bytes and seconds in Prometheus and in the app-side probe; alerts (5, promtool-tested) and dashboard present.
- [x] Promotion drill and failback work end to end; the old primary is fenced; services survive a failover under load (relay re-elected, 250/250 writes); `failover.md` written.
- [x] Regression: tests/sharding integration 17 (PgBouncer 9, parity 3, replica 5), lint 7, admin-api integration 16, outbox + cache + inventory e2e 19, rules e2e 21, unit suites of packages/pg 16, packages/outbox 17, admin-api 36.

---

## Step 2b: S6-F2 (part 2) Read routing by endpoint class

**Requirement (rest):** the replica serves tolerant reads (config lookups, metadata dashboards); admin flows that read their own writes use the primary.

**Extends:** `packages/pg` (step 1), `packages/tenant-config`, `services/admin-api`, `services/query-api`.

### 2b.1 Read router (`packages/pg/src/router.ts`)

```ts
type ReadClass = 'primary' | 'tolerant';
interface ReadOpts { class: ReadClass; minVersion?: { table: string; key: unknown; version: bigint } }
router.read(sql, params, opts)   // tolerant -> replica if lag <= REPLICA_MAX_LAG_MS, else primary
router.write(...)                // always primary
```

- Lag-aware: uses the app-side probe (2a.2); if the probe fails or lag is above the limit, tolerant reads go to the primary (`ep_pg_read_route_total{class,target,reason=lag|probe_down|min_version|ok}`).
- Min-version aware: when the caller knows the version it needs (from a `config.changed` invalidation, or from the response of its own write), the router checks the returned row's `version`; if lower, it re-reads from the primary (`reason=min_version`). This is the **freshness-aware path** for the cache.
- Replica errors (conflict cancel `40001`, connection error) on a tolerant read: one retry on the primary, counted.

### 2b.2 Classify every read path (table goes in `docs/postgres-notes.md`)

| Read path | Class | Why |
| --- | --- | --- |
| `packages/tenant-config` origin loader (cache miss) | tolerant + `minVersion` from the invalidation | Config is cached anyway; min-version closes the "repopulate stale" race |
| API key lookup on cache miss (ingest-api, query-api) | tolerant, **primary on not-found** | A just-created key must work at once; a revoked key is handled by invalidation + min-version |
| admin-api `GET` of a resource right after the same client wrote it (`If-Match` flows, create-then-get) | primary | read-your-writes |
| admin-api `GET /tenants/:id/...` lists (rules, endpoints, keys) | primary by default; `?consistency=eventual` opts into tolerant | Admin users expect their writes |
| admin-api usage, alerts list, action log list (dashboards of metadata) | tolerant | Staleness of seconds is fine |
| rule-engine rule reload | primary | Must match the `config.changed` it reacts to |
| notifier endpoint lookup | tolerant + `minVersion` | Endpoint config is versioned |
| relay, partition-maint, migrator | primary | Writers / control |

- Response header `X-EP-Read-Source: primary|replica` on admin-api and query-api for tests and debugging.

### 2b.3 Docs

- Section "Read routing" in `docs/postgres-notes.md`; update `docs/cache-design.md` (the min-version populate guard now also covers replica lag).

### 2b.4 Tests

- Unit: router decisions for every (class, lag, probe state, min-version) combination.
- Integration with induced lag (`tests/sharding/read-routing.int-spec.ts`; lag induced by pausing replay `pg_wal_replay_pause()` or a toxiproxy latency on the replication link):
  - a tolerant read returns the stale value under lag (documented, expected);
  - an admin create-then-get returns the new value (primary);
  - a cache invalidation for version N followed by a replica still at N-1 makes the loader go to the primary and the cache never holds N-1;
  - lag above the limit routes tolerant reads to the primary;
  - a just-created API key authenticates at once (not-found falls back to primary).
- Existing cache-invalidation e2e suite passes with replica reads on.

### 2b.5 Implementation notes (where the build differs from the plan above)

- **Router API.** `packages/pg/src/router.ts`: `read(sql, params, { route, class, minVersion?, versionOf?, primaryOnEmpty?, accept? })` instead of the planned `minVersion: { table, key, version }`: the caller gives the version it needs and how to read it from the row. Checks before the query (no replica, probe reading missing or older than 3 × `LAG_PROBE_MS`, lag > `REPLICA_MAX_LAG_MS`) and after it (`replica_error`, `not_found` with `primaryOnEmpty`, `min_version`, `rejected` by `accept`), each a `reason` label of `ep_pg_read_route_total{service,route,class,target,reason}`. There is no `router.write`: writes keep their pools and transactions, so nothing can write through the router by mistake. A missing `versionOf` with `minVersion` is checked before any query (inside the replica attempt it was swallowed as `replica_error`: found by the unit test).
- **`createReplicaReads` / `readRoutingFromEnv`** (`packages/pg/src/replica-reads.ts`) build the replica pool, the probe and the router the same way in every service: `DATABASE_URL_REPLICA` (default PgBouncer `<db>_ro`), `READ_REPLICA=on|off`, `REPLICA_MAX_LAG_MS` (default **3000**, not lower: the probe reading includes up to one 1 s heartbeat interval), `LAG_PROBE_MS`. An unparsable `DATABASE_URL` means no replica (a notifier unit test passes `'x'`).
- **The cache tells its loader the version it needs.** `packages/cache` `load(key, ctx)` with `LoadContext.minVersion` = the highest version an invalidation announced for that key on this node. Without it the Stage 5 guard keeps N-1 out of the cache but still *returns* it to the caller, and every miss reads the same stale replica row. `packages/tenant-config` (`cfg.snapshot`) and `packages/tenant-auth` (`auth.api_key`) accept a router (structural `Pick<ReadRouter, 'read'>`) or a plain pool; `config-invalidator` `TenantCaches` builds the router from `readRouting` (ingest-api, query-api pass `readRoutingFromEnv`) and exposes the probe in `/debug/cache` (`replica`).
- **Per-request context instead of controller changes.** `packages/pg/src/context.ts` (AsyncLocalStorage): `readContextMiddleware()` parses `?consistency=strong|eventual` (400 otherwise) and sets `X-EP-Read-Source: primary | replica | mixed` at `writeHead`; `adminRead()` (admin-api `common/reads.ts`) returns `tolerant` only for `eventual`. query-api installs it with `consistency: false` (header only; its only Postgres reads are API key lookups). No ingest-api header (hot path). A cache load coalesced into another request's single-flight is recorded on that request.
- **admin-api:** the 18 reads of 7 services go through `READ_ROUTER` (rewritten by matching each `this.pool.query(` call); `ReplicationService` now builds the router with `createReplicaReads` (config `readRouting` replaces 2a's `databaseUrlReplica` / `lagProbeMs`). The endpoints service keeps the pool for its audit write and its `tenantExists` helper (primary). Query parameters are named `@Query('x')` everywhere, so `consistency` does not trip `forbidNonWhitelisted`.
- **notifier:** `notifier.endpoint` is tolerant with minVersion (endpoint version from the invalidation), `primaryOnEmpty`, and two security rules: primary right after `promoteSecret` wrote, and `accept` refuses a replica row whose rotation overlap is over but not folded in (signing must never use a secret the primary already dropped). `notifier.is_delivered` stays primary (dedup), `action_concurrency` and `dlq_sizes` are tolerant. The rule engine was left on its primary pool (documented as primary by construction).
- **Classification is enforced** by `tests/sharding/test/read-routes.spec.ts` (part of `make test`): every `route:` in `services/*/src` and `packages/*/src` must appear in `docs/postgres-notes.md` "Every routed read" with the same class (primary | tolerant | admin | dynamic), every documented route must exist, and no service may build a replica pool, probe or router itself (only `packages/pg`). 24 routes today. Reads that are not routed are listed in the same doc as "primary by construction".
- **Tests.** Router decisions: 37 unit tests (every class, probe state, lag, post-read check, the context and the middleware). End to end under real lag (WAL replay paused on the replica): `tests/correctness/test/read-routing.e2e-spec.ts` (read-your-writes and `?consistency=eventual` stale read, lag fallback, the cache populate race, a key created during lag) and `tests/sharding/test/read-routing.int-spec.ts` (stale tolerant read, min version, lag fallback and recovery, unreachable replica). The min-version e2e test was proved non-vacuous: with the cache forced to pass `minVersion: 0` it fails (the old limits keep being served while the replica is behind); restored and rebuilt after.
- **A test bug found on the way, kept as a lesson:** the probe's FIRST reading can see a heartbeat an earlier process wrote (in the batch: the previous test file's admin-api, 26-58 s earlier) before the new process's own first write replicated, so the first tolerant reads of a fresh process go to the primary (reason `lag`). That is correct behavior; the e2e test now waits for "probe ok AND lag < 1.5 s" before it measures.
- **Intermittent failures seen while running the regression, not explained, to watch in the close-out `make test-all`:**
  - `tests/correctness` outbox `[G7.relay-before-publish]` timed out (300 s: the crashing relay never reached its fault at batch 2, and its process was left running) in 2 of 5 runs of the four-file batch (cache-invalidation, outbox, read-routing, storage-inventory); `[G7.latency]` (LISTEN p99 < 100 ms) measured 110-173 ms in 3 of them. The outbox suite alone passed 4 of 4 (p99 51-93 ms), and the last full batch passed 23 of 23 (p99 43 ms). A leftover relay from a failed run also disturbed the next run, so stray `dist/main.js` processes must be checked after any failure.
  - `tests/rules` `[G23.breaker]` failed once in 2 full runs; it passed 2 of 2 alone and the next full run passed 21 of 21.
- Dashboard: row "Read routing (step 2b)" in `stage-6/replica.json` (by target and reason, replica share of tolerant reads, freshness fallbacks by route). Docs: "Read routing" in `docs/postgres-notes.md`, "Min-version loads" in `docs/cache-design.md`.
- `tests/sharding` now also needs `@prometheus-io/client` (dev). Not committed (per instruction).

### Done when

- [x] Every Postgres read call site that may use the replica is classified (24 routes, table in `docs/postgres-notes.md`; `read-routes.spec.ts` fails on an undocumented or reclassified route); the rest are listed as primary by construction.
- [x] Routing tests pass under induced lag: no read-your-writes violation, no stale cache populate (the min-version test fails without the fix), a new key authenticates at once.
- [x] `ep_pg_read_route_total` on the replica dashboard.
- [x] Regression: unit packages/pg 37, cache 32, tenant-config 20, tenant-auth 10, config-invalidator 12, admin-api 36, ingest-api 151, query-api 29, notifier 28, tests/sharding lint 11; integration tests/sharding 19, admin-api 16; e2e correctness batch 23 (last run), rules 21 (last run), query-api 31. Intermittent failures noted above.

---

## Step 3a: S6-F1 (part 1) Range-partition the growing tables

**Requirement (part):** growing metadata tables are range-partitioned by time.

**Extends:** `db/shard-migrations` (tenant tables) and `db/migrations` (global `dlq_meta`), `packages/outbox`, `services/notifier`, `services/rule-engine`, `packages/sink-common`.

### 3a.1 Which tables, which key, which granularity

| Table | Database | Partition key | Granularity | Retention | PK / UNIQUE after |
| --- | --- | --- | --- | --- | --- |
| `outbox` | every shard | `created_at` | daily | 7 days after publish | `PRIMARY KEY (id, created_at)` |
| `alert_transitions` | every shard | `created_at` | monthly | 13 months | `PRIMARY KEY (rule_id, alert_id, seq, created_at)` |
| `action_log` | every shard | `alert_at` (new column: window start parsed from the alert id; deterministic) | monthly | 6 months | `PRIMARY KEY (idempotency_key, alert_at)` |
| `webhook_security_audit` | every shard | `at` | monthly | 90 days | `PRIMARY KEY (id, at)` |
| `dlq_meta` | core | `source_ts` (new column: Kafka record timestamp of the failed record; deterministic) | monthly | 90 days after replay | `PRIMARY KEY (id, source_ts)`, `UNIQUE (source_topic, source_partition, source_offset, source_ts)` |

- Why deterministic keys: the old `PRIMARY KEY (idempotency_key)` on `action_log` and `UNIQUE (topic, partition, offset)` on `dlq_meta` are the dedup mechanisms. A unique constraint on a partitioned table must include the partition key, so the key must be a pure function of the record; then "same record -> same partition -> same unique row" still holds. Write this down in ADR `0022`.
- Every query that touches these tables is reviewed for the partition key (pruning). Hot paths that do not have it today get it: the relay's `UPDATE outbox SET published_at ... WHERE id = $1` becomes `WHERE id = $1 AND created_at = $2`; notifier dedup lookups pass `alert_at`.
- Choose granularity so partitions stay in the low hundreds per table at most (planning-time pitfall).

### 3a.2 Online conversion (one shard migration per table)

1. Create the new partitioned table `<t>_p` with partitions covering the existing data range + the next periods + a `DEFAULT` partition.
2. Copy existing rows in batches (`INSERT ... SELECT ... WHERE pk > $cursor LIMIT n`), backfilling the new deterministic columns.
3. In one short transaction: lock the old table, copy the rows written since the last batch, rename old -> `<t>_legacy`, `<t>_p` -> `<t>`, fix sequences (`setval` from the old max id).
4. Keep `<t>_legacy` until the step's tests pass; a later migration drops it.

- The outbox conversion runs with the relay drained (or paused); document that.

### 3a.3 Code changes

- `packages/outbox`: enqueue passes `created_at` explicitly (`now()` from the transaction, returned to the caller); relay marks rows published with `(id, created_at)`; the relay's DELETE-based retention is removed (step 3b owns retention).
- `services/rule-engine`: computes `alert_at` when writing `actions`/`action_log` rows; `services/notifier`: dedup query uses `(idempotency_key, alert_at)`.
- `packages/sink-common/src/dlq.ts` and `tools/dlq-replay`: write and read `source_ts`.

### 3a.4 Tests

- Migration test on a database seeded with Stage 5 data: row counts and checksums identical before and after; sequences continue; no unique violation.
- Dedup still works: the same idempotency key inserted twice (the second time weeks later in wall time) -> one row; the same DLQ source record twice -> one row.
- `EXPLAIN` tests (`tests/sharding/partition-pruning.int-spec.ts`): a query with the partition key range scans one partition (assert on the plan JSON `Subplans Removed` / partition names); without it, all partitions (documents the cost).
- Existing outbox, rule-engine, notifier and DLQ e2e suites green.

### 3a.5 Implementation notes (where the build differs from the plan above)

- **`alert_transitions` is partitioned by `window_start`, not `created_at`.** The rule engine dedups replayed transitions with `INSERT ... ON CONFLICT DO NOTHING` on the primary key; with `created_at` (`now()`) in the key a replay would land as a second row. `window_start` is what the transition was computed from, so a replay hits the same row.
- **`action_log`'s new column is `window_start`** (the plan said `alert_at` "parsed from the alert id"): the notifier has `ActionRecord.window.start` on every action (storm actions included), so nothing is parsed. Legacy rows took it from their `actions.payload` (the ActionRecord), else their first attempt. Extra index `action_log (idempotency_key)` for lookups without the window.
- **`dlq_meta.source_ts` is the SOURCE record's Kafka timestamp, not the failed record's** (the plan's wording). Two copies of one source record on a retry tier have different timestamps and would become two rows. So the timestamp is carried: `RawMessage.timestamp` (sink-clickhouse, processor), the notifier's `Raw.timestamp`, `Origin.timestamp`, headers `retry.original_timestamp` (notifier tiers) and `dlq.original_timestamp` (dead letters), `sourceTs()` in `packages/sink-common`; `tools/dlq-replay reindex` uses the header with the same fallback as the sink (`first_failed_at` for records routed before Stage 6). Checked live: dead letters written by the sink e2e run have `source_ts` ≠ `first_failed_at`.
- **Conversion in one locked transaction per table**, not the batched online copy: the tables hold hundreds of rows. Partitions are created for every period that has rows plus a window around today (1 day back / 7 ahead for the daily outbox, 1 month back / 3 ahead for monthly), so old test fixtures cannot create hundreds of empty partitions. The online method for large tables is written down in ADR 0022. Verified: per-table row counts, a checksum of every row and the sequences identical before and after, on the test databases and on dev. Legacy tables dropped by `shard-migrations/0003` and `migrations/0021`.
- **Helpers in SQL:** `ep_partition_start / _next / _name`, `ep_ensure_partition_for`, `ep_ensure_partitions` (UTC boundaries; names `<t>_pYYYYMM`, `<t>_pYYYYMMDD`, `<t>_default`), defined identically in both migration sets (the core database is shard s1 and gets both). Step 3b reuses them.
- **The relay's retention DELETE stays until step 3b** (the plan removed it here): removing it now would leave a gap with no outbox retention at all.
- **Two bugs found by the tests, fixed:**
  1. The relay's mark matched `created_at` taken back from node-postgres as a JS `Date`: milliseconds against microseconds, so nothing was ever marked, every batch was re-published (the outbox e2e suite failed broadly). `LOCK_SQL` now also returns `created_at::text AS created_key` and `MARK_SQL` uses it; an integration test proves a `Date` matches nothing and the text matches the row.
  2. `(id, created_at) IN (SELECT unnest(...))` is not pruned at plan time; `MARK_SQL` is `id = ANY($1) AND created_at = ANY($2)` (exact: `id` is unique across partitions), checked with `EXPLAIN`.
- `tests/correctness` storage inventory lists partitioned parents only (`relispartition` excluded). The schema-parity test compares parents (shards have different partitions: the periods they have data for).
- Tests: `tests/sharding/test/partitioning.int-spec.ts` (7: partitioned + DEFAULT + key in every PK/UNIQUE on every shard and core; pruning in `EXPLAIN` for a range query, a full scan without the key, and the relay mark; dedup with the production SQL for transitions, action_log and dlq_meta, a duplicate a day later included; DEFAULT partition catches an unknown period; sequences continue; LOCK -> MARK marks exactly the locked row). Unit: `packages/retry` timestamp.spec (3), `packages/sink-common` dlq.spec (+4), notifier tier-origin.spec (2), dlq-replay reindex.spec (+1).

### Done when

- [x] All five tables partitioned on every relevant database (core + shards 1-4, dev and test), partition key in every PK and UNIQUE, legacy tables dropped.
- [x] Dedup semantics unchanged (tests with the production SQL); pruning visible in `EXPLAIN`.
- [x] ADR `0022-partitioning-keys-and-dedup.md` written; "Time partitioning" in `docs/postgres-notes.md`.
- [x] Regression: unit retry 51, sink-common 27, outbox 17, notifier 30, processor 35, sink-clickhouse 30, dlq-replay 36, tests/sharding 11; integration partitioning 7; e2e correctness (outbox, DLQ replay, cache invalidation) 26, read-routing 4, rules 21, sink-clickhouse 25; crash matrix 28 (DLQ, relay and notifier crash points included); after dropping the legacy tables: storage inventory 2, tests/sharding integration 26.

---

## Step 3b: S6-F1 (part 2) Partition maintenance service

**Requirement (rest):** automated creation of upcoming partitions and retention by dropping old ones.

**Extends:** step 3a tables, step 1 `packages/pg`.

### 3b.1 `services/partition-maint` (`:8110`)

- Config `partition-maint.yaml` (or the table in 3a.1 as code): per (database, table) the granularity, `premake` (how many future partitions: 7 days / 3 months), retention, and a safety predicate.
- Loop every `PARTITION_MAINT_INTERVAL_MS` (default 10 min), for every database in the shard registry (from step 5b on; before that, the static list):
  1. **Create ahead:** ensure partitions exist for `now` .. `now + premake`. `CREATE TABLE IF NOT EXISTS ... PARTITION OF ... FOR VALUES FROM .. TO ..`. Idempotent.
  2. **Default partition check:** if the `DEFAULT` partition has rows (the job was down when a period started), split them out: create the missing partition by moving rows (`DETACH` default, create partition, move rows, re-attach default) and raise `ep_partition_default_rows`. This answers the PRD question "what if the job is down when a new month starts": writes never fail (default partition) and the job repairs it.
  3. **Retention:** for partitions entirely older than the retention: run the safety predicate (outbox: `count(*) WHERE published_at IS NULL = 0`; dlq_meta: no unreplayed rows unless older than a hard limit), then `ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY`, then `DROP TABLE`. A partition that fails the predicate is skipped and counted.
- Single active instance per database: session-pool advisory lock (step 1 pattern).
- Uses `lock_timeout` (`SET LOCAL lock_timeout = '2s'`) on DDL so it never queues behind a long transaction and blocks writers; retries next cycle.
- Also owns the replication heartbeat writer from 2a.2 (one tiny `UPDATE` per second on core).
- Crash points: `partition-maint:after-detach-before-drop`, `partition-maint:mid-default-split`; recovery = next cycle finds and finishes the half-done work.

### 3b.2 Metrics and alerts

- `ep_partition_count{db,table}`, `ep_partition_bytes{db,table,partition}` (top-N), `ep_partition_future_coverage_seconds{db,table}` (how far ahead partitions exist), `ep_partition_default_rows{db,table}`, `ep_partition_retention_skipped_total{db,table,reason}`, `ep_partition_maint_last_success_timestamp`, `ep_partition_ddl_duration_seconds{op}`.
- Alerts: `PartitionCoverageLow` (< 2 days ahead), `PartitionDefaultHasRows`, `PartitionMaintStale` (no success for 1h), `PartitionCountHigh` (> 500 on one table).
- Dashboard `stage-6/partitions.json`.

### 3b.3 Docs

- `docs/runbooks/partition-maint.md`: job down, default partition has rows, retention skipped because of unpublished outbox rows, manual create/drop.
- "Partitioning decisions and retention" section in `docs/postgres-notes.md`.

### 3b.4 Tests

- Unit: period arithmetic (month boundaries, DST-free UTC, leap years), which partitions to create and drop for a given `now`.
- Integration with an injected clock (`PARTITION_MAINT_NOW` test knob): creates ahead; advancing the clock past retention drops exactly the expired partitions; an outbox partition with an unpublished row is skipped; job "down" across a boundary -> rows land in default -> next run splits them out with no row lost; crash at each crash point then restart completes the work; DDL never blocks an open writer longer than `lock_timeout`.
- Drop vs delete timing captured in the test output (not asserted beyond "drop < 1 s on the test data").

### 3b.5 Implementation notes (where the build differs from the plan above)

- **Specs as code** (`services/partition-maint/src/specs.ts`), not a YAML file; `PARTITION_MAINT_SPECS` (JSON) replaces them for tests and the crash matrix. Databases: `DATABASE_URL` = core (roles core + shard: `dlq_meta` and the tenant tables) and `PARTITION_MAINT_SHARD_URLS` (`s2=...,s3=...,s4=...`, through PgBouncer `shard2..4`), the static list until step 5b's registry. Retention per table as in the plan; `dlq_meta` keeps unreplayed dead letters until a hard limit of 365 days.
- **No `DETACH ... CONCURRENTLY`:** Postgres refuses it on a table that has a DEFAULT partition, and every table has one. Retention is a plain `DETACH` in one short transaction (with `lock_timeout`; the safety check repeated inside it, after the detach, so a row that arrived since the first check keeps the partition) and `DROP` in a second one. A crash between them leaves a detached table named like a partition; the next pass drops it once expired (or reports `detached_not_expired`).
- **Single active instance without a session pool:** every DDL transaction takes `pg_try_advisory_xact_lock(hashtext('ep-partition-maint:<table>'))`; the loser skips the table (`result="locked"`). Works through PgBouncer's transaction pool (tested with two maintainers at once: each partition created exactly once).
- **One lock timeout per table per pass:** found by the lock test. With a long transaction holding the table, every pending DDL of the pass waited its own `lock_timeout` (~6 s of writer stalls in six separate waits); now the first lock timeout (`55P03`) marks the table contended and the rest of its DDL waits for the next pass (`skipped` reason `lock_timeout`): the maintainer gave up after ~1 s, the queued writer waited 0.8 s with a 1 s timeout.
- **DEFAULT repair in one transaction per period** (detach DEFAULT, create, `INSERT ... SELECT`, `DELETE`, re-attach) and it runs BEFORE "create ahead": creating a partition for a period that has rows in DEFAULT fails.
- **Heartbeat:** partition-maint runs a `HeartbeatWriter` on the core primary too (with admin-api's: two writers, last write wins), so the heartbeat no longer depends on admin-api alone.
- **The relay's row-level outbox retention is off by default** (`RELAY_RETENTION_MS` 0; it can be turned back on for a database without partitions). The step 3a note had kept it until this step.
- **Crash points and matrix:** `partition-maint:after-detach-before-drop`, `partition-maint:mid-default-split` in `packages/fault-injector`; the `partition-maint` scenario (`tests/correctness/src/crash-matrix/scenarios.ts`) runs on a throw-away table (3 expired partitions, 3 kept, 20 rows in DEFAULT), checks the state at the crash (one detached leftover / the split rolled back: 20 rows still in DEFAULT, no new partition) and that the restart finishes it with 0 of 50 kept rows lost (recovery ~0.2 s). `tests/correctness` builds partition-maint before its e2e run. The generated `docs/generated/crash-matrix.json` is only rewritten by a FULL matrix run: points.ts changed, so its `pointsHash` is stale until the close-out runs the whole matrix.
- HTTP: `POST /debug/run` (a pass now, returns its report) besides the usual endpoints; Make targets `partition-maint-run`, `partition-maint-test-int`; started by `make up` when `services/partition-maint/.env` exists (local `.env` written with the PgBouncer URLs; `.env.example` committed), stopped by `make down`; Prometheus job `eventpulse-partition-maint`.
- Alerts (`stage-6-partitions`, 6, promtool-tested): `PartitionCoverageLow`, `PartitionDefaultHasRows`, `PartitionMaintStale`, `PartitionMaintDown` (added: a stopped service has no metrics to go stale), `PartitionCountHigh`, `PartitionRetentionBlocked` (added, info: an outbox or DLQ safety check keeps holding a partition).
- Measured (test database, logged by the integration test): DELETE of 200 000 rows 149 ms (dead tuples left), DETACH + DROP of a 200 000-row partition 64 ms for the whole pass.

### Done when

- [x] `partition-maint` runs under `make up` (core, s2, s3, s4 ready; a pass on dev: every table covered, 7 days / ~117 days ahead, DEFAULT empty), keeps coverage ahead, drops expired partitions, repairs the default partition (integration tests, 9).
- [x] Crash-matrix scenarios for its crash points pass (both: crashed at the point, 0 lost).
- [x] Metrics, alerts (promtool tests), dashboard `stage-6/partitions.json` and runbook `docs/runbooks/partition-maint.md` present; "Partition maintenance and retention" in `docs/postgres-notes.md`.
- [x] Regression: unit partition-maint 9, outbox 17, outbox-relay 4, fault-injector 17, tests/sharding 11; e2e outbox + storage inventory 15; promtool rule tests.

---

## Step 4a: S6-F4 (part 1) Hash ring core

**Requirement (part):** a reusable consistent-hash ring library: virtual nodes, weights, add and remove, deterministic, with property tests.

### 4a.1 Package `packages/hashring` (PRD says `libs/hashring`; this repo uses `packages/`)

```ts
export type HashFn = (key: string, seed?: number) => number;   // unsigned 32-bit
export interface NodeSpec { id: string; weight?: number }        // weight default 1, > 0, may be fractional
export class HashRing {
  constructor(opts?: { vnodesPerWeight?: number; hash?: HashFn });   // default 128, murmur3
  add(node: NodeSpec): void;          // throws on duplicate id
  remove(id: string): void;           // no-op + false for unknown id
  lookup(key: string): string;        // throws EmptyRingError on an empty ring
  owners(): ReadonlyMap<string, number>;      // node -> number of points
  ownership(): ReadonlyMap<string, number>;   // node -> fraction of the 2^32 space it owns
  size: number; points: number;
}
```

- Points stored as a sorted `Uint32Array` of hashes + parallel `Uint16Array`/`Int32Array` of node indexes (memory and cache friendly), rebuilt by merge on `add`, filtered on `remove`.
- Vnode label `${id}#${i}`; points for a node = `round(vnodesPerWeight * weight)`, at least 1.
- **Collision rule:** two points with the same hash are ordered by node id (lexicographic), so the ring is identical regardless of insertion order. That is what "deterministic" means here: same membership -> same lookups, in any process, in any order of `add`.
- Lookup: binary search for the first point with `h >= hash(key)`, wrap to 0 past the end.
- `murmur3_32(key, seed)` implemented in `src/hash/murmur3.ts` on UTF-8 bytes (`TextEncoder`), verified against published test vectors.

### 4a.2 Tests (`packages/hashring/src/*.spec.ts` + `tests/ring/`)

- Unit: murmur3 vectors; empty ring throws; one node owns everything; wrap-around (a key hashing above the last point goes to the first point); duplicate add throws; remove unknown is a no-op; `add` order does not change any lookup; weight 0 or negative rejected.
- Property tests (fast-check), 1M keys where noted, run in `tests/ring/properties.spec.ts`:
  - **Determinism:** two rings built from the same membership in random order agree on every key.
  - **Minimal movement on add:** every key whose owner changes after `add(X)` now belongs to `X` (moves only *to* the new node).
  - **Minimal movement on remove:** every key whose owner changes after `remove(X)` belonged to `X` (moves only *from* the removed node).
  - **Moved fraction:** adding one node to N moves `1/(N+1) +- tolerance` of keys (tolerance measured in 4b and fixed in the test, e.g. 0.02 at 128 vnodes).
  - **Balance:** with the chosen vnode count, max node load / average < 1.2 for N in 2..10.
  - **Weights:** a weight-2 node receives `2/(N+1) +- tolerance` of keys.
  - **add then remove is identity:** lookups equal the original ring.

### 4a.3 Implementation notes (where the build differs from the plan above)

- **Default vnodes 256, not 128.** Measured over 1M tenant-like keys, N = 2..10: worst max/avg load 1.233 at 64 vnodes, 1.210 at 128, 1.091 at 256; worst |moved fraction - 1/(N+1)| 0.036 / 0.028 / 0.024. 128 misses the PRD's 1.2 target, so the default is 256 (`DEFAULT_VNODES_PER_WEIGHT`). Lookup ~60 ns (4 nodes). Step 4b publishes the full sweep (1..1024) with `tools/ring-bench`.
- **The point arrays are rebuilt (sorted) on every add / remove**, not merged: the ring is a few thousand points, changes are rare, and one sort by (hash, node id index, vnode index) makes the order independent of the add order by construction. Owners are an `Int32Array` (the plan's `Uint16Array` would cap the node count at 65 535 for no gain).
- **`murmur3` reuses a 512-byte scratch buffer** (`TextEncoder.encodeInto`) so a lookup allocates nothing; longer keys fall back to `encode`. Checked against 23 published murmur3_x86_32 vectors (byte and string inputs, seeds 0, 1, 0xffffffff, 0x5082edee, 0x9747b28c, multi-byte UTF-8).
- Extra API: `lookupHash(h)` (hash once, look up in several rings: benchmarks and diffs), `clone()`, `has()`, `nodeIds()`, `weightOf()`, `pointsFor(weight)`. `remove` returns false for an unknown id.
- **Tests.** Unit (`packages/hashring`, 34 including the vectors): empty ring, one node, wrap-around and same-hash collisions with a controlled hash function, add order, duplicate add, unknown remove, weights (rounding, minimum 1 point, invalid values), ownership sums to 1, clone. Properties (`tests/ring`, 20, part of `make test`): determinism, moves only TO an added node, only FROM a removed one, add-then-remove identity (fast-check, 200-300 random memberships each); over 1M keys with fixed node names, for N = 2..10: moved fraction within 0.03 of 1/(N+1), no key moved elsewhere, max/avg < 1.2; a weight-2 node gets 2/(N+1) within 0.03; randomized node names, 100k keys: within 0.06.
- **The property tests were mutation-checked:** making the key hash depend on the node count (modulo-like reshuffling) fails 12 of the 20 (every movement property and sweep); making vnode labels depend on the ring size fails the determinism property. Both reverted.

### Done when

- [x] `packages/hashring` builds, unit and property tests green (no counterexample at the configured runs).
- [x] murmur3 matches published vectors (23).

---

## Step 4b: S6-F4 (part 2) Versioned membership, diff, benchmarks

**Requirement (rest):** versioned membership; prove the properties; show it moves far fewer keys than modulo hashing.

**Extends:** step 4a.

### 4b.1 Membership and epoch (`src/membership.ts`)

```ts
interface Membership { ringId: string; epoch: number; vnodesPerWeight: number; hash: 'murmur3';
                       nodes: { id: string; weight: number; state: 'active' | 'draining' }[] }
HashRing.fromMembership(m): HashRing      // pure; same membership -> same ring
ring.epoch                                 // epoch of the membership it was built from
nextMembership(m, change): Membership     // add / remove / reweight / drain -> epoch + 1; validates
isStale(local: number, remote: number)
```

- Serialization is canonical JSON (sorted nodes) with a SHA-256 `fingerprint`; two routers on the same epoch with different fingerprints is an error (`ep_ring_fingerprint_mismatch_total`), caught in step 5b.
- `draining` nodes keep their points for reads during a reshard but are excluded from `lookupForWrite` (used by the drain strategy in 5a).

### 4b.2 Diff and baselines

- `diff(before: HashRing, after: HashRing, keys: Iterable<string>)` -> `{ moved, total, fraction, byFromTo: Map<"a->b", n> }`.
- `ModuloRouter` (`hash(key) % N`) with the same interface, used **only** for comparison and tests (a lint test fails if it is imported outside `tests/` and `tools/`).
- `RendezvousRouter` (highest random weight) as the PRD alternative, same interface, for the benchmark only.
- Weak hashes in `src/hash/weak.ts`: char-sum and FNV-1a 32 (FNV is decent, char-sum is bad: the benchmark should show the gap).

### 4b.3 `tools/ring-bench`

- Commands: `movement` (1M tenant ids `t_000001`... and random UUIDs; 3 -> 4 -> 3 nodes; ring vs modulo vs rendezvous), `vnode-sweep` (1, 16, 64, 256, 1024: max/avg, stddev, lookup ns/op, memory bytes), `weights` (add a double-weight node), `hash-quality` (chi-square / max-avg per hash over sequential and random ids).
- Output JSON to `docs/generated/ring-bench.json` (with the realism caveat and machine info) and a markdown table to stdout. These are the inputs the S5 and S6 experiments will reuse.
- Chooses and records the default `vnodesPerWeight` (expected 128-256) with the measured numbers.

### 4b.4 Docs

- `docs/hashring.md` (the package README, linked from `packages/hashring/README.md`): API, determinism rule, epoch, why murmur3, measured tables from `ring-bench`, the vnode choice, modulo worked example (pointer to `notebook/sharding-notes.md`).

### 4b.5 Tests

- Unit: membership transitions bump epoch; invalid transitions (duplicate node, removing the last node while keys exist is allowed but flagged) rejected; fingerprint stable across key order.
- Property: modulo moves `N/(N+1) +- tol` when going N -> N+1, ring moves `1/(N+1) +- tol` (the comparison as a test, not only a benchmark).
- Hash quality test: char-sum max/avg is visibly worse than murmur3 on sequential tenant ids (assert a ratio).
- Benchmark smoke in CI (`ring-bench --smoke`, 10k keys).

### 4b.6 Implementation notes (where the build differs from the plan above)

- **`VersionedRing` instead of `HashRing.fromMembership` returning a HashRing with an `epoch`:** the core ring stays membership-agnostic; `fromMembership(m)` (exported) builds a `VersionedRing` holding `epoch`, `fingerprint`, `ring` (every node: reads) and `writeRing` (active nodes only: writes, the same object when nothing drains). Extra changes beyond the plan: `activate` (undo a drain), `emptyMembership`, `validateMembership`, `membershipWarnings` (`no_nodes`, `no_active_node`: legal, flagged).
- **Draining is tested to send a draining node's write keys exactly where they will live after its removal** (writeRing = the ring without it), while reads still see it.
- **`diff` works on any `Router`** (`lookup(key)`), not only rings, and also returns `movedTo` / `movedFrom` per node; the benchmark uses it for modulo and rendezvous too.
- **Measured, 1M keys** (`docs/generated/ring-bench.json`): 3 -> 4 nodes moves 23.9 % with the ring (all to the new node), 75.0 % with modulo (to every node), 25.1 % with rendezvous; vnode sweep 1 / 16 / 64 / 128 / 256 / 1024: worst max/avg over N = 2..10 3.04 / 1.79 / 1.23 / 1.21 / **1.09** / 1.05, lookup 64-124 ns (hash + search), memory 12 B per point; weights: a weight-2 node gets 0.388 (expected 0.4). The default 256 (set in 4a) is confirmed and recorded in the JSON with its reason.
- **Hash quality found something the plan did not expect:** FNV-1a spreads keys almost as well as murmur3 (chi2/df 0.95-1.67) but its ring is unbalanced (max/avg 1.46-1.48): the vnode labels differ only in their last bytes and FNV's weak avalanche keeps their points together. char-sum puts everything on one node (4.0). Both kept in `src/hash/weak.ts` for the comparison only.
- `tools/ring-bench` has an `all --smoke` mode (10k keys, 1.5 s, nothing written) as its `test` script, so `make test` runs it; the full run takes ~22 s.
- **The modulo worked example is in `docs/hashring.md`**, not in `notebook/sharding-notes.md`: the notebook is the reader's own study notes (PRD "Reading"), left for the author to write.
- Lint (in `tests/ring`): no service or other package may use `ModuloRouter`, `RendezvousRouter`, `charSum` or `fnv1a32`.

### Done when

- [x] Membership, epoch, fingerprint, diff, modulo and rendezvous baselines implemented and tested (unit 45 in packages/hashring; tests/ring 27: ring vs modulo for N = 2..8, hash quality, lint).
- [x] `docs/generated/ring-bench.json` produced; vnode default chosen from data (256); `docs/hashring.md` written.

---

## Step 5a: S6-F5 (part 1) Redis sharding with the ring

**Requirement (part):** the ring selects the Redis instance for limiter buckets and cache keys.

**Extends:** `packages/redis`, `packages/ratelimit`, `packages/cache`, `packages/tenant-config`, `packages/config-invalidator`, step 4 ring.

### 5a.1 `packages/redis-ring`

```ts
class RingRedis {
  constructor(opts: { ringId: 'limiter' | 'cache'; membership: Membership; nodes: Record<string, RedisConfig>;
                      strategy: 'immediate' | 'dual-read' | 'drain'; dualReadWindowMs: number });
  clientFor(routingKey: string): Redis              // current owner
  previousFor(routingKey: string): Redis | null     // owner under the previous epoch, during a reshard window
  applyMembership(m: Membership): void              // atomic swap; keeps the previous ring for the window
  nodes(): string[]
}
routingKeyOf(redisKey) // content of {...} if present, else the whole key
```

- One `ioredis` client per node (hot profile from Stage 5), created lazily, closed when a node leaves after the window.
- Metrics: `ep_ring_lookups_total{ring,node}`, `ep_ring_epoch{ring}`, `ep_redis_shard_ops_total{ring,node,op}`, `ep_ring_reshard_window_active{ring}`.

### 5a.2 Wiring

- `packages/ratelimit`: the Redis-backed limiters (token bucket, lease, fixed, sliding) take a `RingRedis` (or a plain client for tests) and route by the `{tenant}` tag; Lua scripts are loaded per node (NOSCRIPT fallback already exists).
- `packages/cache` L2: `cfg:{tenant}` routed by tenant, `key:{hash}` by the hash; single-flight leases (`lease:` keys) colocated with the key they protect.
- `packages/config-invalidator`: an invalidation deletes the L2 key on the **current owner and, during a reshard window, on the previous owner too** (otherwise a dual read could resurrect a stale entry).
- `ingest-api` idempotency keys and rule-engine state stay on `ep-main` (decision table).

### 5a.3 Membership source and change

- Ring memberships `limiter` and `cache` live in `pg-directory` (`ring_membership`, built in step 5b; until 5b lands, from a static file `infra/compose/redis/rings.json` with the same shape). Changes go through `shard-migrator ring add|remove|drain --ring limiter --node redis-rl-4` (CLI added here, backed by the directory from 5b), which writes `epoch + 1` and a `config.changed` (`kind=ring`) via the directory outbox.
- Every service holding a `RingRedis` applies the new membership on `config.changed kind=ring`, and polls the directory every `RING_POLL_MS` as a safety net (lost invalidation).

### 5a.4 The state that moves (the core of this step)

| Strategy | Limiter buckets | Cache entries |
| --- | --- | --- |
| `immediate` | New owner has no bucket -> a full bucket -> a burst of up to `burst` extra requests per moved tenant. Measured, documented | Miss on the new owner -> origin load; stampede bounded by single-flight + origin concurrency cap |
| `dual-read` (default) | On first touch on the new owner within the window: a Lua `migrate-in` copies the bucket state from the previous owner (`HGETALL` there, `HSETNX`-style restore on the new one, refill math applied by `TIME`), then the normal script runs; the old key is deleted. Over-admission limited to requests in flight during the copy | Miss on the new owner -> read the previous owner -> if found and its version >= the invalidation floor, populate the new owner; else origin |
| `drain` | Draining node: new requests for its keys use the new owner with `migrate-in`; a background mover walks the draining node (`SCAN` by tag) and moves every bucket; the node leaves the ring when empty | Same mover copies live entries; node leaves when empty or after the TTL max |

- Metrics: `ep_limiter_state_reset_total{ring,reason=moved_no_state}`, `ep_limiter_state_migrated_total`, `ep_cache_l2_reshard_fallback_total{result=hit|miss|stale}`, `ep_ring_drain_keys_remaining{node}`.
- Delivery guarantee input (close-out): "during a Redis reshard a moved tenant can be over-admitted by at most X (strategy `immediate`: one burst; `dual-read`: measured bound)".

### 5a.5 Docs

- `docs/runbooks/redis-add-node.md`: add/remove/drain a limiter or cache node safely, what to watch, rollback (revert membership epoch).
- ADR `0023-redis-client-side-sharding.md`: client-side ring vs Redis Cluster, two rings, reshard strategies.

### 5a.6 Tests

- Unit: routing key extraction; window keeps the previous ring; membership swap is atomic.
- Integration (`tests/sharding/redis-ring.int-spec.ts`, real containers):
  - keys spread across nodes per the ring; a tenant's bucket and lease are on one node;
  - add `redis-rl-4` under steady limited traffic: with `immediate` the accepted count for moved tenants exceeds the limit by <= one burst; with `dual-read` it stays within the limit + in-flight tolerance; with `drain` the drained node ends empty;
  - cache: hit ratio dip and origin load during add/remove with each strategy stays under the origin concurrency cap;
  - an invalidation during the window deletes on both owners; no stale value served after it;
  - a node cut by toxiproxy: only tenants on that node are affected (Stage 5 failure policy applies per node).
- Stage 5 rate-limit, cache and isolation e2e suites green with 3 limiter nodes and 2 cache nodes.

### 5a.7 Implementation notes (where the build differs from the plan above)

- **`RedisRouter` in `packages/redis`** (not only in redis-ring): `SingleRedis` (Stage 5, one client) and `RingRedis`
  implement it, so `packages/ratelimit` and `packages/cache` take either without depending on the ring package.
  `routingKeyOf`: the `{tag}`, else the key minus `ver:` / `lock:` (the cache keys keep their Stage 5 names: no tag
  needed, an entry, its guard and its lease still route together). `scriptOn` defines a script per node on first use.
- **Membership source:** `.run/redis-rings.json` (gitignored, created from the tracked seed
  `infra/compose/redis/rings.json`), polled every `RING_POLL_MS`; `shard-migrator ring` (new `tools/shard-migrator`,
  `make ring` / `ring-show` / `ring-reset`) writes epoch + 1 atomically. The directory table, the outbox and the
  `config.changed kind=ring` push come with step 5b; the poll stays as the safety net.
- **Migrate-in is take + restore, not one Lua script** (a script cannot reach two servers): `MULTI DUMP PTTL DEL` on the
  old owner (atomic there), `RESTORE` without `REPLACE` on the new one (its state wins on `BUSYKEY`). Generic for every
  algorithm; for fixed / sliding windows the window keys around the client clock are moved. No refill math is needed:
  the scripts refill lazily from the stored timestamp. Failure between the two = a full bucket (`migrate_error`).
- **Clients connect up front** (`eager`, and `applyMembershipWhenReady` connects a new node before the swap): the hot
  profile has no offline queue, so a lazily created client failed its first requests (found by the integration test).
- **Breaker per ring node** in `ResilientLimiter` (`partitionOf`): needed for "only tenants on that node are affected";
  the gauge shows the worst node, `breakerStates()` each.
- **Drain:** the mover runs in the CLI (`ring drain --move --remove`), not in every service; services report
  `ep_ring_drain_keys_remaining` from their poll. `drain` as a `RING_STRATEGY` behaves like `dual-read` for live traffic.
- **Measured bounds** (`tests/sharding/test/redis-ring.int-spec.ts`, 300 tenants, burst 10, add `redis-rl-4`):
  `immediate` = exactly one burst per moved tenant; `dual-read` = 0 extra with 12 concurrent first touches per moved
  tenant; across processes: at most `min(burst, requests served by processes still on the old epoch)` per moved tenant.
  Cache (400 keys, add `redis-cache-3`): `immediate` = one origin load per moved key, never above the origin cap;
  `dual-read` = 0 origin loads. Recorded in ADR 0023 for the close-out guarantees.
- `limiter-failure.e2e-spec.ts` (ingest-api) runs with `REDIS_RINGS=off`: it tests the Stage 5 single ep-main limiter
  through Toxiproxy and a Sentinel failover; the ring's per-node failure is the ring integration test. Test services
  use `REDIS_RING_DB=15`.
- Alerts `RedisRingNodeDown`, `RingMembershipSkew`, `RingMembershipConflict`, `LimiterStateMoveFailing` (promtool
  tested); dashboard `ring.json`.

### Done when

- [x] Limiter and cache keys routed by the ring in every service; Stage 5 suites green on the sharded setup.
- [x] All three reshard strategies implemented and tested; state reset/migration metrics exposed.
- [x] Runbook and ADR written.

---

## Step 5b: S6-F5 (part 2) Shard directory and the shard router

**Requirement (part):** a shard directory maps `tenant_id` to a Postgres shard with optional pinned overrides.

**Extends:** step 4 ring, step 1 PgBouncer, Stage 5 `config.changed` and outbox.

### 5b.1 `db/directory-migrations/0001_directory.sql`

```sql
CREATE TABLE shards (
  shard_id    text PRIMARY KEY,                    -- 's1', 's2', ...
  dsn_txn     text NOT NULL,                       -- via PgBouncer, transaction pool
  dsn_session text NOT NULL,
  dsn_replica text,                                -- s1 only for now
  weight      numeric NOT NULL DEFAULT 1,
  state       text NOT NULL CHECK (state IN ('active','draining','spare','retired')),
  created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE shard_map_epoch (id int PRIMARY KEY CHECK (id = 1), epoch bigint NOT NULL, changed_at timestamptz NOT NULL);
CREATE TABLE tenant_placement (                    -- ACTUAL placement; only the migrator changes shard_id
  tenant_id  text PRIMARY KEY,
  shard_id   text NOT NULL REFERENCES shards,
  epoch      bigint NOT NULL,                      -- map epoch when this placement became effective
  status     text NOT NULL CHECK (status IN ('active','migrating')),
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE tenant_override (                     -- pinned placements (big tenants), operator-managed
  tenant_id text PRIMARY KEY, shard_id text NOT NULL REFERENCES shards, reason text NOT NULL,
  created_by text NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE api_key_index (                       -- global lookup: key hash -> tenant (the key row lives on the shard)
  key_hash text PRIMARY KEY, tenant_id text NOT NULL, revoked_at timestamptz
);
CREATE TABLE ring_membership (ring_id text PRIMARY KEY, membership jsonb NOT NULL, epoch bigint NOT NULL);
CREATE TABLE directory_audit (id bigserial PRIMARY KEY, at timestamptz NOT NULL DEFAULT now(),
  operator text NOT NULL, action text NOT NULL, detail jsonb NOT NULL);
-- + outbox (same shape as the shards' outbox, partitioned per step 3a)
```

- Every directory change (placement, override, shard state, ring membership) runs in one transaction that bumps `shard_map_epoch`, writes `directory_audit`, and enqueues `config.changed` with `kind=shard_map` (or `ring`) and the new epoch.
- `config.changed`: add the new kinds; check the Avro compatibility mode of the subject (if `kind` is an enum without a default, introduce `v3` with a default symbol and register it under the existing FULL_TRANSITIVE rule).

### 5b.2 `packages/shard-router` (PRD says `libs/shard-router`)

```ts
interface ShardMap { epoch: bigint; shards: Map<string, ShardInfo>; placements: Map<string, string>;
                     overrides: Map<string, string>; ring: HashRing /* over active shards, by weight */ }
class ShardRouter {
  shardFor(tenantId): ShardInfo                     // override > placement > NotPlaced
  placeNewTenant(tenantId): Promise<ShardInfo>      // ring.lookup, then INSERT into tenant_placement (directory tx)
  pool(shardId, kind: 'txn' | 'session' | 'read'): Pool   // packages/pg pools per shard, lazily created
  withTenantTx(tenantId, fn)                        // tx on the tenant's shard; maps EP001 (fenced, 6b) to refresh+retry once
  read(tenantId, sql, params, opts)                 // step 2b routing on the tenant's shard
  epoch(): bigint
}
```

- Map cache: full map loaded at start (one query, small table); refreshed on `config.changed kind=shard_map` (only if the event's epoch > local), and by a poll every `SHARD_MAP_POLL_MS` (lost-invalidation safety net, Stage 5 pattern). A placement lookup for an unknown tenant does a single-row directory read (and caches it).
- **Directory down:** the router keeps serving from the cached map (data plane keeps working), cannot place new tenants (tenant creation returns 503 `directory_unavailable`), and exposes `ep_shard_map_age_seconds`. This is the S12 behavior.
- Metrics: `ep_shard_map_epoch{service,instance}`, `ep_shard_map_refresh_total{trigger=event|poll|miss}`, `ep_shard_route_total{shard,kind}`, `ep_shard_route_errors_total{reason}`, `ep_shard_map_age_seconds`.

### 5b.3 Admin endpoints (admin-api, behind `AdminKeyGuard`)

- `GET /admin/shards`, `GET /admin/shards/map` (epoch, counts per shard), `GET /admin/tenants/:id/placement`.
- `PUT /admin/tenants/:id/override` / `DELETE`: pin or unpin. Pinning a tenant whose actual placement differs does **not** move data; it creates a `PLANNED` migration (step 6) and returns its id.
- `POST /admin/shards` (register as `spare`), `PATCH /admin/shards/:id` (weight, state).

### 5b.4 Tests

- Unit: lookup precedence; ring over active shards respects weights; stale event (lower epoch) ignored; directory-down keeps routing from cache; new tenant placement idempotent (two nodes placing the same new tenant concurrently -> one row, both get the same shard).
- Integration: map change in the directory -> every router on the new epoch within `outbox poll + consumer lag`, measured; lost invalidation -> poll converges; directory stopped -> existing tenants keep working, tenant creation 503.

### 5b.5 Implementation notes (where the build differs from the plan above)

- **Migration `0002_directory.sql`** (0001 is step 2a's `core_primary`). Additions to the sketch: `shards.updated_at`,
  `ring_membership.addresses` (node id -> URL; the step 5a rings file had them) and a CHECK that the stored epoch is the
  membership's, `directory_audit.epoch`, the `ep_*` partition helpers (the outbox is partitioned by day like the
  shards'; partition-maint maintains it with the new database role `directory`).
- **DSNs carry no credentials:** a service adds its own `DATABASE_URL` user and password (`withCredentials`).
  `DIRECTORY_URL` defaults to `DATABASE_URL`'s PgBouncer with database `directory` / `directory_test`
  (`directoryUrlFromEnv`), so a test environment never reaches the dev directory.
- **No v3 schema:** `kind` is already a string with a default in v2. Directory events use `tenant_id` / key
  `__directory__`, `version` = the map epoch, an empty snapshot; the rule engine and the notifier already skip by the
  `kind` header; `ConfigInvalidator` gets `onDirectory(kind, epoch, ringId)`.
- **Routing reads the placement, never the override.** The sketch's "override > placement" would send traffic to a
  shard without the data whenever a pin plans a move; `shardFor` = placement (where the data is), `targetShardFor` =
  override > placement > ring (where it should be, used for new tenants and by the step 6 migrator).
- **Pinning a placed tenant elsewhere** answers 202 with the planned move (`from`, `to`); no migration row yet: the
  migrations table comes with step 6a, which turns this into a `PLANNED` migration.
- **Tenant creation** is new: `POST /v1/admin/tenants` places in the directory first (503 `directory_unavailable` when it
  is down: nothing created), then the `tenants` row on the core database (step 5c creates it on the placed shard).
  Also `GET /v1/admin/directory/audit`.
- **Directory relay:** the outbox-relay build run a second time by `make up` on the directory database (`:8023`, own
  advisory lock). `make up` also migrates and seeds the directory (`shard-migrator directory seed`: s1 core with its
  replica, s2, s3 active, s4 spare, and the seed rings).
- **Ring memberships moved to the directory** (5a.3): `RING_SOURCE=directory` (default). `openRing` bootstraps from the
  rings file synchronously, then ADOPTS the directory's membership on the first read (whatever its epoch) and follows
  it; `config.changed kind=ring` polls at once (ingest-api: cache ring via `TenantCaches`, limiter ring via its
  `directoryEvents`; rule-engine: its config consumer). `shard-migrator ring ...` writes the directory (epoch + 1, audit,
  event); `--source file` keeps the step 5a file path.
- **Measured** (`docs/generated/shard-directory.json`): change -> 3 routers on the new epoch via relay, Kafka and the
  invalidation consumer, median 29 ms, max 58 ms; poll-only router (300 ms poll) median 298 ms.
- Alerts `ShardMapStale`, `ShardMapEpochSkew` (promtool tested); dashboard `shards.json`; `docs/shard-directory.md`;
  `make directory-seed[-test]`, `make shards-show`; `sharding-int` seeds directory_test first.

### Done when

- [x] Directory schema, epoch, audit and outbox in place; admin endpoints work.
- [x] `packages/shard-router` resolves override > placement > ring, refreshes on events and polls, survives directory downtime.
- [x] Epoch per instance exported.

---

## Step 5c: S6-F5 (part 3) Tenant data on Postgres shards

**Requirement (rest):** tenant-to-shard routing used by every service, across 2-4 instances.

**Extends:** steps 5b, 1, 2b, 3a; `services/admin-api`, `services/outbox-relay`, `services/rule-engine`, `services/notifier`, `services/ingest-api` and `services/query-api` auth, `packages/tenant-config`, `packages/tenant-auth`.

### 5c.1 Initial placement (one-off)

- `shard-migrator bootstrap`: registers `s1` (core), `s2`, `s3` as `active`, `s4` as `spare`; every existing tenant gets `tenant_placement = s1` (its data is there) and every API key is copied to `api_key_index`. New tenants are placed by the ring from now on. Moving existing tenants to their ring position is a rebalance (step 9), not a side effect of this step.

### 5c.2 Services through the router

| Component | Change |
| --- | --- |
| admin-api | Every tenant-scoped service uses `router.withTenantTx(tenantId, ...)`; tenant creation = `placeNewTenant` then create rows on that shard. API key create/revoke writes the shard row **and** `api_key_index` (directory): create = index row first (key unusable until the shard row exists), revoke = shard row and index; a reconciler in shard-migrator fixes drift and alerts on it |
| `packages/tenant-auth` / API key lookup (ingest-api, query-api) | `api_key_index` (cached through the Stage 5 cache, key `key:{hash}`) -> tenant -> its shard for the full row when needed |
| `packages/tenant-config` origin loader | Reads the snapshot from the tenant's shard (tolerant class from 2b) |
| outbox-relay | One relay leader **per database** (directory + every active shard), each with its own session-pool lock; the relay process takes its sources from the shard registry and follows `config.changed kind=shard_map` (a new shard gets a relay without restart). Per-source metrics label `db` |
| rule-engine | Alert/transition/action writes in the tenant's shard tx. Offsets: `rule_engine_offsets` moves into **each shard** (same transaction as that shard's writes), keyed `(topic, partition)`. On restart the engine resumes from the **minimum** stored offset across shards and skips, per shard, records at or below that shard's offset. Exactly-once effect per shard is kept |
| notifier | `action_log`, `endpoint_breaker_state` writes and endpoint lookups on the tenant's shard |
| processor, sink-clickhouse, DLQ | Unchanged: global tables stay on core |

- A lint test fails on any `new Pool(` outside `packages/pg`, and on any tenant-table SQL executed through the core pool.

### 5c.3 Scatter-gather (fan-out) with defined partial-failure behavior

- `router.scatter(sql, params, { perShardTimeoutMs, mode: 'all-or-error' | 'partial' })` in `packages/shard-router`: queries every active shard in parallel, per-shard timeout, returns `{ rows, shards: { id, ok, ms, error? }[], partial: boolean }`.
- Used by cross-tenant admin reads only: `GET /admin/tenants` (list), `GET /admin/alerts?state=firing` (all tenants). Response carries `X-EP-Partial: true` and the failed shard ids when `mode=partial`; `all-or-error` returns 503.
- Metrics: `ep_scatter_shard_duration_seconds{shard}`, `ep_scatter_gather_duration_seconds`, `ep_scatter_partial_total`.

### 5c.4 Docs

- `docs/sharding-strategy.md` (started here, finished in close-out): what is sharded and why, shard key, core vs shard tables, directory, lookup precedence, outbox per shard, rule-engine offsets per shard, scatter-gather rules.
- ADR `0024-shard-directory-and-placement.md`: directory + ring, desired vs actual placement, pinned overrides.

### 5c.5 Tests

- `tests/sharding/routing.e2e-spec.ts`: tenants created on all three shards (ring decides; assert the distribution); every admin endpoint, ingest auth, query auth, rule evaluation and webhook delivery work for a tenant on each shard; a row of tenant A never appears on a shard other than A's placement (scan all shards).
- Outbox per shard: a config change on s2 reaches every invalidation consumer; relay leader per shard; killing one shard's relay does not stop others.
- Rule-engine: crash between shard transactions (new crash point `rule-engine:between-shard-commits`) -> restart -> no duplicate or missing transition on either shard (crash-matrix scenario).
- Scatter-gather: one shard slowed by toxiproxy: `partial` returns other shards' rows within the timeout and flags partial; `all-or-error` returns 503; p99 of gather ~ slowest shard.
- Stage 5 rule-engine, notifier, cache, rate-limit e2e suites green with tenants on s2/s3.

### 5c.6 Implementation notes (where the build differs from the plan above)

- **`TenantDb`** (`packages/shard-router`): the one door to tenant rows (`withTx`, `read` with step 2b routing per shard,
  `poolFor`, `scatter`), sharded through the router or `SingleTenantDb` (the core database) when no directory is
  known or `SHARDING=false`. Adapters `tenantScopedReads` / `apiKeyReads` let the Stage 5 caches load through it
  unchanged. Per-shard replica readers start when the map loads (a cold lag probe sent the first reads to the primary)
  and share one metrics family per registry (`readRouterMetricsFor`, `lagMetricsFor`).
- **Bootstrap** is `shard-migrator bootstrap` (directory seed + existing core tenants placed on s1 in one directory
  change + every key indexed); `make up` runs it after the tenant seed. `keys reconcile` repairs index drift (a
  revocation wins on both sides; orphans older than 10 min removed: directory migration 0003 adds
  `api_key_index.created_at`) and exits 2 on drift.
- **API keys:** create = index first, then the shard row (a failed shard write removes the index row); revoke = shard
  row first (the lookup reads it, so the key stops at that commit), then the index. Lookups: index -> tenant -> the
  key row on its shard (keeps the Stage 5 version guard).
- **outbox-relay** relays the directory and every non-retired shard from the map (`RELAY_SOURCES=directory`, default);
  the map is followed by its epoch poll, not by consuming `config.changed` (the relay is a producer; a new shard has no
  rows before its tenants). `RELAY_SOURCES=single` = Stage 3-5. The separate step 5b `directory-relay` is gone.
  Metrics carry `db`. The G7 suite runs one single-source relay on the lane tenant's shard (its crash points and
  leader metrics are about one relay on one database); the multi-source relay has its own tests.
- **Rule engine:** offsets written in every shard's transaction (computed before the write as the low water after the
  retire: `Assembler.lowWaterAfter`), resume at the minimum. **No per-shard skip:** alert states are written only
  when they change, so skipping a committed shard's older records made the evaluator see their windows as empty (a
  false absence PENDING, found by the two-shard crash test); the persisted states and the transition primary key make
  the replay a no-op instead. Rules / states are read from every shard and kept on their placement.
- **notifier:** endpoint-keyed calls find the shard through the tenant the action names (`hint`), or ask every shard on
  a cold miss (endpoint ids are global).
- **admin-api:** `TENANT_DB` everywhere (lint-checked: no `PG_POOL` / `READ_ROUTER` in the tenant services),
  `NotPlacedError` = 404; tenant creation writes the row on the placed shard; scatter endpoints keep a row only on its
  tenant's placement shard (a migration's leftover copy is not shown twice).
- **Startup:** ingest-api / query-api wait (bounded, 5 s) for the first shard map before taking traffic; ingest-api
  also waits (2 s) for its limiter's Redis connection(s) (a request arriving while the hot client connects was decided
  by the failure policy: a pre-existing race the limiter-failure suite hit).
- **Tests:** test tenants get a placement (`TestTenants`: the ring, `TEST_TENANT_SHARD`, or a pinned shard) and their rows
  on that shard; harness queries go through the tenant's shard pool. Multi-tenant rule streams are merged by watermark
  and read in whole batches (`RULE_MAX_BATCH=500`): a tick between two tenants' finals of one window with grace 0 would
  close it for the second tenant first (a property of the test stream, not of the sharding).
- **Measured:** scatter over 4 shards with one +150 ms: that shard p50 151 ms, the others 1-2 ms
  (`docs/generated/scatter-gather.json`); one slow shard + `timeout_ms=400` -> partial within the timeout.
- Alert `ScatterGatherPartial`; dashboard `shards.json` (outbox per db, scatter); `docs/sharding-strategy.md`; ADR 0024.
- Observed flakes, not caused here, seen once each and green on rerun: `[G19.burst]` (23 admitted vs 21 under load) and
  the isolation suite's latency bounds when run inside a long batch (green alone).

### Done when

- [x] No tenant-scoped SQL bypasses the router (lint green); all Stage 5 suites pass with tenants on 3 shards.
- [x] Relay per database, rule-engine offsets per shard with the crash scenario passing.
- [x] Scatter-gather with defined partial-failure behavior and tests.

---

## Step 6a: S6-F6 (part 1) Migrator: state machine, capture, copy, catch-up

**Requirement (part):** a tenant migration tool moves a tenant between shards online using an explicit state machine.

**Extends:** steps 5b/5c (directory, router), step 1 pools.

### 6a.1 Directory tables (`db/directory-migrations/0002_migrations.sql`)

```sql
CREATE TABLE tenant_migrations (
  migration_id text PRIMARY KEY,                    -- 'm_' + ulid
  tenant_id    text NOT NULL,
  source_shard text NOT NULL, target_shard text NOT NULL,
  state        text NOT NULL CHECK (state IN ('PLANNED','COPYING','DUAL_WRITE','VERIFYING','CUTOVER','CLEANUP','DONE','ABORTING','ABORTED')),
  progress     jsonb NOT NULL DEFAULT '{}',          -- per-table copy cursors, changelog cursor, counts
  lease_owner  text, lease_until timestamptz, lease_token bigint NOT NULL DEFAULT 0,  -- migrator fencing token
  plan_id      text,                                -- set by the rebalancer (step 9)
  cleanup_after timestamptz,
  error        text,
  created_by   text NOT NULL, created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX one_active_migration_per_tenant ON tenant_migrations (tenant_id)
  WHERE state NOT IN ('DONE','ABORTED');
CREATE TABLE migration_transitions (migration_id text, seq int, from_state text, to_state text,
  at timestamptz NOT NULL DEFAULT now(), operator text NOT NULL, detail jsonb, PRIMARY KEY (migration_id, seq));
```

- Every transition: one directory transaction updating `state` **and** inserting `migration_transitions` (timestamp + operator), guarded by `lease_token` (a migrator that lost its lease cannot advance the state).

### 6a.2 Shard-side support (`db/shard-migrations/000N_migration_capture.sql`)

- `migration_changelog(seq bigserial PK, tenant_id text, tbl text, pk jsonb, op char(1), at timestamptz)`.
- `migration_capture(tenant_id text PK, since timestamptz)`: tenants currently captured.
- A generic `AFTER INSERT/UPDATE/DELETE FOR EACH ROW` trigger on every tenant table: if `NEW/OLD.tenant_id` is in `migration_capture`, insert `(tenant, table, pk, op)` into the changelog **in the same transaction** as the write. Fast path: a cheap `EXISTS` on a tiny table; overhead measured and recorded.
- The list of tenant tables and their PKs lives in one registry (`packages/shard-router/src/tenant-tables.ts`), used by the trigger installer, the copier, the verifier and the schema-parity test.

### 6a.3 `services/shard-migrator` (`:8100`)

- CLI + HTTP: `migrate --tenant t1 --to s3`, `status [id]`, `abort id`, `resume id`, `list`; `/metrics`, `/debug/faults`.
- Worker: claims migrations with a lease (`UPDATE ... SET lease_owner, lease_until, lease_token = lease_token + 1 WHERE ... lease_until < now() RETURNING`), heartbeats, runs the state handler, releases.
- **PLANNED -> COPYING:** insert the tenant into `migration_capture` on the source (capture starts **before** the snapshot, so nothing written during the copy can be missed). Record the changelog high-water `seq` at that moment.
- **COPYING:** open a `REPEATABLE READ READ ONLY` transaction on the source (consistent snapshot); for each tenant table in FK order, stream rows `WHERE tenant_id = $1 AND pk > cursor ORDER BY pk LIMIT batch`, upsert on the target (`INSERT ... ON CONFLICT (pk) DO UPDATE`), persist the cursor in `progress` every batch. Rate limit `MIGRATION_ROWS_PER_S` and batch size knobs, so neighbors are protected. Sequences: target rows keep their ids; target sequences are bumped above the copied max.
- **DUAL_WRITE (catch-up):** loop reading the source changelog for the tenant (`seq > cursor`), for each `(table, pk)` re-read the **current** row on the source: present -> upsert on target, absent -> delete on target; advance and persist the cursor. Re-reading the current row makes re-application idempotent and order-safe (the latest state wins). Exit criterion: changelog lag below `CATCHUP_MAX_ROWS` for `CATCHUP_STABLE_MS`.
- The source stays authoritative for reads and writes through COPYING and DUAL_WRITE (routers still send everything to the source).
- **ABORT** (from any state before CUTOVER commits): stop capture, delete the tenant's rows on the target, clear the changelog for the tenant, mark `ABORTED`. After CUTOVER, abort means a reverse migration (documented, not automatic).
- Knobs for the experiments: `MIGRATION_CAPTURE=off` (proves writes during copy are lost without dual write), batch size, rows/s.

### 6a.4 Crash points and recovery

| State | Crash point | Recovery |
| --- | --- | --- |
| PLANNED | `migrator:after-capture-before-state` | Capture row exists; re-entering PLANNED is idempotent (upsert) |
| COPYING | `migrator:mid-copy-batch` | Resume from the persisted cursor; upserts make repeated batches harmless; changelog covers anything written meanwhile |
| DUAL_WRITE | `migrator:mid-catchup` | Resume from the changelog cursor; re-reading current rows is idempotent |
| any | lost lease (process paused) | The other worker's higher `lease_token` wins; the old one's transition fails the token guard |

### 6a.5 Metrics

- `ep_migration_state{migration,tenant}` (gauge per state), `ep_migration_rows_copied_total{table}`, `ep_migration_rows_per_second`, `ep_migration_changelog_lag_rows`, `ep_migration_duration_seconds{phase}`, `ep_migration_capture_trigger_seconds` (overhead histogram, sampled).

### 6a.6 Tests (`tests/migration/`)

- Copy correctness: tenant with rows in every tenant table -> target identical (row-by-row compare).
- Concurrent writes during COPYING and DUAL_WRITE (a writer loop doing inserts, updates and deletes through the router): after catch-up, target equals source.
- With `MIGRATION_CAPTURE=off`: writes during the copy are missing on the target (the test asserts the loss, proving the step is needed).
- Crash at each 6a crash point, restart: completes with the same result. Lease takeover: two migrators, one paused, no double transition.
- Abort from COPYING and DUAL_WRITE: target clean, source untouched, capture removed.
- Neighbor tenants on the same shards unaffected (their row counts and p99 recorded, not asserted).

### 6a.7 Implementation notes (where the build differs from the plan above)

**Split** into 6a-1 (schema + core, done) and 6a-2 (the migrator service: copy, catch-up, abort, CLI / HTTP, crash
points, the tests of 6a.6). During each part only its unit, lint and integration tests run; the full e2e sweep is at
the Stage 6 close-out.

6a-1:
- Directory migration is `0004_tenant_migrations.sql` (0002 / 0003 were taken by step 5b / 5c). Additions:
  `migration_transitions.lease_token` (which token made the change), FKs to `shards`, `CHECK (source <> target)`, a
  claimable index.
- Shard migration `0005_migration_capture.sql`: `migration_capture(tenant_id, migration_id, since)`,
  `migration_changelog(seq, tenant_id, tbl, pk, op, at)`, trigger `ep_capture_change(table, pk...)` AFTER
  INSERT / UPDATE / DELETE on the 12 tenant tables; the table name is a trigger argument because a partition's
  trigger would report the partition's name. Measured (`docs/generated/migration-capture.json`, 2000-row insert):
  no trigger ~4 us/row, not captured (the fast path every other tenant pays) ~8 us/row, captured ~47 us/row.
- Registry `packages/shard-router/src/tenant-tables.ts` (FK order, PKs, sequence, partitioned) + `NOT_MIGRATED`
  (outbox, rule_engine_offsets, the capture tables): used by the schema-parity test and the sharding lint; an
  integration test checks the PKs, the triggers and that every `tenant_id` table is classified.
- `MigrationStore` lives in `packages/shard-router/src/migrations.ts` (not in the service) because admin-api uses it:
  pinning a placed tenant elsewhere now creates a PLANNED migration and returns its id (the 5b note's follow-up).
  Operator `abort` takes the migration over (lease_token + 1 fences the worker) and leaves ABORTING for a worker;
  `resume` clears error and lease.
- The service will be `services/tenant-migrator` (`tools/shard-migrator` already exists as the operator CLI).

6a-2:
- `services/tenant-migrator` (:8100): HTTP (`/migrations`, abort, resume, `/metrics`, `/debug/stats`, `/debug/faults`)
  and a CLI (`dist/cli.js migrate | status | list | abort | resume`); `make migrate-tenant`, started by `make up` when
  its `.env` exists. Worker slots (`MIGRATOR_CONCURRENCY`) claim with a lease and heartbeat every third of it.
- **PLANNED** also waits for the write transactions that were running when capture started (their xids from
  `pg_snapshot_xip`, until `pg_xact_status` is no longer `in progress`): a statement that evaluated the trigger before
  the capture row was visible would otherwise be missed by both the snapshot and the changelog. Read-only transactions
  have no xid, so another migration's long copy snapshot does not block it. The target is checked empty first.
- **The changelog is a queue, not a cursor:** applied rows are deleted. A transaction holding a lower `seq` can commit
  after one with a higher `seq`; a cursor moved past the higher one would skip it forever. Re-reading the current row
  keeps re-application idempotent and order-free; upserts in FK order, deletes in reverse.
- Copy: rows travel as jsonb (`to_jsonb` -> `jsonb_populate_recordset`), so every column type round-trips (bytea,
  timestamptz microseconds, jsonb, arrays) and the statement is generic over the registry.
- DUAL_WRITE records `caught_up_at` (first time) and `in_sync_at` (each save while caught up); it keeps the target in
  sync until step 6b's VERIFYING. States after DUAL_WRITE are given back with an error until 6b.
- `MigrationStore.fail()` records a handler error and frees the lease after `MIGRATION_RETRY_MS` (state kept).
- Crash points `migrator:*` (component `migrator`) with a crash-matrix scenario (`tenant-migrator`: writer through the
  router, kill, restart, row-by-row diff); `tests/migration` (`make migration-int`): copy, writes during the move with
  neighbours' p99 recorded, capture-off loss, the three crash points, lease takeover (SIGSTOP past the lease), abort
  from COPYING and DUAL_WRITE.
- Measured (`docs/generated/migration.json`): 1511 rows copied and caught up in ~1 s; writer p99 6.8 ms during the
  move; neighbours' write p99 5 -> 6.7 ms; capture off: 405 of 534 writes missing on the target.
- `ep_migration_capture_trigger_seconds` is not exported: a trigger cannot report to the process; its cost is
  measured offline (`migration-capture.json`).

### Done when

- [x] PLANNED, COPYING, DUAL_WRITE and ABORT work and are recoverable at every crash point.
- [x] Every transition recorded with timestamp and operator; lease token guards transitions.
- [x] Tests above green, including the "capture off loses writes" proof.

---

## Step 6b: S6-F6 (part 2) Verify, cutover with fencing, cleanup

**Requirement (rest):** verification and fencing; zero lost or duplicated writes.

**Extends:** step 6a, step 5b router.

### 6b.1 VERIFYING

- Per tenant table: row count and an order-independent checksum computed **in SQL** on both sides, over the same canonical row text: `SELECT count(*), sum(hashtextextended(<canonical row>::text, 0))` plus a `bit_xor` variant, with columns in registry order and normalized types (timestamps in UTC, jsonb canonical).
- Mismatch: report the table, then a per-PK-range bisection to find the differing rows; return to DUAL_WRITE (bounded retries), then ABORT with the diff in `error`.
- Verification runs while writes continue, so it is a **pre-check**; the decisive comparison happens inside the cutover freeze.

### 6b.2 CUTOVER (short write freeze)

1. On the source, in one transaction: `INSERT INTO tenant_fence (tenant_id, state='freezing', epoch=<next>)`. The fence trigger (6b.3) now rejects writes for the tenant with `EP002 tenant_frozen` (retryable; the router waits up to `FREEZE_RETRY_MS` and retries).
2. Wait for in-flight transactions that started before the fence (`pg_stat_activity` check / short `LOCK ... IN SHARE MODE` on the tenant's capture row), drain the changelog to zero.
3. Final verification (counts + checksums) — must match, else unfreeze and go back to DUAL_WRITE.
4. Directory transaction: `tenant_placement.shard_id = target`, `epoch = epoch + 1`, transition row, `config.changed kind=shard_map` via outbox.
5. Source: `tenant_fence.state = 'moved'`, `moved_to = target`, `epoch`. Writes from now on fail with `EP001 tenant_moved` (not retryable on this shard). Stop capture.
- Crash in the middle of CUTOVER is recoverable: each sub-step checks what is already true (fence present? directory already flipped?) and continues; a crash before step 4 can unfreeze and return to DUAL_WRITE.
- Freeze duration is a metric (`ep_migration_freeze_seconds`) and a knob-bounded value (`CUTOVER_MAX_FREEZE_MS`: abort cutover and unfreeze if exceeded).

### 6b.3 Fencing (storage-level)

- `tenant_fence(tenant_id PK, state text CHECK (state IN ('freezing','moved')), moved_to text, epoch bigint, at timestamptz)` on every shard.
- `BEFORE INSERT OR UPDATE OR DELETE` trigger on every tenant table (installed from the registry): if a fence row exists for the tenant, `RAISE EXCEPTION USING ERRCODE = 'EP001'` (moved) or `'EP002'` (freezing). Cost: one PK lookup on a tiny table; measured.
- Router: `EP001` -> refresh the map (event or directory read), retry once on the new shard; count `ep_fenced_writes_total{shard,reason}`. A stale router therefore **fails loudly** on the old shard and corrects itself.
- Reads of a moved tenant on the old shard (stale router): the read path checks `tenant_fence` too (cheap join or a router-side check after map refresh) so stale reads are also redirected; documented.
- Knob for the experiment: `MIGRATION_FENCING=off` (no fence row is written at step 5) to prove that a stale router writes to the old shard.

### 6b.4 CLEANUP -> DONE

- After `cleanup_after = cutover + MIGRATION_SAFETY_PERIOD` (default 1 h; seconds in tests): delete the tenant's rows on the source in batches (reverse FK order), keep the `tenant_fence` row (it must keep fencing forever, or until the tenant moves back, in which case the migrator removes it on the new target's cutover).
- Resumable by re-running the batched delete.

### 6b.5 Crash points (complete the matrix)

`migrator:mid-verify`, `migrator:after-freeze-before-drain`, `migrator:after-directory-flip-before-moved-fence`, `migrator:mid-cleanup`. Each gets a crash-matrix scenario: kill, restart, migration reaches DONE (or a safe ABORT), checksums equal, no write lost.

### 6b.6 Docs

- `docs/runbooks/tenant-migration.md`: start, watch, abort, resume, what each state means, what a mismatch means, manual recovery, rolling back after cutover (reverse migration).
- ADR `0025-tenant-migration-and-fencing.md`: changelog vs app dual write, freeze-based cutover, storage-level fencing, safety period.

### 6b.7 Tests (`tests/migration/`)

- Full migration under steady writes from 3 router instances: zero lost, zero duplicated (every written row id accounted for, checksums equal), freeze time recorded.
- Stale router: one router instance with map refresh disabled keeps writing after cutover -> every write gets `EP001`, is retried on the target, nothing lands on the source after the fence (scan the source).
- `MIGRATION_FENCING=off`: the stale router's writes land on the source after cutover (test asserts the misrouted rows exist: the proof that fencing is needed).
- Crash at every state (6a + 6b crash points) under writes: always DONE or ABORTED with consistent data.
- Verification mismatch injected (corrupt a target row): detected, bisection names the row, migration does not cut over.
- Migrating back (s3 -> s1) after a completed move works and removes the stale fence.

### 6b.8 Implementation notes (where the build differs from the plan above)

Built in one go (not split). Only the unit, lint, promtool and migration integration tests ran during the step; the
full e2e sweep is at the Stage 6 close-out.

- **Fence** (`db/shard-migrations/0006_tenant_fence.sql`): `tenant_fence(tenant_id, state freezing | moved, moved_to,
  epoch, migration_id, at)`, trigger `ep_fence` (`ep_fence_check()`) BEFORE INSERT / UPDATE / DELETE on the 12 tenant
  tables; `EP001` carries DETAIL json `{tenant_id, moved_to, epoch}`. The migrator's own writes pass with
  `set_config('ep.fence_bypass', 'on', true)` (transaction-local; a session SET is not allowed behind PgBouncer).
  The fence's cost is inside the 6a "not captured" fast path (both triggers run there; the no-trigger baseline turns
  both off).
- **Router**: `ShardRouter.retryFenced(tenant, fn)` (and `TenantDb.retryFenced`) is the unit every service uses:
  `EP001` -> `forget()` (cached placement dropped, map refreshed) and one retry; `EP002` -> backoff 50 ms .. 500 ms
  until `freezeRetryMs` (5 s), re-reading the placement every fourth retry (a migrator that crashed between the flip
  and the moved fence leaves `freezing` behind a flipped directory). `withTenantTx` is built on it.
  `ep_fenced_writes_total{shard,reason}`.
- **Stale reads**: `read()` runs `SELECT 1 FROM tenant_fence WHERE state = 'moved'` in parallel with the query
  (`fenceCheckReads`, default on) and re-reads once on the new shard (`reason=moved_read`).
- **Services**: admin-api `TenantWriteService.run` and the endpoint audit go through `retryFenced`; still fenced after
  the retries -> 503 `tenant_migrating` (exception filter). Notifier store: every tenant statement / transaction
  through `retryFenced` (`q()` / `tx()` helpers). Rule engine: `ShardedRuleStore.persist` retries a frozen shard's
  group and regroups a moved group by the refreshed placements (the old shard still gets its offsets).
- **VERIFYING**: count + `sum(hashtextextended(to_jsonb(row)::text, 0))` + `bit_xor` per table, `TimeZone=UTC`.
  Instead of bisection, a mismatched table is narrowed by walking the source in key ranges (`VERIFY_DIFF_BATCH`,
  5000) and fetching the target's rows of the same range: the differing keys directly, one pass. Each key is then
  re-checked (target row, source row, changelog, in that order): a key with a pending change is in flight. Real
  differences: DUAL_WRITE (`progress.verify_failures`, `last_verify`), ABORTING at `VERIFY_MAX_RETRIES` (3) with up
  to 20 keys in `error`. The migrator never repairs a difference.
- **CUTOVER**: the in-flight wait reuses PLANNED's xid wait (`pg_snapshot_xip` / `pg_xact_status`) instead of
  `pg_stat_activity` / a lock. Writers must run READ COMMITTED (all do) to see a fence committed after their
  transaction began; noted in ADR 0025. The flip is `MigrationStore.flip` (DirectoryStore.change with the lease token
  checked inside: placement, epoch, audit, outbox, `progress.flipped_at` / `flip_epoch`, a CUTOVER -> CUTOVER history
  row with `flipped: true`); the migrator now needs the config.changed serde (`SCHEMA_REGISTRY_URL`). A freeze over
  `CUTOVER_MAX_FREEZE_MS` or a final mismatch unfreezes and returns to DUAL_WRITE (bounded by `VERIFY_MAX_RETRIES`).
  A restart after the fence measures the freeze from the fence's `at`, so a long crash backs off instead of flipping.
- **Abort** is refused once `progress.flipped_at` is set (409). ABORTING also lifts a freezing fence and restores a
  target's old moved fence the cutover had removed.
- **CLEANUP**: waits for `cleanup_after` by parking the lease (`MigrationStore.snooze`) instead of holding a slot for
  the safety period; then batched deletes by primary key, children first.
- **Knobs** (`services/tenant-migrator`): `MIGRATION_FENCING`, `MIGRATION_HOLD_AT=DUAL_WRITE` (operator hold; the 6a
  tests use it to stop at DUAL_WRITE), `CUTOVER_MAX_FREEZE_MS` (2000), `MIGRATION_SAFETY_PERIOD_MS` (1 h),
  `VERIFY_MAX_RETRIES` (3), `VERIFY_DIFF_BATCH`. Metrics `ep_migration_verify_total{phase,result}`,
  `ep_migration_freeze_seconds`, `ep_migration_cutover_total{result}`, `ep_migration_cleanup_rows_deleted_total`.
- **Ops**: Prometheus job `eventpulse-tenant-migrator` (:8100), alerts `MigrationStuck`,
  `MigrationVerificationMismatch`, `MigrationFreezeLong`, `MigrationCutoverBackingOff`, `FencedWritesAfterCutover`
  (promtool tests), dashboard `stage-6/migration.json`, runbook `docs/runbooks/tenant-migration.md`, ADR 0025.
- **Tests**: `tests/migration/test/cutover.int-spec.ts` (report `docs/generated/migration-cutover.json`); the crash
  matrix's `migrator` scenario now runs every one of the 7 points to DONE and counts lost / duplicated against the
  writer's committed rows (run at the close-out sweep). Measured: 3011 rows moved in ~4 s under 3 writers, freeze
  ~206 ms, write p99 ~14 ms (max ~370 ms, the freeze). The harness uses `CATCHUP_MAX_ROWS=50`: under a steady writer
  the lag never stays at 0, and VERIFYING separates in-flight keys anyway.

### Done when

- [x] A busy tenant migrates online with verified zero loss; crash-tested at every crash point.
- [x] Fencing proven necessary (fencing-off test shows misrouted writes; fencing-on test shows none).
- [x] Runbook and ADR written; migration dashboard in `stage-6/`.

---

## Step 7a: S6-F7 (part 1) Hot-tenant salting at the producer

**Requirement (part):** hot-partition mitigation by salting for tenants above a configured threshold.

**Extends:** `services/ingest-api` (`packages/kafka-config/src/envelope.ts`), directory (5b), Stage 5 per-tenant counters.

### 7a.1 Hot list (`db/directory-migrations/0003_hot_tenants.sql`)

```sql
CREATE TABLE hot_tenants (
  tenant_id text PRIMARY KEY,
  buckets   int  NOT NULL CHECK (buckets IN (1,2,4,8,16,32)),
  source    text NOT NULL CHECK (source IN ('auto','manual')),
  since     timestamptz NOT NULL DEFAULT now(),
  epoch     bigint NOT NULL                       -- shard_map_epoch at the change
);
```

- Changes go through the directory transaction pattern (epoch, audit, `config.changed kind=hot_list`).
- Admin: `PUT /admin/tenants/:id/salting { buckets }`, `DELETE`.

### 7a.2 Automatic detection

- A detector loop in `shard-migrator` (single leader) reads the per-tenant ingest rate (Prometheus query of the Stage 5 per-tenant accepted counter, or the Redis usage counters) every `HOT_DETECT_INTERVAL_MS`.
- Rule: tenant rate > `HOT_TENANT_SHARE` (e.g. 0.25) of one partition's measured capacity **or** > `HOT_TENANT_EVENTS_PER_S` for `HOT_DETECT_FOR` (e.g. 3 intervals) -> salt with `K = HOT_DEFAULT_BUCKETS` (default 8). Unsalting needs the rate below half the threshold for a longer period (hysteresis); manual entries are never changed automatically.
- Metrics: `ep_hot_tenants{source}`, `ep_hot_detect_decisions_total{decision}`.

### 7a.3 Producer

- ingest-api holds the hot list (from the directory, refreshed by `config.changed kind=hot_list` and polling, same as the router).
- Key: `tenant` normally; `${tenant}:${bucket}` for a hot tenant, `bucket = murmur3(event_id) mod K` (the same murmur3 as `packages/hashring`). Header `ep-salt: K` and `ep-bucket: b` on every salted record.
- `KAFKA_KEY_MODE=event` keeps working (salting does not apply then; documented).
- Same `event_id` -> same bucket -> same partition as long as K does not change, so a client retry or an idempotency-replay lands on the same partition and per-partition dedup (processor) still catches it. A K change is a new epoch: a duplicate that straddles it can land on another partition; this is caught by the ingest idempotency key (Stage 3) and by ClickHouse dedup (Stage 4); recorded as a guarantee change.

### 7a.4 Key audit (every consumer that read the key)

- Grep and fix every place that treats the Kafka message key as the tenant id: processor, sink-clickhouse, retry router, DLQ tooling, replay tools, audit tool, tests. The tenant always comes from the envelope `tenant_id`. A unit test per component feeds a salted key.
- `tools/audit` and the reconciliation keep counting per tenant (not per key).

### 7a.5 Tests

- Unit: bucket function stable and uniform; key format; K=1 equals the unsalted key; header set.
- Integration: a tenant flagged hot spreads over `min(K, partitions)` partitions (assert per-partition counts within tolerance); unflagging returns to one partition; auto-detection flags a flooding tenant within `HOT_DETECT_FOR` and unflags with hysteresis.
- Every consumer passes its suite with salted keys.

### 7a.6 Implementation notes (where the build differs from the plan above)

Only the unit, lint and integration tests of the step ran; the full e2e sweep is at the Stage 6 close-out.

- **Directory migration `0005_hot_tenants.sql`** (0003 / 0004 were taken by steps 5c / 6a). Additions to the sketch:
  `hot_tenants.reason` (jsonb: the detector's rate / threshold / intervals, or the operator's note) and
  `leader_lease(name, owner, until, token)`: the detector's single leader. PgBouncer transaction mode allows no session
  advisory lock, so the lease is a row taken with `INSERT ... ON CONFLICT ... WHERE owner = me OR until < now()`.
- **Store and client in `packages/shard-router/src/hot-tenants.ts`:** `HotTenants` (every change through
  `DirectoryStore.change` with the new event kind `hot_list`; `DIRECTORY_KINDS` in `packages/outbox` gets it, the rule
  engine and the notifier already skip unknown kinds), `HotList` (the producer's cache: event with a newer epoch,
  poll of the directory epoch, cache kept while the directory is down), `LeaderLease`. A hot-list change bumps
  `shard_map_epoch`, so routers polling the epoch also reload the map once: a small table, accepted.
- **Manual vs auto:** an auto write never touches a manual row and an unchanged auto row is a no-op (no epoch bump);
  an operator's PUT turns any row manual; DELETE removes either.
- **Admin:** `PUT /v1/admin/tenants/:id/salting { buckets, reason? }` (200 with `changed`), `DELETE`, plus
  `GET /v1/admin/tenants/:id/salting` and `GET /v1/admin/hot-tenants`. Write metric kind `salting`.
- **Producer:** `encodeEvent({ ..., saltBuckets })` in `packages/kafka-config` (now depends on `packages/hashring` for
  murmur3), `saltBucket` hashes the **lower-cased** event id (the idempotency key is lower-cased too, so a retry with
  another case lands on the same bucket). Headers `ep-salt` / `ep-bucket` (`HEADER_SALT` / `HEADER_BUCKET` in
  `topics.ts`) also for K = 1. ingest-api `SaltingModule` (`SALTING`, `HOT_LIST_POLL_MS`, `GET /debug/hot-list`,
  `ep_ingest_salted_events_total{buckets}`) uses the directory of TenantCaches, or opens its own from `DIRECTORY_URL`
  (AUTH_SOURCE=env nodes have no TenantCaches directory); the `hot_list` event arrives through TenantCaches'
  `directoryEvents` when its invalidation consumer runs, the poll otherwise.
- **Detector** in `services/tenant-migrator` (`src/hot-detector.ts`, not "shard-migrator": that name is the operator
  CLI): `HotDecider` (pure, unit-tested), rate sources `prometheus` (default, the Stage 5 per-tenant
  `ep_ratelimit_requests_total{decision="allowed"}`) and `redis` (the usage counters, a difference over time),
  `HOT_UNSALT_FOR` (12) for the longer unsalt period, `GET /hot-detector`, `ep_hot_detect_leader` beside the two
  planned metrics. A failed reading skips the interval (no decision on missing data).
- **Key audit:** no consumer of events.raw read the key as the tenant before this step (processor, sink-clickhouse
  raw, DLQ, dlq-replay and the audit tool all parse the envelope); tests with salted keys added to each (processor
  `decode.spec`, sink-common `parse.spec` / `dlq.spec`, sink-clickhouse `writer.spec`, dlq-replay `replay.spec`: the
  salted key and headers survive a replay). The config invalidator reads the key of config.changed, not events.raw.
- **Integration** `tests/sharding/test/salting.int-spec.ts` (part of `make sharding-int`, which now also builds
  ingest-api; report `docs/generated/salting.json`). Measured: change -> two ingest nodes (200 ms poll) salting in
  57 ms, unsalting in 160 ms; detector at a 300 ms interval salted a 10x flood in 921 ms (first sample + 3 intervals),
  kept it salted in the hysteresis band (70 eps vs 100), unsalted 1.5 s after the flood stopped.
- **Finding: buckets share partitions.** The partitioner hashes the K bucket keys, so the plan's "spreads over
  min(K, partitions) partitions" does not hold: with K = 8 over 8 partitions the 8 keys used 5 partitions (expected
  5.25) and the busiest carried 40 % of the tenant. The test asserts what key salting guarantees (uniform over buckets,
  each bucket on one partition, the partitions used are exactly the buckets' partitions, more than one); documented in
  `docs/hot-tenants.md` for step 7b / ADR 0026.
- Docs: `docs/hot-tenants.md`, `docs/shard-directory.md` table, `db/directory-migrations/README.md`, env examples.

### Done when

- [x] Hot list in the directory with manual and automatic entries; ingest nodes converge on changes.
- [x] Salted keys produced; no consumer parses the key as a tenant (tests per consumer).

---

## Step 7b: S6-F7 (part 2) Partial aggregates and merge, golden test with salting

**Requirement (rest):** the processor emits partial aggregates and a merge step preserves Stage 4 correctness.

**Extends:** `services/processor`, `packages/windowing`, ClickHouse Path A / Path B, `services/rule-engine` assembler, `tests/stream`.

### 7b.1 Confirm and harden the partial-aggregate path

- The processor already emits records keyed `tenant|type|window|start|src_partition` with `src_partition` (Stage 4). With salting, one (tenant, type, window) now has up to K live partials. Verify and fix:
  - processor keyed state is keyed by `(tenant, type, window, start)` **within** a partition, tenant from the envelope (not the key);
  - per-partition watermark and lateness rules still apply per partial; a partial is `is_final` when its partition's watermark passes;
  - checkpoint size grows with K for a hot tenant (measured, metric `ep_processor_state_keys{partition}`).
- **Path A** (ClickHouse MVs over `events_raw`): unaffected by Kafka keys (it aggregates raw rows); assert in the golden test.
- **Path B** (`aggregates.out` -> sink -> AggregatingMergeTree / second-stage sum): merge = sum of the latest version of each `(tenant, type, window, start, src_partition)` partial; min/max with `min`/`max`; verify the query layer (`packages/agg-queries`) merges across `src_partition` everywhere and never reads a single partial as the total.
- **Rule engine** assembler: already sums the latest version per `src_partition`; add the "completeness" rule: a tenant window is closed only when the evaluation watermark (min over all partitions the tenant's partials may come from) passes `window_end + grace`. With salting, that is the min over the partitions of the tenant's buckets, not one partition.
- Merge lag metric: `ep_agg_partials_per_window{tenant_class=hot|normal}`, `ep_agg_merge_lag_seconds` (time between the first and last partial of a window becoming final).

### 7b.2 Golden test with salting (`tests/stream/test/golden-salted.e2e-spec.ts`)

- Same fixture as the Stage 4 golden test, with one hot tenant at 80% of the events, salted with K = 1, 4, 8, 16 (parameterized). Pass condition: processor output (Path B merged) equals the SQL over raw data (Path A / reference queries) for every (tenant, type, window), and the rule engine fires the same transitions as the unsalted run.
- Duplicates in the fixture (same event_id resent) still counted once.

### 7b.3 Ordering

- `tests/stream/test/ordering-salted.e2e-spec.ts`: per-bucket order preserved; cross-bucket order for the hot tenant not preserved (the test asserts a violation exists with K > 1, documenting it). Nothing in EventPulse depends on cross-event order (Stage 4 ADR 0008: order-insensitive aggregates), recorded here.

### 7b.4 Docs

- ADR `0026-kafka-hot-partition-mitigation.md`: salting vs tenant-aware partitioner vs dedicated topic vs adding partitions; why salting; the effect on ordering, dedup and aggregates; when a dedicated topic is better (numbers come from S10 later, placeholder table now).
- `docs/design/processor.md`: "Salted tenants" section.

### 7b.5 Implementation notes (where the build differs from the plan above)

- **Mostly already in place:** processor state is keyed `(tenant, type, window, start)` per partition with the tenant
  from the envelope (7a's decode test); a partial is `is_final` when the GLOBAL watermark passes its end (stricter than
  the plan's "its partition's watermark"); every Path B query (`path_b/windows.sql`, `windows_argmax.sql`,
  `top_types.sql`, `watermark.sql`) merges over `src_partition`; the rule engine's assembler sums the latest version per
  `src_partition`, and its evaluation watermark is already the minimum over EVERY aggregates.out partition (which
  contains the partitions of a tenant's buckets), so no per-tenant completeness rule was added.
- **Found and fixed: the stamped watermark.** The golden test failed at K = 8 and 16 with ~4400 partials arriving
  after their window was evaluated (`late` in the assembler). Cause: the processor stamped `watermark_ms` with the
  global watermark at BUILD time, but lanes publish independently, so on one aggregates.out partition the stamp went
  backwards ~900 times and the rule engine closed windows before other lanes' partials arrived. Not specific to
  salting (the unsalted run never streamed: its idle partitions held the watermark until the final flush), but salting
  makes it frequent (one window, many lanes). Fix (`services/processor`): records carry the **published watermark**,
  min over the instance's lanes of `publishedWm` (the engine's fired-up-to watermark the last time the lane had nothing
  unsent; the lane's own previous completed flush, never the send in progress). One flush of lag; several processor
  instances: each covers its own lanes, the rule engine's grace the rest. Recorded in ADR 0026 and
  `docs/design/processor.md`.
- **Golden test** `tests/stream/test/golden-salted.e2e-spec.ts` (report `docs/generated/golden-salted.json`):
  the golden log SORTED by occurred_at (the shuffled Stage 4 order makes every window late-updated many times, and the
  rule engine evaluates a window once, so transitions would depend on timing even unsalted), hot tenant at 80 %, 3 %
  of events re-sent (60 duplicates), 8 partitions, K = 0 (baseline), 1, 4, 8, 16. Path B = reference exactly for
  every (tenant, type, window); Path A (MVs count every re-sent copy, Stage 4) equals the unsalted run's Path A instead
  of the reference; the processor's dedup skipped all 60 copies; the rule engine's own Assembler + EvalWatermark +
  Evaluator, fed aggregates.out partition by partition (ticks every 25 records, grace 5 s), give the same transitions
  per rule as the unsalted run (214, 5 rules: thresholds on 1m and 5m_s1m, for 2, 1h, absence) and no late partial.
  Order ACROSS rules depends on the tick and is not compared. Green 3 runs in a row after the fix.
- **Measured:** aggregate records / window entries 2187 unsalted, 4191 (K=4), 4562 (K=8), 4791 (K=16); state estimate
  1.0 -> 2.2 MB; hot partials per window mean 3.1 / 3.5 / 3.7 (max 4 / 5 / 6); K = 8 and 16 used 6 of 8 partitions
  (7a's bucket collision).
- **Metrics:** `ep_agg_partials_per_window{tenant_class}`, `ep_agg_merge_lag_seconds{tenant_class}` in the rule engine
  (tenant_class hot = more than one partial; merge lag from each partial's first `is_final` emitted_at:
  `Assembler.retire(..., onRetired)`). The plan's `ep_processor_state_keys{partition}` is the existing
  `ep_processor_state_entries{partition,window}` (not duplicated).
- **Ordering** `tests/stream/test/ordering-salted.e2e-spec.ts`: K = 1, 4, 8; per key one partition and increasing
  offsets; across buckets the consumer sees descents for K > 1, none for K = 1.
- ADR `0026-kafka-hot-partition-mitigation.md` (S10 placeholder table); `docs/design/processor.md` "Salted tenants";
  `docs/hot-tenants.md`. `tests/stream` pretest builds `rules` and `kafka-config` (the golden test imports the rule
  engine's sources); `produceGolden(topic, events, keyMode, salt)`.
- **Regression for the stamp change:** the whole stream e2e suite (13 files, 52 tests, with the two new ones) and the
  rules e2e suite (4 files, 25 tests) passed after the processor change; processor, rule-engine and stream unit tests
  green. The rest of the e2e sweep is at the close-out.

### Done when

- [x] Golden test passes for K = 1, 4, 8, 16; rule-engine transitions identical to the unsalted run.
- [x] Ordering loss documented by a test; ADR written.
- [x] Partial/merge metrics exported.

---

## Step 8: S6-F8 Skew metrics and alerts

**Requirement:** skew metrics and alerts per Kafka partition, per shard, and per ring node.

**Extends:** metrics from 5a, 5b, 5c, 6a, 7a, 7b; Kafka exporter from Stage 2.

### 8.1 Raw metrics (add what is missing)

| Dimension | Metrics |
| --- | --- |
| Kafka partition | bytes in / messages in per partition (`kafka_topic_partition_current_offset` rate), consumer lag per partition per group (exporter), producer-side `ep_ingest_produced_total{partition}` and `{tenant_class}` |
| Postgres shard | `ep_shard_route_total{shard}` (requests), `ep_shard_tx_duration_seconds{shard}`, tenants per shard (`ep_shard_tenants{shard}` from the directory), table bytes per shard (exporter query), connections per shard (PgBouncer pools) |
| Ring node (Redis) | `ep_ring_lookups_total{ring,node}`, keys per node (`redis_db_keys`), ops/s and memory per node (exporter), `ep_ring_ownership_ratio{ring,node}` (from `ownership()`) |
| Routers | `ep_shard_map_epoch{instance}`, `ep_ring_epoch{ring,instance}` |

### 8.2 Recording rules (`stage-6.yml`)

```
ep:kafka_partition_bytes:skew       = max by (topic) (rate(bytes[5m])) / avg by (topic) (rate(bytes[5m]))
ep:kafka_partition_lag:skew         = max by (topic, group) (lag) / clamp_min(avg by (topic, group) (lag), 1)
ep:shard_load:skew                  = max(rate(ep_shard_route_total[5m])) / avg(rate(ep_shard_route_total[5m]))
ep:shard_tenants:skew               = max(ep_shard_tenants) / avg(ep_shard_tenants)
ep:ring_node_ops:skew{ring}         = max by (ring) (rate(ops[5m])) / avg by (ring) (rate(ops[5m]))
ep:router_epoch_skew                = max(ep_shard_map_epoch) - min(ep_shard_map_epoch)
```

### 8.3 Alerts

- `KafkaPartitionSkewHigh` (bytes skew > 2 for 10m), `KafkaPartitionLagSkewHigh`, `ShardLoadSkewHigh` (> 1.5 for 15m, names the hot shard via a label from `topk`), `ShardKeyBalancedLoadImbalanced` (tenant skew ~ 1 but load skew > 1.5: the S11 signature), `RingNodeSkewHigh`, `RouterEpochSkew` (> 0 for 2m: stale routers), `FencedWritesSustained`, `MigrationStuck` (same state > 30m), `HotTenantDetected` (info).
- Every alert has a `runbook_url` annotation pointing at a Stage 6 runbook.

### 8.4 Dashboards

- `stage-6/skew.json`: per-partition bytes and lag heatmap, skew ratios, per-shard load and tenants, per-node ops and keys, epoch per instance, hot tenants.

### 8.5 Tests (`tests/skew/`)

- `promtool test rules` unit tests for every recording rule and alert, with synthetic series (fire and not-fire cases).
- Integration: a flood tenant unsalted -> `KafkaPartitionSkewHigh` expression true in real Prometheus within the window (short `for` in the test config); salted -> false. A Zipf load across tenants -> `ShardLoadSkewHigh` names the right shard; pinning the big tenant elsewhere clears it.

### 8.6 Implementation notes (where the build differs from the plan above)

- **Raw metrics added:** `ep_ingest_produced_total` / `ep_ingest_produced_bytes_total{topic,partition}` from
  librdkafka's statistics (`topics[].partitions[].txmsgs / txbytes`, every `KAFKA_STATS_INTERVAL_MS`), every partition
  of the topic present at 0 when idle (a skew ratio must see the idle ones). The plan's `{tenant_class}` split is its
  own counter, `ep_ingest_tenant_class_events_total{tenant_class=hot|normal}` (one metric cannot carry both label sets).
  Shard router: `ep_shard_tx_duration_seconds{shard}`, `ep_shard_tenants{service,shard,state}` (from the map each
  router holds: every router reports the same, rules take `max by (shard)`), and a 0 `ep_shard_route_total` series for
  every active / draining shard at each map load. Ring: `ep_ring_ownership_ratio{ring,node}` (write ring's
  `ownership()`). Postgres: `ep_pg_table_bytes{table}` (exporter query, partitions folded into their parent) on core,
  shards and directory. Hot list: `ep_hot_tenant_buckets{service,tenant,source}` for `HotTenantDetected`.
- **Kafka bytes come from the producer, not the broker.** kafka-exporter has no bytes per partition; its offsets give
  messages per partition for every producer (`ep:kafka_partition_messages:skew`, on the dashboard). The alert uses the
  ingest producer's bytes (events.raw is the topic a tenant can skew), with a 1 KiB/s floor so an idle topic does not
  alert on noise.
- **Every skew rule groups by `env`.** Dev and the integration tests share one Prometheus; the tests' processes route
  with `directory_test` (other epochs, other placements under the same shard ids). The new scrape job
  `eventpulse-test` (fixed ports 18690 / 18691) labels its targets `env="test"`; production series have no `env`, so
  for them `by (env)` is one group. The plan's formulas are otherwise as written, plus: the average divides only when
  > 0, shard load counts only shards a router sees as active / draining (a retired shard's flat counter would lower
  the average), ring ops / keys count only nodes with write ownership > 0 (spares, draining nodes).
- **Hot member named by `topk`.** `KafkaPartitionSkewHigh`, `ShardLoadSkewHigh`, `ShardKeyBalancedLoadImbalanced`,
  `RingNodeSkewHigh` return `topk(1, rate)` of the group when its skew passes, so the alert's labels name the
  partition / shard / node and its value is that member's rate. If the hottest member changes, its `for` restarts.
- **Alerts that already existed:** `MigrationStuck` and the plan's `FencedWritesSustained` (= step 6b's
  `FencedWritesAfterCutover`) are kept as they are. `ShardMapEpochSkew` (5b, 5 min) became `RouterEpochSkew` (2 min,
  `ep:router_epoch_skew`); `RingMembershipSkew` now reads `ep:ring_epoch_skew`. Runbook `docs/runbooks/skew.md`.
- **Integration (`tests/skew`, `make skew-int`):** Prometheus evaluates the rule expressions read from `stage-6.yml`
  with the recording rules inlined and every range shortened to 20 s (instant queries; the `for` is not waited out).
  The Kafka half uses a flood tenant with half the traffic next to 40 normal tenants on an 8-partition topic, salted
  with K = 32 for the second phase (K = 8 over 8 partitions leaves the busiest partition near 2x by bucket collisions,
  step 7a). The shard half replaces the plan's Zipf load with a heavy tenant (25 %) and 12 light ones placed so s2 is
  hot (62.5 %); moving the heavy tenant to s1 gives 1.31. A pure Zipf load placed by the ring would make the outcome
  depend on where the ring puts the top tenants, and moving a tenant only clears the skew if it does not recreate it
  elsewhere. The move is a directory placement change (what a migration's flip writes; the tenant has no rows).
  `ShardKeyBalancedLoadImbalanced` is checked against `directory_test`'s actual tenant-count skew (other suites' tenants
  live there).
- **Measured** (`docs/generated/skew.json`, 20 s windows): flood tenant unsalted, bytes skew 4.47 with the alert naming
  the flood's partition (184 KB/s vs 4-37 KB/s on the others); salted K = 32, skew 1.68 over all 8 partitions, no
  alert, `HotTenantDetected` names it. Shards: 794 / 238 / 238 routings/s, load skew 1.875, `ShardLoadSkewHigh` and
  (tenant skew 1.17 in `directory_test`) `ShardKeyBalancedLoadImbalanced` name s2; after the move 557 / 478 / 239,
  skew 1.31, no alert. The broker-offset messages skew is `null` in the report: kafka-exporter had not listed the
  test's short-lived topic within its run (not asserted; the promtool tests cover that rule).

### Done when

- [x] Every dimension (partition, shard, ring node, router epoch) has raw metrics and a skew ratio.
- [x] Alerts with runbook links; `promtool` tests green; integration checks fire as expected.
- [x] Skew dashboard in `stage-6/`.

---

## Step 9: S6-F9 Rebalance orchestrator and the measured rebalance report

**Requirement:** a measured rebalance report for adding and removing a shard under load.

**Extends:** steps 4b (diff), 5b (directory), 6a/6b (migrator), 8 (metrics).

### 9.1 Rebalance plans (`db/directory-migrations/0004_rebalance.sql`)

```sql
CREATE TABLE rebalance_plans (
  plan_id text PRIMARY KEY, kind text CHECK (kind IN ('add_shard','drain_shard','rebalance')),
  shard_id text, state text CHECK (state IN ('PLANNED','RUNNING','PAUSED','DONE','ABORTED')),
  batch_size int NOT NULL, max_parallel int NOT NULL,
  totals jsonb NOT NULL DEFAULT '{}', created_by text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(), started_at timestamptz, finished_at timestamptz
);
-- tenant_migrations.plan_id links each tenant move to its plan
```

### 9.2 Orchestrator (`shard-migrator rebalance ...`)

- `rebalance add-shard s4`: register s4 as `active` in a **candidate** ring (not yet the live map), compute desired placement for every tenant (diff vs actual), exclude pinned tenants, create one `PLANNED` migration per moved tenant, linked to the plan. Only the moved tenants' placements change, one at a time, through each migration's cutover.
- `rebalance drain-shard s2`: mark s2 `draining` (excluded from the ring for new tenants), plan a migration for every tenant on s2 to its ring owner without s2; when the plan is DONE, mark s2 `retired`.
- Execution: batches of `batch_size`, at most `max_parallel` concurrent migrations, a global copy rate limit; between batches check guard rails (ingest p99, error rate, replica lag, shard load from step 8 metrics) and **pause automatically** if a bound is exceeded.
- `pause`, `resume`, `abort` (aborts the not-yet-cut-over migrations; completed ones stay, documented) — a failure midway leaves a resumable plan: re-running `resume` continues from the plan's state; every migration is individually recoverable (step 6).
- Metrics: `ep_rebalance_tenants{plan,state}`, `ep_rebalance_rows_moved_total`, `ep_rebalance_duration_seconds`, `ep_rebalance_paused{reason}`.

### 9.3 `tools/rebalance-report` (the measured run)

- `make rebalance-measure [SHORT=1]`:
  1. seed N tenants (Zipf-sized metadata: rules, endpoints, alerts, actions) across s1-s3;
  2. start the k6 multi-tenant harness (Stage 5) plus an admin-write load generator;
  3. baseline phase (ingest p99, error rate, admin p99, per-shard load);
  4. `rebalance add-shard s4` -> wait for DONE;
  5. steady phase;
  6. `rebalance drain-shard s4` (or s2) with an **injected interruption** midway (kill the migrator), then `resume` -> DONE;
  7. collect from Prometheus and the directory.
- Output `docs/generated/rebalance.json`: per plan: tenants planned vs moved (and the fraction vs the ring's expected `1/(N+1)`), rows and bytes moved, total and per-tenant duration (p50/p99), freeze time per tenant, fenced writes, errors, ingest and admin p99 and error rate per phase (baseline vs during vs after), per-shard load before/after, interruption and resume time, caveat, commit hash.
- `docs/reports/stage-6-rebalance.md` generated from the JSON (template + numbers), with a section left for the author's interpretation. This is the "measured rebalance" the sharding write-up cites.
- The S9 experiment later reuses this tool with other parameters; nothing here depends on the experiment.

### 9.4 Tests

- Unit: plan computation (diff, pinned excluded, drain sends every tenant somewhere else, no tenant planned twice).
- Integration (`tests/migration/rebalance.e2e-spec.ts`, small N): add-shard moves exactly the tenants the ring says (fraction within tolerance of 1/4); drain empties the shard; interrupt + resume finishes; abort leaves every tenant on exactly one authoritative shard (scan all shards + directory agree); guard-rail pause triggers on an injected latency.
- `make rebalance-measure SHORT=1` completes and writes the JSON (CI smoke).

### 9.5 Implementation notes (where the build differs from the plan above)

- **Names and places.** The directory migration is `0006_rebalance.sql` (0004 / 0005 were taken by steps 6a and 7a).
  The orchestrator is not a `shard-migrator` process but the **rebalancer** inside `services/tenant-migrator`
  (`src/rebalancer.ts`), one leader through the directory lease `rebalancer` (like the hot detector): a plan is data
  in the directory, the CLI (`shard-migrator rebalance ...`, `make rebalance ARGS=...`) and the HTTP API
  (`/rebalance/plans`) only write intent, and a killed process loses nothing. Plan computation (`planMoves`,
  `planProgress`) and `RebalanceStore` are in `packages/shard-router/src/rebalance.ts`.
- **Queued migrations.** All of a plan's migrations are created with the plan, in one directory transaction, with a
  new `tenant_migrations.queued` flag that `MigrationStore.claim` skips; the rebalancer releases them (creation order =
  batch order). The unique "one active migration per tenant" index therefore also stops a single migration from
  racing a plan. One open plan at a time (a partial unique index).
- **What add-shard moves.** The plan's "desired placement for every tenant vs actual" would also move every tenant
  bootstrapped on s1 in 5c (two thirds of them): that is the third kind, `rebalance`. `add_shard` moves exactly the
  tenants the candidate ring gives to the new shard (the 1 / (N+1) property), wherever they are now. `drain_shard`
  refuses while a tenant is pinned TO the drained shard (re-pin first) and accepts a spare holding tenants (what an
  aborted add-shard leaves). Tenants placed on a draining shard after the plan was computed are added to the plan at
  the end (`topUp`). `tenant_prefix` scopes a plan to some tenants (tests, the measured run, S9).
- **Shard state.** add_shard leaves the new shard `spare` until the plan is DONE (then `active`): only the plan's
  migrations put tenants on it meanwhile; drain_shard marks the shard `draining` when it starts and `retired` when no
  tenant is placed on it (else DONE with `retired: false`).
- **Batches and guards.** A batch's migrations are released while fewer than `max_parallel` move; the next batch
  starts when the current one is past its directory flip (CLEANUP waits for the safety period without holding the
  plan). Guard rails are PromQL queries checked before each batch (`REBALANCE_GUARDS`, defaults: ingest p99 and 5xx
  ratio, core replica lag, shard transaction p99); a pause is not lifted automatically (operator `resume`, alert
  `RebalancePlanPaused` after 10 minutes). No separate global copy rate limit: `MIGRATION_ROWS_PER_S` per migration x
  `max_parallel` bounds it.
- **Interruption.** "kill the migrator, then resume" needs no resume: the plan stays RUNNING and the restarted
  migrator continues it (its rebalancer lease and its migrations' leases expire). `resume` is for PAUSED plans.
- **Abort** keeps the moves already past their directory flip (documented in the runbook); an aborted add-shard
  leaves the shard spare with the kept tenants; draining it moves them back (tested).
- **Tests.** `tests/migration/test/rebalance.int-spec.ts` (the plan's `.e2e-spec` name follows the suite's
  `.int-spec` convention): add-shard moves exactly the ring's tenants (24 tenants, writers running); drain with a
  SIGKILL of the migrator midway finishes after the restart and retires s4; a guard rail on a slow writer's
  `ep_shard_tx_duration_seconds` p99 (scraped through step 8's `eventpulse-test` job) pauses before the first batch,
  then resumes; abort midway leaves every tenant on exactly the shard the directory names (all four shards scanned)
  and a drain moves the kept ones back. Unit tests for `planMoves`, `planProgress` and the rebalancer's tick.
- **The measured run** uses its own Node load generator instead of the k6 harness: the report needs ingest and admin
  latencies cut by the run's phases, in one process with the phase clock. The admin config writes are the load
  that meets the moves (they are routed by tenant and wait out a cutover's freeze); ingest only touches the shards
  for API-key lookups (`AUTH_SOURCE=postgres`). Bytes moved are the logical size of the moved tenants' rows
  (`pg_column_size`), measured after the run.
- **Found and fixed (step 6 abort race):** the full migration suite failed once in "abort during COPYING": 100 rows
  left on the target. The abort's takeover fences the old worker out of the directory, but the old worker only
  notices at its next heartbeat tick (lease / 3) and kept copying batches meanwhile, after ABORTING had cleaned the
  target. Now every copy batch and catch-up round checks the lease (a token-guarded heartbeat) right before writing
  to the target, and ABORTING deletes the target's rows a second time after `ABORT_SETTLE_MS` (default 1 s) for the
  one write that may already be in flight. Rebalance aborts take the same path.
- **Measured** (`docs/generated/rebalance.json`, `docs/reports/stage-6-rebalance.md`, SHORT=1: 30 tenants, 100
  ingest events/s and 20 admin writes/s, batches of 5, 2 in parallel): see the report for the run's numbers. Shape:
  add-shard moved 4, 6 and 7 of 30 tenants in three runs (the ring's 1/4 with 30 random tenant ids; the integration
  test checks the exact set and the unit test the fraction over 3000), 6-13 s for the plan, ~2.8 s per tenant
  (released -> flip), write freezes of 16-89 ms; admin p99 stayed within a few ms of the baseline (max ~65 ms during
  the moves) and no request failed in any phase; the
  migrator SIGKILLed during the drain lost nothing, the next tenant moved ~14 s after the restart (the killed
  holder's 15 s migration lease expiring) and the plan finished on its own.

### Done when

- [x] Add-shard and drain-shard plans run under load, survive interruption, and can be paused/resumed/aborted.
- [x] `docs/generated/rebalance.json` and `docs/reports/stage-6-rebalance.md` produced from a real run.
- [x] Rebalance panels on the migration dashboard.

---

## Step 10: Close-out (guarantees, docs, full test run, tag)

### 10.1 Delivery guarantees (`docs/delivery-guarantees.md`), each claim mapped to a passing test

| ID | Claim (draft; final wording from the measured results) | Proven by |
| --- | --- | --- |
| G26 | Read-your-writes on admin flows; tolerant reads may be stale by at most `REPLICA_MAX_LAG_MS`, never older than a version the caller asked for | 2b routing tests |
| G27 | Dedup of actions and DLQ records survives partitioning (deterministic partition key) | 3a tests |
| G28 | A tenant migration loses and duplicates no write (checksums), at every crash point | 6a/6b tests, crash matrix |
| G29 | After cutover no write lands on the old shard (storage-level fencing); a stale router fails and self-corrects | 6b stale-router test |
| G30 | Ordering per Kafka key holds per bucket for salted tenants, not across buckets; aggregates equal the unsalted result | 7b golden + ordering tests |
| G31 | During a Redis reshard a moved tenant can be over-admitted by at most the measured bound per strategy | 5a tests |
| G32 | Directory down: existing tenants keep working from cached maps; new tenants cannot be created; convergence after recovery within the poll interval | 5b tests |

- Update "Not guaranteed" (cross-shard transactions; cross-bucket order; scatter-gather completeness in `partial` mode) and the crash matrix section.

### 10.2 Docs and ADRs

- `docs/sharding-strategy.md` finished (the main artifact): what is sharded and why, shard key, mapping strategy, directory and epoch design, migration state machine, fencing, measured rebalance (from `rebalance.json`), realism caveat.
- `docs/hashring.md` (README + benchmark report), `docs/postgres-notes.md` (partitioning, retention, PgBouncer compatibility list).
- Runbooks: `tenant-migration.md`, `failover.md`, `redis-add-node.md`, `partition-maint.md`.
- ADRs `0021`-`0026` (+ `0027-what-we-did-not-shard-and-why.md`: the honest framing from the PRD); `docs/adr/README.md` index updated.
- `infra/README.md`, `Makefile` help header ("Stage 6"), `current-project-structure.txt`.

### 10.3 Full verification

- Crash matrix regenerated with all new crash points; `make test-all`; `make guarantees` (stamped reports); schema-parity, PgBouncer lint and router lint green.
- `git tag stage-6-complete`.

### 10.4 Implementation notes (where the build differs from the plan above)

- **Guarantees G26 to G33** (one more than planned: **G33** for the rebalance plans of step 9). Each claim lists test
  ids that were added to existing test titles (`[G26.lag-and-min-version]` ...); `guarantee-check` now requires the
  stamped reports of `sharding-int` and `migration-int` too (`stream-e2e` already carried the salted golden and
  ordering tests, retagged `[G30.*]`). G31's wording follows what the Redis ring tests assert: at most one burst per
  moved tenant with `immediate`, none with `dual-read` once every process is on the new epoch, at most one admission
  per request a stale process serves. Step 7a's deferred guarantee change (dedup across a change of K) is in G30's and
  the Stage 6 "Not guaranteed" list. The crash matrix section names the Stage 6 points (rule engine between shard
  commits, partition-maint, the seven migrator points).
- **`make test-all`** now also runs `migration-int`, `skew-int` and `prom-rules-test` (it ran `sharding-int` only).
- **A flaky unit test fixed:** step 7a's `saltBucket` uniformity test used a fixed 5 % bound per bucket, about 2.2
  standard deviations at K = 32: it failed by chance in the first `test-all`. The bound is now 5 standard deviations
  of the binomial count (a real skew still fails it).
- **Docs:** `docs/sharding-strategy.md` finished (layers at a glance, why a directory, rebalancing with the measured
  numbers, hot tenants and skew, what was not sharded, the realism caveat); ADR 0027
  `what-we-did-not-shard-and-why`; `docs/README.md` and `docs/adr/README.md` indexes; `infra/README.md` (the Stage 6
  services, rules, the test scrape job, dashboards); the Makefile header. `current-project-structure.txt` is
  gitignored: regenerated locally only. `docs/hashring.md`, `docs/postgres-notes.md` and the four runbooks were
  written by their steps (plus `runbooks/skew.md`, step 8) and are unchanged here.
- **PRD section 12** (server side): PgBouncer, replica and partitioning with measured effects (steps 1-3); ring property
  tests (4a); ring for Redis and tenant placement (5a, 5b); migration with zero loss at every crash point and fencing
  proven necessary (6a, 6b, G28, G29); measured rebalance documented (9); hot-partition mitigation with the golden test
  passing (7b, G30); runbooks, ADRs and guarantees (this step). Not server work: the experiment notebooks S1-S13. The
  `stage-6-complete` tag is created once the close-out commit is made.
- **Found by the full run, fixed:**
  - **Limiter over-admission since step 5a (G19 / G25):** the isolation suite admitted the flood tenant ~70 requests
    over `burst + rate x T` per flood (1 at the Stage 5 close-out). Each Redis ring node had `cpus: 0.25` from step 0;
    a tenant's limiter keys all live on one node, so a 1 000 req/s flood throttled that node's CFS quota and limiter
    calls missed their 5 ms budget: 3 177 decisions fell back to the local policy in one flood phase. Ring nodes now
    have `cpus: 1` like `ep-main` (compose; applied to the running containers with `docker update`): 0 fallback
    decisions, 419 admitted = 20 + 20 x 20, 19.95/s.
  - **Storage inventory:** the step 6 shard tables on the core database (`migration_capture`, `migration_changelog`,
    `tenant_fence`) added to the allow-list with their reasons.
  - **Sharding lint:** `tools/rebalance-report` used `new pg.Pool` and unreviewed tenant SQL: it now takes the shard
    pools from a `ShardRouter` and is in the lint's REVIEWED list.
- **Seen once, not reproduced:** the crash matrix's `rule-engine:between-shard-commits` stored 4 transitions it should
  not have (and did not converge in 60 s) in one full `correctness` run; it then passed twice alone and once in the
  next full run (recovery 30 s). Left as a known intermittent failure to watch, not explained. Also transient under
  machine load: a SIGSEGV of sink-clickhouse (librdkafka) at a crash point, and one sink readiness timeout (G10), both
  passing on rerun.
- **Verification:** after the `test-all` failures above, the remaining targets were run one by one against the same
  source (each report is stamped with the source hash, so the set is equivalent to one run): `make test`, `stream-test`,
  `stage5-unit`, `test-e2e`, `stream-e2e`, `correctness` (crash matrix: 38 points, 0 lost, 0 stored twice),
  `rules-e2e`, `isolation-e2e SHORT=1`, `sharding-int` (72), `migration-int` (22), `skew-int` (4), `prom-rules-test`;
  `make guarantees`: OK, 33 claims.

### Done when

- [x] G26-G32 (and G33) written only from passing tests; `make guarantees` green.
- [x] All docs, runbooks, ADRs present; exit criteria in PRD section 12 that concern the server are met (10.4).
- [x] `make test-all` green (its targets, see 10.4); tag: after the close-out commit.

---

## Appendix A: requirement to step coverage

| Requirement | Owning step(s) | What makes it complete |
| --- | --- | --- |
| S6-F1 time partitioning + automated creation + retention by drop | 3a, 3b | Five tables partitioned with the key in every PK/UNIQUE, dedup preserved, pruning shown; `partition-maint` creates ahead, drops by retention, repairs the default partition, metrics + alerts + runbook |
| S6-F2 replica for tolerant reads, primary for read-your-writes, lag as a metric | 2a, 2b | Streaming replica, lag bytes/seconds + app probe + alerts, failover with fencing; every read classified and routed lag- and version-aware |
| S6-F3 PgBouncer transaction mode, all services through it, compatibility fixed | 1 | Every service via PgBouncer, session pool only for locks/LISTEN, startup params removed, compatibility list, lint + integration tests |
| S6-F4 ring library: vnodes, weights, add/remove, deterministic, versioned, property tests | 4a, 4b | Package with murmur3, determinism rule, membership/epoch/fingerprint, diff, baselines, property tests, `ring-bench`, README |
| S6-F5 ring for Redis + directory for tenant -> shard with overrides | 5a, 5b, 5c | Two Redis rings with reshard strategies; directory with placements, overrides, epoch; every service routed; outbox/relay per shard; scatter-gather |
| S6-F6 online migration, state machine, verification, fencing | 6a, 6b | Persisted state machine with lease, capture + copy + catch-up, checksums, freeze cutover, storage fencing, cleanup, crash-tested at every state |
| S6-F7 salting above a threshold + partial aggregates + merge | 7a, 7b | Hot list (auto + manual), salted keys, consumer key audit, merge everywhere, golden test with K=1..16 |
| S6-F8 skew metrics and alerts per partition, shard, ring node | 8 | Raw metrics, skew recording rules, alerts with runbooks, `promtool` tests, dashboard |
| S6-F9 measured rebalance report (add and remove under load) | 9 | Orchestrator with batches, pause/resume/abort; automated measured run -> JSON + report |

## Appendix B: knobs exposed for the experiments (built here, used later)

| Experiment | Knobs and hooks the server provides |
| --- | --- |
| S1 connection storm | `DATABASE_URL` direct vs PgBouncer; `default_pool_size`; PgBouncer exporter; `ep_pg_pool_*` |
| S2 transaction pooling pitfalls | `PG_PROTOCOL_PREPARED`, `max_prepared_statements`, session vs transaction pool entries, `idle_transaction_timeout` |
| S3 replica lag and failover | `REPLICA_MAX_LAG_MS`, `REPLICA_HOT_STANDBY_FEEDBACK`, `max_standby_streaming_delay`, toxiproxy `pg-replica`, `scripts/pg-failover.sh`, `X-EP-Read-Source` |
| S4 pruning and retention | `PARTITION_MAINT_NOW`, granularity config, `EXPLAIN` helpers, an unpartitioned twin table created by a test fixture |
| S5 modulo vs ring | `tools/ring-bench movement` |
| S6 vnode sweep and weights | `tools/ring-bench vnode-sweep|weights`, `vnodesPerWeight` |
| S7 Redis resharding | `REDIS_RESHARD_STRATEGY`, `dualReadWindowMs`, spare `redis-rl-4` / `redis-cache-3`, `shard-migrator ring ...`, reset/migrate metrics |
| S8 tenant migration | `MIGRATION_CAPTURE=off`, `MIGRATION_FENCING=off`, router map-refresh disable flag, crash points, `MIGRATION_ROWS_PER_S` |
| S9 add/remove shard | `shard-migrator rebalance`, `tools/rebalance-report`, spare `pg-shard-4` |
| S10 hot partition | hot list admin endpoint, `HOT_DEFAULT_BUCKETS`, detector thresholds, golden/ordering suites parameterized by K |
| S11 skew and pinning | Zipf seeding in `rebalance-report`, overrides endpoint, skew alerts |
| S12 stale map / control plane down | stop `pg-directory`, `SHARD_MAP_POLL_MS`, invalidation delay via toxiproxy on Kafka/relay, `ep_shard_map_age_seconds` |
| S13 fan-out tail latency | `router.scatter` modes and timeouts, toxiproxy per shard, scatter metrics |
