# Infrastructure

Compose files in `infra/compose/` (`make help` lists the targets):

- `docker-compose.runtime.yml`: Postgres (metadata, outbox, dead-letter index, processor checkpoints), Redis (API idempotency keys), ClickHouse (events and aggregates).
- `docker-compose.kafka.yml`: 3 KRaft brokers, the topics, the Schema Registry.
- `docker-compose.monitoring.yml`, `docker-compose.test.yml`: Prometheus and Grafana, Toxiproxy.

The data flow since Stage 4 (S4-F9 retired the Postgres events sink, `consumer-sink`):

```
ingest-api -> events.raw -+-> sink-clickhouse (raw) -> ClickHouse events_raw        bad data -> events.dlq + Postgres dlq_meta
                          +-> processor -> aggregates.out -> sink-clickhouse (agg) -> agg_1m / agg_1h / agg_5m_s1m
                                    \-> events.late -> sink-clickhouse (late) -> late_events
admin-api -> Postgres (tenants, tenant_config, outbox) -> outbox-relay -> config.changed
```

What lives where and why: [docs/design/storage-after-stage-4.md](../docs/design/storage-after-stage-4.md).

## Stage 6 data layer (step 0)

Stage 6 adds small instances next to the core ones (`docker-compose.runtime.yml`). Several databases on one machine
share its CPU, memory and disk: Stage 6 numbers show mechanisms and relative behavior, never capacity.

| Container | Host port | Role | Memory limit |
| --- | --- | --- | --- |
| `ep-postgres` | 5434 | core database AND tenant shard `s1`; node 1 of the core pair (initial primary) | 2 GB |
| `ep-pgbouncer` | 6432 | PgBouncer 1.26 in front of every Postgres (step 1, S6-F3): `<db>` transaction pool, `<db>_session` session pool; [docs/postgres-notes.md](../docs/postgres-notes.md) | 128 MB |
| `ep-postgres-replica` | 5436 | hot standby of the core database (step 2a, S6-F2); either core node can be primary: `make pg-failover-status`, [runbooks/failover.md](../docs/runbooks/failover.md) | 1 GB |
| `ep-pg-directory` | 5437 | control plane: shard registry, placements, overrides, epoch (from step 5b) | 256 MB |
| `ep-pg-shard-2`, `-3` | 5442, 5443 | tenant shards `s2`, `s3` | 384 MB each |
| `ep-pg-shard-4` | 5444 | spare shard `s4` (added and drained by the rebalance, step 9) | 384 MB |
| `ep-redis-rl-1..4` | 6401-6404 | limiter ring (`noeviction`); `rl-4` is the spare | 192 MB each |
| `ep-redis-cache-1..3` | 6411-6413 | cache ring (`allkeys-lru`); `cache-3` is the spare | 192 MB each |

Added limits: about 3.0 GB (1.4 GB of Postgres, 1.3 GB of Redis); idle they use a few hundred MB.
Every Postgres has a dev and a test database (`eventpulse` / `eventpulse_test`, `directory` / `directory_test`).

Migrations come in three sets (`tools/pg-migrate`, `make migrate-all`, `make migrate-all-test`, `make migrate-status`):
`db/migrations` (core: global tables only from now on), `db/shard-migrations` (every tenant shard, `s1` included),
`db/directory-migrations` (`pg-directory`). `make shard-parity-test` fails if two shards' tenant schemas differ.

Services connect through PgBouncer (`DATABASE_URL=...:6432/<db>`); migrations use `DATABASE_URL_DIRECT` (Postgres
itself). Monitoring: job `pgbouncer` (pgbouncer-exporter :9127), job `postgres-stage6` (`postgres-exporter-stage6` in multi-target mode, `instance` = the database) and job
`redis-ring` (label `ring` = `limiter` | `cache`). Rule files: `infra/compose/prometheus/rules/*.yml`
(`make prom-rules-check`). Toxiproxy proxies for every new instance: `make toxiproxy`.

## CPU governor

It forces all CPU cores to run at their maximum clock speed by switching the power scaling governor to performance mode.

```bash
sudo cpupower frequency-set -g performance
```
