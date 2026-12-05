# db/shard-migrations

Stage 6: tenant-scoped DDL, applied to **every** Postgres shard (`s1` = the core database, `s2`, `s3`, `s4` spare)
by `tools/pg-migrate` (`make migrate-shards`, `make migrate-shards-test`), migrations table `shard_pgmigrations`.

- `0001_baseline.sql` is the tenant schema as it was after `db/migrations/0018`. On the core database (`s1`) it is
  recorded as applied without running (the tables are already there); new shards run it.
- Any change to a tenant table goes here from now on, never into `db/migrations` (which keeps only global tables:
  processor checkpoints, DLQ, replays, the Stage 3 archive).
- `tests/sharding` (`make shard-parity-test`) fails if any two shards differ in columns, constraints, indexes or
  triggers of a tenant table.
