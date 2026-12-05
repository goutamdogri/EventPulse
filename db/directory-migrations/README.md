# db/directory-migrations

Stage 6: DDL of the control-plane database `pg-directory` (shard registry, tenant placements, pinned overrides,
shard map epoch, ring memberships, API key index, tenant migrations, hot tenants, rebalance plans).

Applied by `tools/pg-migrate` (`make migrate-directory`, `make migrate-directory-test`), migrations table
`directory_pgmigrations`.

- `0001_core_primary.sql` (step 2a): which node of the core pair is the primary (fencing).
- `0002_directory.sql` (step 5b): shards, map epoch, placements, overrides, API key index, ring memberships, audit,
  outbox. See [docs/shard-directory.md](../../docs/shard-directory.md).
