# db/directory-migrations

Stage 6: DDL of the control-plane database `pg-directory` (shard registry, tenant placements, pinned overrides,
shard map epoch, ring memberships, API key index, tenant migrations, hot tenants, rebalance plans).

Applied by `tools/pg-migrate` (`make migrate-directory`, `make migrate-directory-test`), migrations table
`directory_pgmigrations`.

- `0001_core_primary.sql` (step 2a): which node of the core pair is the primary (fencing).
- `0002_directory.sql` (step 5b): shards, map epoch, placements, overrides, API key index, ring memberships, audit,
  outbox. See [docs/shard-directory.md](../../docs/shard-directory.md).
- `0003_key_index_created_at.sql` (step 5c): `api_key_index.created_at` (the key reconciler's orphan age).
- `0004_tenant_migrations.sql` (step 6a): tenant migrations and their transitions (the tenant migrator's state).
- `0005_hot_tenants.sql` (step 7a): hot tenants (salted events.raw keys, auto or manual) and `leader_lease` (the hot
  detector's single leader). See [docs/hot-tenants.md](../../docs/hot-tenants.md).
