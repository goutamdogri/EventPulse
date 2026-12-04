# db/directory-migrations

Stage 6: DDL of the control-plane database `pg-directory` (shard registry, tenant placements, pinned overrides,
shard map epoch, ring memberships, API key index, tenant migrations, hot tenants, rebalance plans).

Applied by `tools/pg-migrate` (`make migrate-directory`, `make migrate-directory-test`), migrations table
`directory_pgmigrations`. The first migration arrives with step 5b of `docs/plans/stage-6-server-build-plan.md`.
