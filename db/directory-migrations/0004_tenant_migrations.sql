-- Up Migration
-- Stage 6 (step 6a, S6-F6): tenant migrations (moving one tenant from a source shard to a target shard online).
--
--   tenant_migrations       one row per migration: its state, progress (copy cursors, changelog cursor, counts) and
--                           the worker lease. lease_token is the FENCING token: +1 at every claim, and every state
--                           transition is guarded by it, so a worker that lost its lease (paused, partitioned) cannot
--                           advance the state after another worker claimed the migration.
--   migration_transitions   every state change: from, to, when, who (operator or worker), detail. Written in the SAME
--                           transaction as the state change (services/tenant-migrator MigrationStore.transition).
--
-- State machine (6a: PLANNED -> COPYING -> DUAL_WRITE, ABORTING -> ABORTED; 6b: VERIFYING -> CUTOVER -> CLEANUP -> DONE):
--   PLANNED -> COPYING -> DUAL_WRITE -> VERIFYING -> CUTOVER -> CLEANUP -> DONE
--   any state before CUTOVER commits -> ABORTING -> ABORTED
-- At most one active (not DONE / ABORTED) migration per tenant.
CREATE TABLE tenant_migrations (
  migration_id  text        PRIMARY KEY CHECK (migration_id ~ '^m_[0-9A-HJKMNP-TV-Z]{26}$'),
  tenant_id     text        NOT NULL,
  source_shard  text        NOT NULL REFERENCES shards,
  target_shard  text        NOT NULL REFERENCES shards,
  state         text        NOT NULL CHECK (state IN ('PLANNED', 'COPYING', 'DUAL_WRITE', 'VERIFYING', 'CUTOVER', 'CLEANUP', 'DONE', 'ABORTING', 'ABORTED')),
  progress      jsonb       NOT NULL DEFAULT '{}',
  lease_owner   text,
  lease_until   timestamptz,
  lease_token   bigint      NOT NULL DEFAULT 0,
  plan_id       text,
  cleanup_after timestamptz,
  error         text,
  created_by    text        NOT NULL,
  created_at    timestamptz NOT NULL DEFAULT now(),
  updated_at    timestamptz NOT NULL DEFAULT now(),
  CHECK (source_shard <> target_shard)
);
CREATE UNIQUE INDEX one_active_migration_per_tenant ON tenant_migrations (tenant_id) WHERE state NOT IN ('DONE', 'ABORTED');
CREATE INDEX tenant_migrations_claimable_idx ON tenant_migrations (lease_until) WHERE state NOT IN ('DONE', 'ABORTED');

CREATE TABLE migration_transitions (
  migration_id text        NOT NULL REFERENCES tenant_migrations,
  seq          integer     NOT NULL,
  from_state   text,
  to_state     text        NOT NULL,
  at           timestamptz NOT NULL DEFAULT now(),
  operator     text        NOT NULL,
  lease_token  bigint      NOT NULL,
  detail       jsonb       NOT NULL DEFAULT '{}',
  PRIMARY KEY (migration_id, seq)
);

-- Down Migration
DROP TABLE migration_transitions;
DROP TABLE tenant_migrations;
