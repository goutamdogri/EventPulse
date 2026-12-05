-- Up Migration
-- Stage 6 (step 9, S6-F9): rebalance plans (add a shard, drain a shard, move every tenant to its ring position).
--
--   rebalance_plans          one row per plan. A plan is a set of tenant migrations (tenant_migrations.plan_id),
--                            created together with it; the rebalancer in services/tenant-migrator (one leader, lease
--                            'rebalancer') releases them in batches of batch_size, at most max_parallel moving at once,
--                            and checks its guard rails between batches (PAUSED with paused_reason when one trips).
--                            States: PLANNED -> RUNNING <-> PAUSED -> DONE | ABORTED (ABORTED from any but DONE).
--                            tenant_prefix: only tenants whose id starts with it (a partial rebalance: tests, measured
--                            runs, S9); NULL = every tenant. totals: counts and measurements written by the rebalancer.
--   tenant_migrations.queued a plan's migration waiting for its batch: no worker claims it (MigrationStore.claim)
--                            until the rebalancer releases it. Plain migrations (POST /migrations) are never queued.
CREATE TABLE rebalance_plans (
  plan_id       text        PRIMARY KEY CHECK (plan_id ~ '^rb_[0-9A-HJKMNP-TV-Z]{26}$'),
  kind          text        NOT NULL CHECK (kind IN ('add_shard', 'drain_shard', 'rebalance')),
  shard_id      text        REFERENCES shards,
  state         text        NOT NULL CHECK (state IN ('PLANNED', 'RUNNING', 'PAUSED', 'DONE', 'ABORTED')),
  batch_size    int         NOT NULL CHECK (batch_size > 0),
  max_parallel  int         NOT NULL CHECK (max_parallel > 0),
  tenant_prefix text,
  paused_reason text,
  totals        jsonb       NOT NULL DEFAULT '{}',
  created_by    text        NOT NULL,
  created_at    timestamptz NOT NULL DEFAULT now(),
  started_at    timestamptz,
  finished_at   timestamptz,
  updated_at    timestamptz NOT NULL DEFAULT now(),
  CHECK (kind = 'rebalance' OR shard_id IS NOT NULL)
);
-- one plan at a time changes placements: two concurrent plans would compute their moves from the same old map
CREATE UNIQUE INDEX one_open_rebalance_plan ON rebalance_plans ((true)) WHERE state IN ('PLANNED', 'RUNNING', 'PAUSED');

ALTER TABLE tenant_migrations ADD COLUMN queued boolean NOT NULL DEFAULT false;
CREATE INDEX tenant_migrations_plan_idx ON tenant_migrations (plan_id) WHERE plan_id IS NOT NULL;

-- Down Migration
DROP INDEX tenant_migrations_plan_idx;
ALTER TABLE tenant_migrations DROP COLUMN queued;
DROP TABLE rebalance_plans;
