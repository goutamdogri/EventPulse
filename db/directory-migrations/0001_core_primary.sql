-- Up Migration
-- Stage 6 (step 2a, S6-F2): which node of the core Postgres pair (containers "postgres" and "postgres-replica") is the
-- primary. The ONE place that decides it:
--   - scripts/pg-failover.sh promote writes it (after fencing the old primary, before repointing PgBouncer);
--   - infra/compose/postgres/node-entrypoint.sh reads it on every start: a node that is not the marked primary and
--     has no standby.signal is a returning old primary and refuses to start (fencing against split brain).
-- epoch: +1 per promotion. timeline: the new primary's timeline after promotion (pg_control_checkpoint()).
CREATE TABLE core_primary (
  cluster      text        PRIMARY KEY CHECK (cluster = 'core'),
  node         text        NOT NULL CHECK (node IN ('postgres', 'postgres-replica')),
  timeline     integer     NOT NULL DEFAULT 1,
  epoch        bigint      NOT NULL DEFAULT 1,
  promoted_at  timestamptz NOT NULL DEFAULT now(),
  promoted_by  text        NOT NULL DEFAULT 'initial'
);
CREATE TABLE core_primary_history (
  epoch        bigint      PRIMARY KEY,
  node         text        NOT NULL,
  previous     text,
  timeline     integer     NOT NULL,
  promoted_at  timestamptz NOT NULL DEFAULT now(),
  promoted_by  text        NOT NULL,
  detail       jsonb       NOT NULL DEFAULT '{}'
);
INSERT INTO core_primary (cluster, node) VALUES ('core', 'postgres');
INSERT INTO core_primary_history (epoch, node, timeline, promoted_by) VALUES (1, 'postgres', 1, 'initial');

-- Down Migration
DROP TABLE core_primary_history;
DROP TABLE core_primary;
