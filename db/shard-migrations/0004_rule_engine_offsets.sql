-- Up Migration
-- Stage 6 (step 5c, S6-F5): the rule engine's offsets of aggregates.out live on EVERY shard, written in the same
-- transaction as that shard's alert transitions, states and actions. On restart the engine resumes from the minimum
-- stored offset over the shards; what a shard had already applied is suppressed by the rules' persisted states and
-- the transitions' primary key, so the effect on each shard stays exactly once even when a crash falls between two
-- shards' commits (services/rule-engine, crash point rule-engine:between-shard-commits).
--
-- Shard s1 is the core database: its table exists since db/migrations 0014 (same shape) and keeps its rows, which is
-- how the engine continues from where it was.
CREATE TABLE IF NOT EXISTS rule_engine_offsets (
  topic       text        NOT NULL,
  partition   int         NOT NULL,
  next_offset bigint      NOT NULL CHECK (next_offset >= 0),
  updated_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (topic, partition)
);

-- Down Migration
-- Not dropped on s1 (it belongs to db/migrations 0014 there); dropped on the other shards.
DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pgmigrations WHERE name = '0014_alerts') THEN DROP TABLE IF EXISTS rule_engine_offsets; END IF;
EXCEPTION WHEN undefined_table THEN DROP TABLE IF EXISTS rule_engine_offsets;
END $$;
