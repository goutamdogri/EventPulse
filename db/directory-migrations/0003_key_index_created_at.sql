-- Up Migration
-- Stage 6 (step 5c): when an api_key_index row was written. A key create writes the index row first and the shard row
-- second; a crash in between leaves an index row without a key (unusable). shard-migrator keys reconcile removes such
-- orphans once they are older than 10 minutes (an in-flight create is never mistaken for one).
ALTER TABLE api_key_index ADD COLUMN created_at timestamptz NOT NULL DEFAULT now();

-- Down Migration
ALTER TABLE api_key_index DROP COLUMN created_at;
