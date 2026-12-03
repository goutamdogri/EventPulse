-- Up Migration
-- Stage 4 (S4-F9): retire the Postgres events sink. Events live in ClickHouse events_raw (sink-clickhouse); Postgres
-- keeps metadata, the outbox and the processor's checkpoints. Apply it with scripts/retire-pg-sink.sh (make
-- retire-pg-sink), which first checks that the comparison report exists and that the old sink's groups are drained.
--
-- 1. events -> events_stage3_archive. A rename, not a drop: no data is lost, and the Stage 1-3 experiments' rows stay
--    readable. Dropping it is a separate, manual step that asks first (make pg-drop-archive). Its indexes keep their
--    names (events_pkey, events_tenant_time_idx). Nothing reads or writes it any more (the storage inventory test and
--    scripts/check-no-pg-events.sh fail on any new reference).
-- 2. tenant_counters (0003) fed nothing: it was experiment B4's hot-row counter (COUNTER_MODE=hot in ingest-api,
--    removed since); no service reads it. Dropped.
-- 3. sink_offsets (0005) was the Postgres sink's progress table (highest stored offset per group / partition, written
--    in the same transaction as the rows). Only consumer-sink used it; sink-clickhouse's progress is its committed
--    Kafka offset. Dropped (the plan's "delete the sink-postgres rows" leaves an empty table nothing uses).
ALTER TABLE events RENAME TO events_stage3_archive;
COMMENT ON TABLE events_stage3_archive IS 'Stage 1-3 events (the Postgres sink), archived by S4-F9 (0011). Read-only history; events are in ClickHouse events_raw. Drop with make pg-drop-archive.';
DROP TABLE tenant_counters;
DROP TABLE sink_offsets;

-- Down Migration
-- Brings the tables back (the archive's rows included). tenant_counters and sink_offsets come back empty: their rows
-- were never data (a benchmark counter and the old sink's progress, which it rebuilds).
CREATE TABLE sink_offsets (
  consumer_group text        NOT NULL,
  topic          text        NOT NULL,
  partition      int         NOT NULL,
  max_offset     bigint      NOT NULL,
  updated_at     timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer_group, topic, partition)
);
CREATE TABLE tenant_counters (
  tenant_id text   PRIMARY KEY,
  n         bigint NOT NULL DEFAULT 0
);
COMMENT ON TABLE events_stage3_archive IS NULL;
ALTER TABLE events_stage3_archive RENAME TO events;
