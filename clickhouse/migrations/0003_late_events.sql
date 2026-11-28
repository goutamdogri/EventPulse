-- Stage 4 (S4-F3): events the processor did NOT count in some of their windows (late beyond the allowed lateness, or
-- the partition state was full), from the side output topic events.late, written by sink-clickhouse role "late"
-- (group sink-clickhouse-late). For inspection and offline correction: nothing the processor rejects is lost.
--
--   ReplacingMergeTree on (tenant_id, occurred_at, event_id): the side output is at least once (a replay or a crash
--   produces the record again), so copies collapse; FINAL for exact counts.
--   rejected_windows: the window specs that did not count it (the others did).
--   TTL 30 days on received_at: long enough to correct, short enough not to become a second events table.
--   Query: SELECT ... FROM late_events FINAL WHERE tenant_id = {tenant:String} AND occurred_at >= ... (tenant-scoped).

CREATE TABLE IF NOT EXISTS late_events (
  tenant_id        LowCardinality(String),
  event_id         UUID,
  type             LowCardinality(String),
  occurred_at      DateTime64(3, 'UTC'),
  received_at      DateTime64(3, 'UTC'),
  schema_version   UInt16,
  value            Float64,
  has_value        UInt8,
  payload          String CODEC(ZSTD(3)),
  watermark_at     DateTime64(3, 'UTC'),
  lateness_ms      Int64,
  rejected_windows Array(LowCardinality(String)),
  reason           LowCardinality(String),
  processor_id     LowCardinality(String),
  src_topic        LowCardinality(String),
  src_partition    UInt16,
  src_offset       UInt64,
  emitted_at       DateTime64(3, 'UTC'),
  inserted_at      DateTime64(3, 'UTC') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(inserted_at)
PARTITION BY toYYYYMM(occurred_at)
ORDER BY (tenant_id, occurred_at, event_id)
TTL toDateTime(received_at) + INTERVAL 30 DAY
SETTINGS non_replicated_deduplication_window = 1000;
