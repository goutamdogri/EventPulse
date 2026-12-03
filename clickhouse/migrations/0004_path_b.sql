-- Stage 4 (S4-F6): Path B, the stream processor's aggregates (aggregates.out, Avro aggregates.out-value), written by
-- sink-clickhouse role "agg" (group sink-clickhouse-agg). One table per window spec; the record's `window` picks it.
--
--   REPLACE, NEVER ADD. A row is one window's sub-aggregate from ONE source partition at ONE version
--   (version = 2*contributions + is_final). ReplacingMergeTree(version) keeps the highest version per
--   (tenant_id, type, window_start, src_partition): duplicate emissions, out-of-order versions, sink retries and a
--   reprocessed range (same keys, same versions, same content) all collapse to the same row.
--   Merges are eventual: EVERY read uses FINAL or argMax(col, version) per key, then sums over src_partition
--   (clickhouse/queries/path_b/; a static test rejects a path_b query without either).
--   non_replicated_deduplication_window: a retried sink batch (same insert_deduplication_token) is dropped at once.

CREATE TABLE IF NOT EXISTS agg_1m (
  tenant_id       LowCardinality(String),
  type            LowCardinality(String),
  window_start    DateTime('UTC'),
  src_partition   UInt16,
  cnt             UInt64,
  value_cnt       UInt64,
  sum_value       Float64,
  min_value       Nullable(Float64),
  max_value       Nullable(Float64),
  max_received_at DateTime64(3, 'UTC'),
  contributions   UInt64,
  is_final        UInt8,
  kind            LowCardinality(String),
  version         UInt64,
  watermark_ms    Nullable(Int64),
  processor_id    LowCardinality(String),
  emitted_at      DateTime64(3, 'UTC'),
  inserted_at     DateTime64(3, 'UTC') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(window_start)
ORDER BY (tenant_id, type, window_start, src_partition)
SETTINGS non_replicated_deduplication_window = 1000;

CREATE TABLE IF NOT EXISTS agg_1h AS agg_1m
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(window_start)
ORDER BY (tenant_id, type, window_start, src_partition)
SETTINGS non_replicated_deduplication_window = 1000;

CREATE TABLE IF NOT EXISTS agg_5m_s1m AS agg_1m
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(window_start)
ORDER BY (tenant_id, type, window_start, src_partition)
SETTINGS non_replicated_deduplication_window = 1000;

-- events.late-value v2 (S4-F6): the event was past the processor's dedup horizon, it may have been counted already.
ALTER TABLE late_events ADD COLUMN IF NOT EXISTS possible_duplicate UInt8 DEFAULT 0 AFTER reason;
