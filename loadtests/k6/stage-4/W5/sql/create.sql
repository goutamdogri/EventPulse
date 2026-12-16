-- One table of the W5 ClickHouse half. events_raw's columns that matter here (tenant, id, type, time, value, a small
-- payload), plain MergeTree (no FINAL questions), events_raw's day partition. The placeholders are replaced by
-- ch.sh with sed: __TABLE__, __TYPE__ (LowCardinality(String) or String), __ORDER__ (the sort key).
CREATE TABLE __TABLE__ (
  tenant_id   LowCardinality(String),
  event_id    UUID,
  type        __TYPE__,
  occurred_at DateTime64(3, 'UTC'),
  value       Float64,
  payload     String CODEC(ZSTD(3))
) ENGINE = MergeTree
PARTITION BY toYYYYMMDD(occurred_at)
ORDER BY __ORDER__
