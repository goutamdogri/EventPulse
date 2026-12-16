-- One table of W7. events_raw's columns and day partition; plain MergeTree (no FINAL questions). ch-side placeholders
-- replaced by run.sh with sed: __TABLE__, __ORDER__ (the sort key), __EXTRA__ (a skipping index or a projection,
-- with its leading comma, or nothing).
CREATE TABLE __TABLE__ (
  tenant_id   LowCardinality(String),
  event_id    UUID,
  type        LowCardinality(String),
  occurred_at DateTime64(3, 'UTC'),
  value       Float64,
  payload     String CODEC(ZSTD(3))
  __EXTRA__
) ENGINE = MergeTree
PARTITION BY toYYYYMMDD(occurred_at)
ORDER BY __ORDER__
