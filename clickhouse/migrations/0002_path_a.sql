-- Stage 4 (S4-F7): Path A, the aggregates maintained by ClickHouse materialized views, for comparison with the
-- processor (Path B). Applied by tools/ch-migrate. Statements must stay idempotent.
--
-- How it works: a materialized view is an INSERT trigger on events_raw. Every block the raw sink inserts is
-- aggregated (GROUP BY tenant, type, window) into partial aggregate STATES (-State functions) and written to the
-- AggregatingMergeTree target, whose background merges combine the states of one key. Queries finish the job with
-- the -Merge functions (clickhouse/queries/path_a/), so a window can have several rows until it is merged.
--
-- What it means (docs/design/path-a.md):
--   - additive and always open: a late event, however late, updates its window; no watermark, no finality
--   - it sees inserted BLOCKS, not merged rows: an event re-sent in another batch is counted twice, even though
--     events_raw (ReplacingMergeTree) collapses it later.
--   - a batch retried with the SAME insert_deduplication_token must not be counted twice. By default it IS: the
--     source block is dropped, but the view still aggregates it (measured on 25.8: a retried batch of 2 events gave
--     cnt 4). Two things stop that, both required:
--       * the insert sets deduplicate_blocks_in_dependent_materialized_views = 1 (packages/clickhouse insertBatch
--         does whenever it sends a dedup token), so the view's blocks get dedup ids derived from the source insert;
--       * each target table keeps a dedup window (non_replicated_deduplication_window below), like events_raw.
--     The view's dedup id comes from the SOURCE insert, never from the aggregated content, so two different batches
--     that happen to aggregate to identical rows are both kept. Asserted in tests/stream/test/path-a.e2e-spec.ts.
--   - it only sees inserts made AFTER the view exists: older rows need a one-off backfill
--     (make path-a-backfill = tools/agg-compare backfill-path-a: events_raw rows inserted before the view existed).
--
-- Windows: 1m and 1h tumbling are stored. The 5-minute window sliding by 1 minute is NOT stored: it is merged at
-- query time from the 1m states (clickhouse/queries/path_a/sliding.sql), so the 5x state multiplier of a sliding
-- window is paid at read time over the small 1m table, not at write time.
--
-- value / has_value: sum, min and max only over events whose AGG_VALUE_FIELD is a finite number (has_value = 1);
-- cnt counts every event. min / max of a window without values are NULL at query time (value_cnt = 0).
--
-- variants (documentation only, never executed): 1h chained from the 1m target instead of from events_raw:
--   CREATE MATERIALIZED VIEW agg_1h_from_1m_mv TO agg_1h_mv_target AS
--   SELECT tenant_id, type, toStartOfHour(window_start) AS window_start,
--          countMergeState(cnt) AS cnt, countIfMergeState(value_cnt) AS value_cnt, ...
--   FROM agg_1m_mv_target GROUP BY tenant_id, type, window_start;
-- Not used: both views read the same raw block, so 1m and 1h can never disagree about which events they saw.

CREATE TABLE IF NOT EXISTS agg_1m_mv_target (
  tenant_id       LowCardinality(String),
  type            LowCardinality(String),
  window_start    DateTime('UTC'),
  cnt             AggregateFunction(count),
  value_cnt       AggregateFunction(countIf, UInt8),
  sum_value       AggregateFunction(sumIf, Float64, UInt8),
  min_value       AggregateFunction(minIf, Float64, UInt8),
  max_value       AggregateFunction(maxIf, Float64, UInt8),
  max_received_at AggregateFunction(max, DateTime64(3, 'UTC'))
) ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(window_start)
ORDER BY (tenant_id, type, window_start)
SETTINGS non_replicated_deduplication_window = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS agg_1m_mv TO agg_1m_mv_target AS
SELECT tenant_id, type, toStartOfMinute(occurred_at) AS window_start,
       countState() AS cnt,
       countIfState(has_value = 1) AS value_cnt,
       sumIfState(value, has_value = 1) AS sum_value,
       minIfState(value, has_value = 1) AS min_value,
       maxIfState(value, has_value = 1) AS max_value,
       maxState(received_at) AS max_received_at
FROM events_raw
GROUP BY tenant_id, type, window_start;

CREATE TABLE IF NOT EXISTS agg_1h_mv_target (
  tenant_id       LowCardinality(String),
  type            LowCardinality(String),
  window_start    DateTime('UTC'),
  cnt             AggregateFunction(count),
  value_cnt       AggregateFunction(countIf, UInt8),
  sum_value       AggregateFunction(sumIf, Float64, UInt8),
  min_value       AggregateFunction(minIf, Float64, UInt8),
  max_value       AggregateFunction(maxIf, Float64, UInt8),
  max_received_at AggregateFunction(max, DateTime64(3, 'UTC'))
) ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(window_start)
ORDER BY (tenant_id, type, window_start)
SETTINGS non_replicated_deduplication_window = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS agg_1h_mv TO agg_1h_mv_target AS
SELECT tenant_id, type, toStartOfHour(occurred_at) AS window_start,
       countState() AS cnt,
       countIfState(has_value = 1) AS value_cnt,
       sumIfState(value, has_value = 1) AS sum_value,
       minIfState(value, has_value = 1) AS min_value,
       maxIfState(value, has_value = 1) AS max_value,
       maxState(received_at) AS max_received_at
FROM events_raw
GROUP BY tenant_id, type, window_start;
