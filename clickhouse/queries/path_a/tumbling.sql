-- PATH A, tumbling windows (S4-F7): finish the partial states of a materialized-view target (agg_1m_mv_target or
-- agg_1h_mv_target): a window can have several state rows until the AggregatingMergeTree merges them, so ALWAYS
-- -Merge grouped by the key (never read the state columns as values).
-- Params: table Identifier (agg_1m_mv_target | agg_1h_mv_target; the caller allow-lists it), tenant String,
-- types Array(String) (empty = all), from / to DateTime64(3) (windows whose start is in [from, to)).
-- Output: the reference's columns (clickhouse/queries/reference/windows.sql).
SELECT
  type,
  window_start,
  m_cnt AS cnt,
  m_value_cnt AS value_cnt,
  m_sum AS sum_value,
  if(m_value_cnt = 0, NULL, m_min) AS min_value,
  if(m_value_cnt = 0, NULL, m_max) AS max_value,
  m_received AS max_received_at
FROM
(
  SELECT
    type,
    window_start,
    countMerge(cnt) AS m_cnt,
    countIfMerge(value_cnt) AS m_value_cnt,
    sumIfMerge(sum_value) AS m_sum,
    minIfMerge(min_value) AS m_min,
    maxIfMerge(max_value) AS m_max,
    maxMerge(max_received_at) AS m_received
  FROM {table:Identifier}
  WHERE tenant_id = {tenant:String}
    AND (empty({types:Array(String)}) OR has({types:Array(String)}, type))
    AND window_start >= {from:DateTime64(3)} AND window_start < {to:DateTime64(3)}
  GROUP BY type, window_start
)
ORDER BY type, window_start
