-- PATH B, any window spec (S4-F6), FINAL form: the processor's per-partition sub-aggregates (agg_1m, agg_1h,
-- agg_5m_s1m; ReplacingMergeTree(version)). FINAL collapses every (tenant, type, window_start, src_partition) to its
-- HIGHEST version at read time, before any background merge; then the partitions are combined (sum of counts and sums,
-- min of mins, max of maxes; NULLs ignored). Reading these tables without FINAL or argMax double counts.
-- Params: table Identifier (agg_1m | agg_1h | agg_5m_s1m; the caller allow-lists it), tenant String,
-- types Array(String) (empty = all), from / to DateTime64(3) (windows whose start is in [from, to)), final_only Bool
-- (only windows every partition has fired).
-- Output: the reference's columns (clickhouse/queries/reference/windows.sql) + is_final (1 when every partition's
-- row has fired) + partitions.
SELECT
  type,
  window_start,
  sum(cnt) AS cnt,
  sum(value_cnt) AS value_cnt,
  sum(sum_value) AS sum_value,
  min(min_value) AS min_value,
  max(max_value) AS max_value,
  max(max_received_at) AS max_received_at,
  min(is_final) AS is_final,
  count() AS partitions
FROM {table:Identifier} FINAL
WHERE tenant_id = {tenant:String}
  AND (empty({types:Array(String)}) OR has({types:Array(String)}, type))
  AND window_start >= {from:DateTime64(3)} AND window_start < {to:DateTime64(3)}
GROUP BY type, window_start
HAVING NOT {final_only:Bool} OR is_final = 1
ORDER BY type, window_start
