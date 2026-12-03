-- PATH B, any window spec (S4-F6), argMax form: the same result as path_b/windows.sql without FINAL. The inner query
-- keeps, per (type, window_start, src_partition), the columns of the row with the highest version (argMax(col,
-- version)); the outer query combines the partitions. Cheaper than FINAL on wide ranges; both forms are tested equal.
-- Params and output: as path_b/windows.sql.
SELECT
  type,
  window_start,
  sum(p_cnt) AS cnt,
  sum(p_value_cnt) AS value_cnt,
  sum(p_sum) AS sum_value,
  min(p_min) AS min_value,
  max(p_max) AS max_value,
  max(p_received) AS max_received_at,
  min(p_final) AS is_final,
  count() AS partitions
FROM
(
  SELECT
    type,
    window_start,
    src_partition,
    argMax(cnt, version) AS p_cnt,
    argMax(value_cnt, version) AS p_value_cnt,
    argMax(sum_value, version) AS p_sum,
    argMax(min_value, version) AS p_min,
    argMax(max_value, version) AS p_max,
    argMax(max_received_at, version) AS p_received,
    argMax(is_final, version) AS p_final
  FROM {table:Identifier}
  WHERE tenant_id = {tenant:String}
    AND (empty({types:Array(String)}) OR has({types:Array(String)}, type))
    AND window_start >= {from:DateTime64(3)} AND window_start < {to:DateTime64(3)}
  GROUP BY type, window_start, src_partition
)
GROUP BY type, window_start
HAVING NOT {final_only:Bool} OR is_final = 1
ORDER BY type, window_start
