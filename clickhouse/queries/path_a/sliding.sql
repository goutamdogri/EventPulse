-- PATH A, sliding windows (S4-F7): NOT stored. The 5-minute window sliding by 1 minute is merged at query time from
-- the 1m states (agg_1m_mv_target): each 1m row is fanned out to the size_s / 60 windows that contain it (arrayJoin),
-- then the states are -Merged per (type, window start). States merge associatively, so this equals aggregating the
-- events directly. The 5x multiplier is paid at read time, over the small 1m table.
-- Params: tenant String, types Array(String) (empty = all), from / to DateTime64(3) (windows whose start is in
-- [from, to)), size_s UInt32 (a multiple of 60: the slide is the 1m table's granularity).
-- Output: the reference's columns.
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
    s AS window_start,
    countMerge(cnt) AS m_cnt,
    countIfMerge(value_cnt) AS m_value_cnt,
    sumIfMerge(sum_value) AS m_sum,
    minIfMerge(min_value) AS m_min,
    maxIfMerge(max_value) AS m_max,
    maxMerge(max_received_at) AS m_received
  FROM
  (
    SELECT type, cnt, value_cnt, sum_value, min_value, max_value, max_received_at,
           arrayJoin(arrayMap(k -> window_start - k * 60, range(intDiv({size_s:UInt32}, 60)))) AS s
    FROM agg_1m_mv_target
    WHERE tenant_id = {tenant:String}
      AND (empty({types:Array(String)}) OR has({types:Array(String)}, type))
      -- a 1m row of a window starting in [from, to) starts in [from, to + size)
      AND window_start >= {from:DateTime64(3)}
      AND window_start < {to:DateTime64(3)} + toIntervalSecond({size_s:UInt32})
  )
  WHERE s >= {from:DateTime64(3)} AND s < {to:DateTime64(3)}
  GROUP BY type, window_start
)
ORDER BY type, window_start
