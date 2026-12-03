-- SQL REFERENCE (S4-F7, the oracle of the Stage 4 golden tests): the aggregates of every window, computed directly
-- from events_raw FINAL (duplicates collapsed: each event counted once), whatever arrived late or out of order.
-- Path A and Path B are checked against this, window by window (tools/agg-compare).
--
-- Params: tenant String, types Array(String) (empty = all types), from / to DateTime64(3) (UTC, half-open: windows
-- whose START is in [from, to)), size_s / slide_s UInt32 (window size and slide in seconds; tumbling: equal).
-- Window starts are multiples of slide_s since the epoch, so in UTC 1m / 1h windows start on the minute / hour
-- (the processor's windowStart = ts - ts % size). An event belongs to size_s / slide_s windows (5 for 5m / 1m).
-- Output (same columns for every path): type, window_start, cnt, value_cnt, sum_value, min_value, max_value,
-- max_received_at. sum / min / max only over has_value = 1; min / max are NULL when value_cnt = 0.
SELECT
  type,
  window_start,
  count() AS cnt,
  countIf(has_value = 1) AS value_cnt,
  sumIf(value, has_value = 1) AS sum_value,
  if(value_cnt = 0, NULL, minIf(value, has_value = 1)) AS min_value,
  if(value_cnt = 0, NULL, maxIf(value, has_value = 1)) AS max_value,
  max(received_at) AS max_received_at
FROM
(
  SELECT
    type, value, has_value, received_at,
    arrayJoin(arrayMap(
      k -> toDateTime(toStartOfInterval(occurred_at, toIntervalSecond({slide_s:UInt32})), 'UTC') - k * {slide_s:UInt32},
      range(intDiv({size_s:UInt32}, {slide_s:UInt32}))
    )) AS window_start
  FROM events_raw FINAL
  WHERE tenant_id = {tenant:String}
    AND (empty({types:Array(String)}) OR has({types:Array(String)}, type))
    -- an event of a window starting in [from, to) occurred in [from, to + size)
    AND occurred_at >= {from:DateTime64(3)}
    AND occurred_at < {to:DateTime64(3)} + toIntervalSecond({size_s:UInt32})
)
WHERE window_start >= {from:DateTime64(3)} AND window_start < {to:DateTime64(3)}
GROUP BY type, window_start
ORDER BY type, window_start
