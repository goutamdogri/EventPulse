-- Stage 4 (S4-F8, 8.3): Path B rows of ONE day of the generated events, shaped like the agg sink writes them (one row
-- per window and source partition = kafka_partition, final, version 2n + 1), so the processor-source queries can be
-- benchmarked without replaying 100M events through the processor. One day at a time keeps the GROUP BY bounded.
-- Params: table Identifier (agg_1m | agg_1h | agg_5m_s1m), size_s UInt32, slide_s UInt32, day Date.
INSERT INTO {table:Identifier} (tenant_id, type, window_start, src_partition, cnt, value_cnt, sum_value, min_value, max_value, max_received_at, contributions, is_final, kind, version, watermark_ms, processor_id, emitted_at)
SELECT
  tenant_id, type, ws AS window_start, kafka_partition AS src_partition,
  count() AS cnt, countIf(has_value = 1) AS value_cnt, sumIf(value, has_value = 1) AS sum_value,
  if(value_cnt = 0, NULL, minIf(value, has_value = 1)) AS min_value, if(value_cnt = 0, NULL, maxIf(value, has_value = 1)) AS max_value,
  max(received_at) AS max_received_at, count() AS contributions, 1 AS is_final, 'final' AS kind, 2 * count() + 1 AS version,
  NULL AS watermark_ms, 'bench' AS processor_id, now64(3) AS emitted_at
FROM
(
  SELECT tenant_id, type, kafka_partition, value, has_value, received_at,
         arrayJoin(arrayMap(k -> toDateTime(toStartOfInterval(occurred_at, toIntervalSecond({slide_s:UInt32}), 'UTC')) - k * {slide_s:UInt32}, range(intDiv({size_s:UInt32}, {slide_s:UInt32})))) AS ws
  FROM events_raw
  WHERE toDate(occurred_at) = {day:Date}
)
GROUP BY tenant_id, type, ws, kafka_partition
SETTINGS max_bytes_before_external_group_by = 1000000000
