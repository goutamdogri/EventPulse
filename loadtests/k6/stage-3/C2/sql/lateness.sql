-- C2 lateness per late class for ONE variant of ONE repeat, from the stored rows. Run by run.sh after verdict.sql:
--   psql -X -q -tA -F '<tab>' -v ON_ERROR_STOP=1 -v tenant=c2-t1 -v lo=<uuid> -v hi=<uuid> -f lateness.sql
-- One line per class (on_time, 1m, 1h, 24h):
--   class  n  lateness p50/p99/max (s)  pipeline delay p50/p99 (s)
-- lateness       = received_at - occurred_at  (what the API saw; the same thing ep_event_lateness_seconds measures)
-- pipeline delay = stored_at - received_at    (API -> Kafka -> sink commit; ep_event_freshness_seconds measures it too)
-- The class comes from the event index (same rule as script.js), so the Prometheus histograms, which have no class
-- label, can be split here.

WITH s AS (
  SELECT ('x' || right(event_id::text, 12))::bit(48)::bigint AS i,
         extract(epoch FROM received_at - occurred_at)::float8 AS late_s,
         extract(epoch FROM stored_at - received_at)::float8 AS pipe_s
  FROM events
  WHERE tenant_id = :'tenant' AND event_id BETWEEN :'lo' AND :'hi'
)
SELECT CASE WHEN i % 10 <> 0 THEN 'on_time' ELSE (ARRAY['1m', '1h', '24h'])[((i / 10) % 3) + 1] END AS class,
       count(*),
       round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY late_s)::numeric, 3),
       round(percentile_cont(0.99) WITHIN GROUP (ORDER BY late_s)::numeric, 3),
       round(max(late_s)::numeric, 3),
       round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY pipe_s)::numeric, 3),
       round(percentile_cont(0.99) WITHIN GROUP (ORDER BY pipe_s)::numeric, 3)
FROM s
GROUP BY 1
ORDER BY min(i % 10) DESC, 1;   -- on_time first
