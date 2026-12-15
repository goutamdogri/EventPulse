-- C9 audit of ONE trial (one RUN_ID). Run by run.sh after the main and the retry-tier groups have no lag:
--   psql -X -q -tA -F '<tab>' -v ON_ERROR_STOP=1 -v tenant=<t> -v lo=<uuid> -v hi=<uuid> -v n=<N_EVENTS> -v every=<MARK_EVERY> -f audit.sql
-- Prints ONE tab-separated line:
--   rows  healthy_rows  marked_rows  stored_twice  missing_healthy  missing_marked  extra  healthy_p50_s  healthy_p99_s  healthy_max_s
--
-- The trial sent events i = 0 .. n-1 (event_id = <RUN_ID>-0000-4000-8000-<i in 12 hex digits>). Event i is "marked"
-- when every > 0 and i % every = every - 1 (script.js), all others are healthy.
--   stored_twice     rows - distinct payload.n (the same event stored under two ids). Must be 0.
--   missing_healthy  healthy i with no row. A healthy event that is missing was lost or sits in the DLQ by mistake.
--   missing_marked   marked i with no row: the events the classification sent to the DLQ (or still in flight).
--   extra            rows of this RUN_ID with an index outside 0 .. n-1. Must be 0.
--   healthy_*        stored_at - received_at of the healthy rows (API receive -> row committed): the effect of the
--                    marked events (or of the outage) on the traffic that had nothing wrong with it.
WITH s AS (
  SELECT ('x' || right(event_id::text, 12))::bit(48)::bigint AS i,   -- event index back from the last uuid block
         (payload ->> 'n')::bigint AS n,
         extract(epoch FROM stored_at - received_at) AS pipe_s
  FROM events
  WHERE tenant_id = :'tenant' AND event_id BETWEEN :'lo' AND :'hi'
),
k AS (SELECT s.*, (:every > 0 AND s.i % :every = :every - 1) AS marked FROM s),
e AS (SELECT i, (:every > 0 AND i % :every = :every - 1) AS marked FROM generate_series(0::bigint, :n - 1) AS i)
SELECT (SELECT count(*) FROM k)                                                         AS rows,
       (SELECT count(*) FROM k WHERE NOT marked)                                        AS healthy_rows,
       (SELECT count(*) FROM k WHERE marked)                                            AS marked_rows,
       (SELECT count(*) - count(DISTINCT n) FROM k)                                     AS stored_twice,
       (SELECT count(*) FROM e WHERE NOT e.marked AND NOT EXISTS (SELECT 1 FROM k WHERE k.i = e.i)) AS missing_healthy,
       (SELECT count(*) FROM e WHERE e.marked AND NOT EXISTS (SELECT 1 FROM k WHERE k.i = e.i))     AS missing_marked,
       (SELECT count(*) FROM k WHERE k.i < 0 OR k.i >= :n)                              AS extra,
       (SELECT coalesce(round(percentile_cont(0.5) WITHIN GROUP (ORDER BY pipe_s)::numeric, 3), 0) FROM k WHERE NOT marked) AS healthy_p50_s,
       (SELECT coalesce(round(percentile_cont(0.99) WITHIN GROUP (ORDER BY pipe_s)::numeric, 3), 0) FROM k WHERE NOT marked) AS healthy_p99_s,
       (SELECT coalesce(round(max(pipe_s)::numeric, 3), 0) FROM k WHERE NOT marked)     AS healthy_max_s;
