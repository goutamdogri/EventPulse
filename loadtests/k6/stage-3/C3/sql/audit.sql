-- C3 audit of the EVENTS lane for ONE cell (one RUN_ID). Run by run.sh after the group's lag is 0:
--   psql -X -q -tA -F '<tab>' -v ON_ERROR_STOP=1 -v tenant=c3-t1 -v lo=<uuid> -v hi=<uuid> -v n=<N_EVENTS> -f audit.sql
-- Prints ONE tab-separated line: rows  distinct_n  stored_twice  missing  extra  pipe_p99_s  pipe_max_s
--
-- The cell sent events i = 0 .. n-1 (event_id = <RUN_ID>-0000-4000-8000-<i in 12 hex digits>). The client retried
-- every event until it got a 202, so every one of them must be stored exactly once:
--   stored_twice  rows - distinct payload.n. The primary key (tenant_id, event_id) already makes a second row with
--                 the same event_id impossible, so this checks the same thing from the payload side: the same event
--                 stored under two ids would show up here. Must be 0.
--   missing       i in 0 .. n-1 with no row. This is "lost". Must be 0 (unless the client gave up, see c3_gave_up).
--   extra         rows of this RUN_ID with an index outside 0 .. n-1. Must be 0.
--   pipe_*        stored_at - received_at (API receive -> row committed). The crash shows up as a tail here: the events
--                 that waited in Kafka while their partition had no consumer.
WITH s AS (
  SELECT ('x' || right(event_id::text, 12))::bit(48)::bigint AS i,   -- event index back from the last uuid block
         (payload ->> 'n')::bigint AS n,
         extract(epoch FROM stored_at - received_at) AS pipe_s
  FROM events
  WHERE tenant_id = :'tenant' AND event_id BETWEEN :'lo' AND :'hi'
),
e AS (SELECT i FROM generate_series(0::bigint, :n - 1) AS i)
SELECT (SELECT count(*) FROM s)                                              AS rows,
       (SELECT count(DISTINCT n) FROM s)                                     AS distinct_n,
       (SELECT count(*) - count(DISTINCT n) FROM s)                          AS stored_twice,
       (SELECT count(*) FROM e WHERE NOT EXISTS (SELECT 1 FROM s WHERE s.i = e.i)) AS missing,
       (SELECT count(*) FROM s WHERE s.i < 0 OR s.i >= :n)                   AS extra,
       (SELECT coalesce(round(percentile_cont(0.99) WITHIN GROUP (ORDER BY pipe_s)::numeric, 2), 0) FROM s) AS pipe_p99_s,
       (SELECT coalesce(round(max(pipe_s)::numeric, 2), 0) FROM s)          AS pipe_max_s;
