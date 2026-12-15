-- C2 verdict for ONE variant of ONE repeat (one RUN_ID). Run by run.sh after the group's lag is 0:
--   psql -X -q -tA -F '<tab>' -v ON_ERROR_STOP=1 -v tenant=c2-t1 -v lo=<uuid> -v hi=<uuid> \
--        -v base=<BASE_MS> -v w=<WINDOW_MS> -v n=<N_EVENTS> -v keys=<KEYS> -f verdict.sql
-- Prints ONE tab-separated line (the columns are listed at the final SELECT).
--
-- Part 1 rebuilds the expected dataset D with the same formulas as script.js and compares it with the stored rows,
-- row by row (FULL JOIN on the event index). If every row matches, then every query that only reads the stored columns
-- (occurred_at, payload, event_id) gives the same answer whatever the arrival order, because its input is identical.
-- Part 2 runs three "naive" queries that also read received_at, i.e. arrival order. Their answers are compared with
-- the event-time answer, and the number of wrong answers is printed.

WITH s AS (                                   -- stored rows of this run
  SELECT ('x' || right(event_id::text, 12))::bit(48)::bigint AS i,   -- event index back from the last uuid block
         floor(extract(epoch FROM occurred_at) * 1000)::bigint AS occ_ms,  -- extract() is numeric since PG 14: exact ms
         occurred_at, received_at, stored_at, payload,
         (payload ->> 'key')::int AS key
  FROM events
  WHERE tenant_id = :'tenant' AND event_id BETWEEN :'lo' AND :'hi'
),
e AS (                                        -- expected rows (same formulas as script.js)
  SELECT i,
         :base::bigint - :w + (i * :w) / :n
           - CASE WHEN i % 10 = 0 THEN (ARRAY[60000, 3600000, 86400000])[((i / 10) % 3) + 1] ELSE 0 END AS occ_ms,
         jsonb_build_object('n', i, 'key', i % :keys, 'v', (i * 7919) % 10007) AS payload
  FROM generate_series(0::bigint, :n - 1) AS i  -- bigint: i * w goes past 2^31 (100,000 x 100,000)
),
j AS (
  SELECT e.i AS ei, s.i AS si, e.occ_ms AS e_occ, s.occ_ms AS s_occ, e.payload AS e_pl, s.payload AS s_pl
  FROM e FULL JOIN s ON s.i = e.i
),
eq AS (
  SELECT count(si)                                                   AS rows_stored,
         count(*) FILTER (WHERE si IS NULL)                          AS missing,
         count(*) FILTER (WHERE ei IS NULL)                          AS extra,
         count(*) FILTER (WHERE si IS NOT NULL AND ei IS NOT NULL AND s_occ <> e_occ)  AS bad_occurred_at,
         count(*) FILTER (WHERE si IS NOT NULL AND ei IS NOT NULL AND s_pl <> e_pl)    AS bad_payload
  FROM j
),
-- A fingerprint of the stored dataset that does not depend on RUN_ID or BASE_MS (index, occurred_at relative to
-- BASE_MS, payload). Equal fingerprints across variants and repeats = byte-for-byte the same stored data.
fp AS (
  SELECT left(md5(string_agg(i || ':' || (occ_ms - :base::bigint) || ':' || payload::text, ',' ORDER BY i)), 12) AS fp_stored
  FROM s
),
fpe AS (
  SELECT left(md5(string_agg(i || ':' || (occ_ms - :base::bigint) || ':' || payload::text, ',' ORDER BY i)), 12) AS fp_expected
  FROM e
),
-- Naive query 1: a per-minute count bucketed by received_at (processing time) instead of occurred_at.
-- Every event whose two minutes differ is counted in the wrong bucket.
q1 AS (
  SELECT count(*) FILTER (WHERE date_trunc('minute', received_at) <> date_trunc('minute', occurred_at)) AS misbucketed
  FROM s
),
-- Naive query 2: a streaming job with a watermark = the newest occurred_at seen so far (in arrival order), that
-- drops an event when its occurred_at is more than A behind the watermark (A = allowed lateness).
-- "Seen so far" = arrived at least 1 ms earlier (rows with the same received_at do not see each other).
wm AS (
  SELECT occurred_at,
         max(occurred_at) OVER (ORDER BY received_at RANGE BETWEEN UNBOUNDED PRECEDING AND '1 millisecond' PRECEDING) AS mark
  FROM s
),
q2 AS (
  SELECT count(*) FILTER (WHERE occurred_at < mark)                        AS wm_drop_0s,
         count(*) FILTER (WHERE occurred_at < mark - interval '1 second')  AS wm_drop_1s,
         count(*) FILTER (WHERE occurred_at < mark - interval '1 minute')  AS wm_drop_1m,
         count(*) FILTER (WHERE occurred_at < mark - interval '1 hour')    AS wm_drop_1h
  FROM wm
),
-- Naive query 3: "current value per key" = the last event that ARRIVED (last write wins), compared with the right
-- answer = the event with the newest occurred_at. Counted: keys where the two pick different events.
-- Ties in received_at (same ms) are broken by stored_at, then by index, the way an "ORDER BY received_at" would
-- break them somewhat arbitrarily too.
la AS (SELECT DISTINCT ON (key) key, i FROM s ORDER BY key, received_at DESC, stored_at DESC, i DESC),
le AS (SELECT DISTINCT ON (key) key, i FROM s ORDER BY key, occurred_at DESC, i DESC),
q3 AS (
  SELECT count(*) FILTER (WHERE la.i <> le.i) AS keys_wrong, count(*) AS keys_total
  FROM la JOIN le USING (key)
)
-- columns: rows missing extra bad_occurred_at bad_payload equal fp misbucketed wm_drop_0s wm_drop_1s wm_drop_1m
--          wm_drop_1h keys_wrong keys_total
SELECT eq.rows_stored, eq.missing, eq.extra, eq.bad_occurred_at, eq.bad_payload,
       CASE WHEN fp.fp_stored = fpe.fp_expected AND eq.missing = 0 AND eq.extra = 0 THEN 'yes' ELSE 'no' END,
       coalesce(fp.fp_stored, 'none'),
       q1.misbucketed, q2.wm_drop_0s, q2.wm_drop_1s, q2.wm_drop_1m, q2.wm_drop_1h, q3.keys_wrong, q3.keys_total
FROM eq, fp, fpe, q1, q2, q3;
