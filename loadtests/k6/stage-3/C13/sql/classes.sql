-- C13 per skew class, for ONE variant of ONE repeat, from the stored rows. Run by run.sh after the lag is 0:
--   psql -X -q -tA -F '<tab>' -v ON_ERROR_STOP=1 -v tenant=c13-t1 -v lo=<uuid> -v hi=<uuid> -v n=60000 -v bounded=1 \
--        -f classes.sql
-- One line per class (all 13 appear, also a class with 0 stored rows):
--   class  expected  stored  ok  bad_occurred_at  lateness_min_s  lateness_max_s  month_min  month_max
-- expected        rows the policy should let through: N/100 for a skew class (0 if the bounded API rejects it),
--                 88 x N/100 for on_time. Same class table as script.js (c = i % 100).
-- ok              yes when stored = expected
-- bad_occurred_at stored occurred_at differs from payload.sent (the exact string the client sent). Must be 0: the
--                 pipeline stores the client value, it never corrects it.
-- lateness        received_at - occurred_at in seconds (negative = the client clock is ahead of the server)
-- month           to_char(occurred_at, 'YYYYMM'): the monthly partition a ClickHouse table with
--                 PARTITION BY toYYYYMM(occurred_at) would put the row in.

WITH cls(c, name, rejected_when_bounded) AS (
  VALUES (0, 'epoch0', true), (1, 'y2000', true), (2, 'past_2y', true), (3, 'past_366d', true),
         (4, 'past_364d', false), (5, 'past_1d', false), (6, 'fut_30s', false), (7, 'fut_290s', false),
         (8, 'fut_310s', true), (9, 'fut_1d', true), (10, 'fut_1y', true), (11, 'y2099', true),
         (12, 'on_time', false)
),
s AS (
  -- The index i is the last 12 hex digits of event_id (script.js puts it there); class = i % 100, 12+ = on_time.
  SELECT least((('x' || right(event_id::text, 12))::bit(48)::bigint % 100)::int, 12) AS c,
         occurred_at, received_at, payload
  FROM events
  WHERE tenant_id = :'tenant' AND event_id BETWEEN :'lo' AND :'hi'
),
agg AS (
  SELECT c, count(*) AS stored,
         count(*) FILTER (WHERE occurred_at <> (payload->>'sent')::timestamptz) AS bad_occ,
         round(min(extract(epoch FROM received_at - occurred_at))::numeric, 1) AS late_min,
         round(max(extract(epoch FROM received_at - occurred_at))::numeric, 1) AS late_max,
         to_char(min(occurred_at) AT TIME ZONE 'UTC', 'YYYYMM') AS month_min,
         to_char(max(occurred_at) AT TIME ZONE 'UTC', 'YYYYMM') AS month_max
  FROM s GROUP BY c
)
SELECT cls.name,
       CASE WHEN cls.c = 12 THEN 88 * :n / 100
            WHEN :bounded = 1 AND cls.rejected_when_bounded THEN 0
            ELSE :n / 100 END AS expected,
       coalesce(agg.stored, 0) AS stored,
       CASE WHEN coalesce(agg.stored, 0) = CASE WHEN cls.c = 12 THEN 88 * :n / 100
                                                WHEN :bounded = 1 AND cls.rejected_when_bounded THEN 0
                                                ELSE :n / 100 END THEN 'yes' ELSE 'no' END AS ok,
       coalesce(agg.bad_occ, 0) AS bad_occurred_at,
       coalesce(agg.late_min::text, 'NA'), coalesce(agg.late_max::text, 'NA'),
       coalesce(agg.month_min, 'NA'), coalesce(agg.month_max, 'NA')
FROM cls LEFT JOIN agg USING (c)
ORDER BY cls.c;
