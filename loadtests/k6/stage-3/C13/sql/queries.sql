-- C13 time-based queries over the rows of ONE variant of ONE repeat, the way a dashboard or an analytics table would
-- ask them. Run by run.sh after classes.sql:
--   psql -X -q -tA -F '<tab>' -v ON_ERROR_STOP=1 -v tenant=c13-t1 -v lo=<uuid> -v hi=<uuid> -v ttl_days=90 -f queries.sql
-- One line, tab-separated:
--   rows             stored rows of this RUN_ID
--   min_occ, max_occ min / max(occurred_at) (UTC, to the second): "first seen" and "last seen" of the tenant
--   span_days        max - min in days: how wide a chart "from first to last event" would be
--   hour_recv        rows with received_at in the last hour (all of them: every row arrived during the pass)
--   hour_occ_naive   rows with occurred_at >= now() - 1 h and NO upper bound (the usual "last hour" filter)
--   hour_occ_capped  rows with occurred_at in [now() - 1 h, now()]   (the same filter with an upper bound)
--   future_now       rows with occurred_at > now() when the query runs ("events from the future")
--   days_occ         distinct days of occurred_at  = daily partitions this run would touch
--   months_occ       distinct months of occurred_at = ClickHouse parts for PARTITION BY toYYYYMM(occurred_at)
--   months_recv      distinct months of received_at = the same, if the table were partitioned by received_at
--   ttl_dropped      rows with occurred_at < now() - ttl_days: a "TTL occurred_at + INTERVAL ttl_days DAY" table
--                    deletes them at its next merge, right after they were written
-- now() is the query time (a few seconds after the last event was stored). All times are compared in UTC.

SELECT count(*) AS rows,
       coalesce(to_char(min(occurred_at) AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'), 'NA') AS min_occ,
       coalesce(to_char(max(occurred_at) AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'), 'NA') AS max_occ,
       coalesce(round((extract(epoch FROM max(occurred_at) - min(occurred_at)) / 86400)::numeric, 1)::text, 'NA') AS span_days,
       count(*) FILTER (WHERE received_at >= now() - interval '1 hour') AS hour_recv,
       count(*) FILTER (WHERE occurred_at >= now() - interval '1 hour') AS hour_occ_naive,
       count(*) FILTER (WHERE occurred_at >= now() - interval '1 hour' AND occurred_at <= now()) AS hour_occ_capped,
       count(*) FILTER (WHERE occurred_at > now()) AS future_now,
       count(DISTINCT date_trunc('day', occurred_at AT TIME ZONE 'UTC')) AS days_occ,
       count(DISTINCT date_trunc('month', occurred_at AT TIME ZONE 'UTC')) AS months_occ,
       count(DISTINCT date_trunc('month', received_at AT TIME ZONE 'UTC')) AS months_recv,
       count(*) FILTER (WHERE occurred_at < now() - make_interval(days => :ttl_days)) AS ttl_dropped
FROM events
WHERE tenant_id = :'tenant' AND event_id BETWEEN :'lo' AND :'hi';
