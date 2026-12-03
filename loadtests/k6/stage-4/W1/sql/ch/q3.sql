-- Q3 wide time-range aggregate: per day over 30 days, count and average value of a tenant. Reads three columns
-- (occurred_at, value, has_value) of the tenant's rows in all 30 partitions. Params: tenant, from, to.
SELECT toStartOfDay(occurred_at) AS day, count() AS n, avgIf(value, has_value) AS avg_value
FROM events_raw
WHERE tenant_id = {tenant:String} AND occurred_at >= {from:DateTime64(3)} AND occurred_at < {to:DateTime64(3)}
GROUP BY day
ORDER BY day
SETTINGS use_query_cache = 0
