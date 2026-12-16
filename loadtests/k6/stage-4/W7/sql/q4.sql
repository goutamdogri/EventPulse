-- Q4 one tenant and one type over all 30 days: one contiguous range per day with the current key; the worst case for
-- a time-first key (the tenant and type are pinned only inside each hour). Params: table, tenant, type.
SELECT toDate(occurred_at) AS day, count() AS n, round(avg(value), 3) AS avg_value
FROM {table:Identifier}
WHERE tenant_id = {tenant:String} AND type = {type:String}
GROUP BY day ORDER BY day
SETTINGS use_query_cache = 0
