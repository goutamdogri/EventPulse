-- Q3 a wide range: one tenant, all 30 days, count per day. Hour partitions mean about 720 partitions and at least as
-- many parts to open, each with its own primary index lookup. Params: table, tenant.
SELECT toDate(occurred_at) AS day, count() AS n
FROM {table:Identifier}
WHERE tenant_id = {tenant:String}
GROUP BY day ORDER BY day
SETTINGS use_query_cache = 0
