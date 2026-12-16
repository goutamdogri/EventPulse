-- Q4 how many distinct types one tenant sent in 7 days: uniqExact keeps every distinct value in memory.
-- Params: table, tenant.
SELECT uniqExact(type) AS types
FROM {table:Identifier}
WHERE tenant_id = {tenant:String}
SETTINGS use_query_cache = 0
