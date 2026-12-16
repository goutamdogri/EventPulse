-- Q1 one tenant's count per minute over the newest hour (the dashboard's main query, W1 Q1). The sort key
-- (tenant_id, type, occurred_at, ...) prunes by occurred_at only INSIDE each type: with few types that skips most
-- granules, with millions of types each type has a handful of rows and nearly every granule of the tenant is read.
-- The hourkey variant puts toStartOfHour(occurred_at) before type, so the hour prunes whatever the cardinality.
-- Params: table, tenant, from, to.
SELECT toStartOfMinute(occurred_at) AS minute, count() AS n
FROM {table:Identifier}
WHERE tenant_id = {tenant:String} AND occurred_at >= {from:DateTime64(3)} AND occurred_at < {to:DateTime64(3)}
GROUP BY minute
ORDER BY minute
SETTINGS use_query_cache = 0
