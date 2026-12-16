-- Q1 the dashboard query: ONE tenant's count per minute over the newest hour. Uses the leading key column
-- (tenant_id), then occurred_at inside each type. The good case for the current key. Params: table, tenant, from, to.
SELECT toStartOfMinute(occurred_at) AS minute, count() AS n
FROM {table:Identifier}
WHERE tenant_id = {tenant:String} AND occurred_at >= {from:DateTime64(3)} AND occurred_at < {to:DateTime64(3)}
GROUP BY minute ORDER BY minute
SETTINGS use_query_cache = 0
