-- Q2 top event types of a tenant over one day. Reads two narrow columns (type, occurred_at) of the tenant's rows in
-- one day partition. Params: tenant, from, to.
SELECT type, count() AS n
FROM events_raw
WHERE tenant_id = {tenant:String} AND occurred_at >= {from:DateTime64(3)} AND occurred_at < {to:DateTime64(3)}
GROUP BY type
ORDER BY n DESC, type
LIMIT 10
SETTINGS use_query_cache = 0
