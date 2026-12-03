-- Q1 per-tenant count per minute over the last hour. The sorting key is (tenant_id, type, occurred_at, event_id):
-- tenant_id prunes to the tenant's granules, the day partition prunes by date, and occurred_at prunes inside each
-- type. Params: tenant, from, to.
SELECT toStartOfMinute(occurred_at) AS minute, count() AS n
FROM events_raw
WHERE tenant_id = {tenant:String} AND occurred_at >= {from:DateTime64(3)} AND occurred_at < {to:DateTime64(3)}
GROUP BY minute
ORDER BY minute
SETTINGS use_query_cache = 0
