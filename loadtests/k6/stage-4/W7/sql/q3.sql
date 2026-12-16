-- Q3 a filter on the SECOND key column only: one type across all tenants over the newest day. The index can still
-- skip some granules (generic exclusion search over tenant_id), but far fewer than with tenant pinned. Params: table,
-- type, from, to.
SELECT tenant_id, count() AS n
FROM {table:Identifier}
WHERE type = {type:String} AND occurred_at >= {from:DateTime64(3)} AND occurred_at < {to:DateTime64(3)}
GROUP BY tenant_id ORDER BY n DESC, tenant_id LIMIT 10
SETTINGS use_query_cache = 0
