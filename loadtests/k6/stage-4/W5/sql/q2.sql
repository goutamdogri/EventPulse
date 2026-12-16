-- Q2 one tenant's top 10 types over the newest day. GROUP BY type keeps one hash-table entry per distinct type:
-- its memory grows with the cardinality. Params: table, tenant, from, to.
SELECT type, count() AS n
FROM {table:Identifier}
WHERE tenant_id = {tenant:String} AND occurred_at >= {from:DateTime64(3)} AND occurred_at < {to:DateTime64(3)}
GROUP BY type
ORDER BY n DESC, type
LIMIT 10
SETTINGS use_query_cache = 0
