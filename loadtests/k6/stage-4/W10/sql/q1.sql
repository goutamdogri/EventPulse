-- Q1 the dashboard query: one tenant, the newest hour, count per minute. Hour partitions open one partition, day and
-- month one partition each too, but month's holds 30 times more data for the primary index to search. Params: table,
-- tenant, from, to.
SELECT toStartOfMinute(occurred_at) AS minute, count() AS n
FROM {table:Identifier}
WHERE tenant_id = {tenant:String} AND occurred_at >= {from:DateTime64(3)} AND occurred_at < {to:DateTime64(3)}
GROUP BY minute ORDER BY minute
SETTINGS use_query_cache = 0
