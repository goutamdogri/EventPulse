-- Q2 the bad case: count per minute over the newest hour for ALL tenants (an operator / global view). No tenant filter,
-- so with (tenant_id, type, occurred_at) the primary index cannot narrow inside the day partition: the whole day is
-- read for one hour. Params: table, from, to.
SELECT toStartOfMinute(occurred_at) AS minute, count() AS n
FROM {table:Identifier}
WHERE occurred_at >= {from:DateTime64(3)} AND occurred_at < {to:DateTime64(3)}
GROUP BY minute ORDER BY minute
SETTINGS use_query_cache = 0
