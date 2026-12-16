-- Q2 an operator query: all tenants, the newest day, count per hour. No tenant filter, so the whole day is read in
-- every variant; hour partitions split it into 24 partitions (more parts to open), month leaves it in one partition
-- where only the min/max of occurred_at per part can skip the other days. Params: table, from, to.
SELECT toStartOfHour(occurred_at) AS hour, count() AS n
FROM {table:Identifier}
WHERE occurred_at >= {from:DateTime64(3)} AND occurred_at < {to:DateTime64(3)}
GROUP BY hour ORDER BY hour
SETTINGS use_query_cache = 0
