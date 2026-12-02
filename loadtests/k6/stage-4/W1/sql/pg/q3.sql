-- Q3 wide time-range aggregate: per day over 30 days, count and average value of a tenant. The Stage 1-3 schema has
-- no value column: the value lives in payload jsonb, so every row's payload is read and parsed. The tenant holds
-- about 10 % of all rows, spread over every page: expect a parallel sequential scan of the whole table.
-- payload->>'value' is NULL when the event has no value; avg() skips NULLs (same as avgIf(value, has_value)).
-- Params: $1 tenant, $2 from, $3 to.
SELECT date_trunc('day', occurred_at) AS day, count(*) AS n, avg((payload->>'value')::float8) AS avg_value
FROM events
WHERE tenant_id = $1 AND occurred_at >= $2 AND occurred_at < $3
GROUP BY 1
ORDER BY 1
