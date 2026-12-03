-- Q2 top event types of a tenant over one day. Same index as Q1, but 24x more rows: every one of them is a heap
-- fetch, because `type` is not in the index. Params: $1 tenant, $2 from, $3 to.
SELECT type, count(*) AS n
FROM events
WHERE tenant_id = $1 AND occurred_at >= $2 AND occurred_at < $3
GROUP BY type
ORDER BY n DESC, type
LIMIT 10
