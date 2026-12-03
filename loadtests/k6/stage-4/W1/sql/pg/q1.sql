-- Q1 per-tenant count per minute over the last hour (the "live" dashboard tile).
-- Expected plan: index range scan on events_tenant_time_idx (tenant_id, occurred_at), then the heap pages of
-- those rows (a bitmap heap scan), then a small group-by. Params: $1 tenant, $2 from, $3 to.
SELECT date_trunc('minute', occurred_at) AS minute, count(*) AS n
FROM events
WHERE tenant_id = $1 AND occurred_at >= $2 AND occurred_at < $3
GROUP BY 1
ORDER BY 1
