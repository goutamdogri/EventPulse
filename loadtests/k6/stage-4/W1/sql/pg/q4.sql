-- Q4 point lookup of one event, as the Stage 1-3 audit and API did it: the primary key (tenant_id, event_id) B-tree,
-- about 4 levels deep at 300M rows, then one heap page. Params: $1 tenant, $2 event_id.
SELECT event_id, type, occurred_at, received_at, schema_version, payload
FROM events
WHERE tenant_id = $1 AND event_id = $2
