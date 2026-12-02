-- Q4 point lookup of one event: the query API's own SQL (clickhouse/queries/raw/event_by_id.sql, S4-F8), copied so
-- W1 stays stable if that file changes. tenant_id prunes by the sorting key, the bloom filter idx_event_id skips the
-- granules that cannot hold the id, FINAL collapses a copy not merged yet. Params: tenant, event_id.
SELECT event_id, type, occurred_at, received_at, schema_version, value, has_value, source, payload
FROM events_raw FINAL
WHERE tenant_id = {tenant:String} AND event_id = {event_id:UUID}
LIMIT 1
SETTINGS use_skip_indexes_if_final = 1, use_skip_indexes_if_final_exact_mode = 0, use_query_cache = 0
