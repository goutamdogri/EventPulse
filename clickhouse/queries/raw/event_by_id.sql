-- RAW, one event by id inside a tenant (S4-F8, GET /v1/events/:event_id). FINAL: a copy not merged yet is one event.
-- tenant_id first (the sorting key prunes on it); the bloom filter idx_event_id (0005_query_api.sql) skips the
-- granules that cannot hold the id. Another tenant's id simply finds nothing (a 404, never a 403).
-- use_skip_indexes_if_final (+ exact_mode = 0): ClickHouse ignores skip indexes under FINAL by default, and its exact
-- mode widens the kept granules back to whole primary-key ranges, because a skipped granule could hold another
-- version of a row. Not here: the sorting key ENDS in event_id, so every row FINAL must collapse with this event has
-- this event_id and passes the bloom filter itself. Measured at 100M rows (17M in the tenant): 1.1 s and 16.6M rows
-- read without, 16 ms and 74k rows with (docs/generated/query-bench.json).
-- Params: tenant String, event_id UUID.
SELECT event_id, type, occurred_at, received_at, schema_version, value, has_value, source, payload
FROM events_raw FINAL
WHERE tenant_id = {tenant:String} AND event_id = {event_id:UUID}
LIMIT 1
SETTINGS use_skip_indexes_if_final = 1, use_skip_indexes_if_final_exact_mode = 0
