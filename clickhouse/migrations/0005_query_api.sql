-- Stage 4 (S4-F8): what the query API (services/query-api, ClickHouse user query_api) needs.
--
-- 1. Defense in depth: a ROW POLICY on every tenant table. query_api sees only rows whose tenant_id equals the
--    setting SQL_tenant_id, which the API sends with EVERY query (the tenant of the API key). The profile's default is
--    '' (users.d): a query without the setting sees nothing. So even an SQL bug that drops `WHERE tenant_id = ...`
--    cannot read another tenant's rows. Other users (the writer, eventpulse_reader) are not covered by any policy and
--    keep reading every row (users_without_row_policies_can_read_rows, on by default).
-- 2. GET /v1/events/:event_id looks an event up by id inside a tenant. The sorting key (tenant_id, type,
--    occurred_at, event_id) only prunes on the tenant, so a bloom filter on event_id skips the granules that cannot
--    hold it.

CREATE ROW POLICY IF NOT EXISTS tenant_scope ON events_raw, agg_1m, agg_1h, agg_5m_s1m, agg_1m_mv_target, agg_1h_mv_target, late_events
  USING tenant_id = getSetting('SQL_tenant_id') TO query_api;

ALTER TABLE events_raw ADD INDEX IF NOT EXISTS idx_event_id event_id TYPE bloom_filter(0.01) GRANULARITY 4;

ALTER TABLE events_raw MATERIALIZE INDEX idx_event_id;
