-- RAW, a page of a tenant's events in [from, to), ordered by (occurred_at, event_id) (S4-F8, GET /v1/events).
-- KEYSET pagination: the page starts strictly after (after_ts, after_id), the last row of the previous page (first
-- page: (from, the nil UUID), which every row at `from` is after). No OFFSET: page N costs what page 1 costs.
-- FINAL: copies not merged yet appear once. limit is the page size + 1 (the API checks whether there is more).
-- Params: tenant String, from / to DateTime64(3), types Array(String) (empty = all), after_ts DateTime64(3),
-- after_id UUID, limit UInt32.
SELECT event_id, type, occurred_at, received_at, schema_version, value, has_value, source, payload
FROM events_raw FINAL
WHERE tenant_id = {tenant:String}
  AND occurred_at >= {from:DateTime64(3)} AND occurred_at < {to:DateTime64(3)}
  AND (empty({types:Array(String)}) OR has({types:Array(String)}, type))
  AND (occurred_at, event_id) > ({after_ts:DateTime64(3)}, {after_id:UUID})
ORDER BY occurred_at, event_id
LIMIT {limit:UInt32}
