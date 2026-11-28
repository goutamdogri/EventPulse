-- SQL REFERENCE for top types: events per type of a tenant with occurred_at in [from, to), from events_raw FINAL.
-- Params: tenant String, from / to DateTime64(3), limit UInt32.
SELECT type, count() AS cnt
FROM events_raw FINAL
WHERE tenant_id = {tenant:String} AND occurred_at >= {from:DateTime64(3)} AND occurred_at < {to:DateTime64(3)}
GROUP BY type
ORDER BY cnt DESC, type
LIMIT {limit:UInt32}
