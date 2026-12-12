-- PATH B, event types of a tenant (Stage 9, S9-F7: GET /v1/types, the Explore view's type picker): every type with
-- windows starting in [from, to), its event count and its newest window, from the processor's table FINAL (highest
-- version per window and partition). 1m and 5m_s1m read agg_1m (a sliding window would count an event in several
-- windows); 1h reads agg_1h. Params: table Identifier (agg_1m | agg_1h; allow-listed by the caller), tenant String,
-- from / to DateTime64(3), limit UInt32.
SELECT type, sum(cnt) AS cnt, max(window_start) AS last_window_start
FROM {table:Identifier} FINAL
WHERE tenant_id = {tenant:String} AND window_start >= {from:DateTime64(3)} AND window_start < {to:DateTime64(3)}
GROUP BY type
ORDER BY cnt DESC, type
LIMIT {limit:UInt32}
