-- PATH A, top types: events per type of a tenant in the 1m windows starting in [from, to) (minute resolution:
-- align from / to to the minute). Params: tenant String, from / to DateTime64(3), limit UInt32.
SELECT type, countMerge(cnt) AS cnt
FROM agg_1m_mv_target
WHERE tenant_id = {tenant:String} AND window_start >= {from:DateTime64(3)} AND window_start < {to:DateTime64(3)}
GROUP BY type
ORDER BY cnt DESC, type
LIMIT {limit:UInt32}
