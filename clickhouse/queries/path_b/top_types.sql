-- PATH B, top types (S4-F6): events per type of a tenant in the 1m windows starting in [from, to), from agg_1m FINAL
-- (highest version per window and partition), summed over windows and partitions.
-- Params: tenant String, from / to DateTime64(3), limit UInt32.
SELECT type, sum(cnt) AS cnt
FROM agg_1m FINAL
WHERE tenant_id = {tenant:String} AND window_start >= {from:DateTime64(3)} AND window_start < {to:DateTime64(3)}
GROUP BY type
ORDER BY cnt DESC, type
LIMIT {limit:UInt32}
