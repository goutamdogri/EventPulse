-- PATH B, how settled a tenant's numbers are (S4-F8, the `watermark_ms` of /v1/aggregates): the newest watermark each
-- source partition stamped on this tenant's rows, then the MINIMUM over partitions (a window is complete only when
-- every partition has passed it). path_b: no version collapse needed: max(watermark_ms) over all versions IS the
-- newest one (versions only add information here; nothing is summed).
-- Params: table Identifier, tenant String.
SELECT min(wm) AS watermark_ms, count() AS partitions
FROM
(
  SELECT src_partition, max(watermark_ms) AS wm
  FROM {table:Identifier}
  WHERE tenant_id = {tenant:String}
  GROUP BY src_partition
)
