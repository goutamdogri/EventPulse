-- S1 read workload (WORKLOAD=read, not part of the default run): one primary-key lookup per transaction, like the
-- config lookup of a tenant. No disk write and no WAL flush, so the cost is almost all CPU: parsing, planning,
-- taking a snapshot, one index probe in shared_buffers.
\set id random(1, 10000)
SELECT name, rate_per_s, burst FROM s1_tenants WHERE id = :id;
