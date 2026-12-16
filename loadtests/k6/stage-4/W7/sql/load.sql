-- Fill one W7 table with {n} rows shaped like clickhouse/generator/generate.sql: 1,000 tenants (bench_0 .. bench_999)
-- skewed by pow(x, 3) so bench_0 is the heaviest (~10 %), 21 types skewed by pow(x, 2), occurred_at uniform over the
-- 30 days [2026-10-29, 2026-11-28) UTC. Every value is a hash of the row number (a different seed per column), so
-- every variant and every repeat holds exactly the same rows. Params: table, n.
INSERT INTO {table:Identifier} (tenant_id, event_id, type, occurred_at, value, payload)
SELECT
  concat('bench_', toString(toUInt32(pow((cityHash64(number, 1) % 1000000) / 1000000, 3) * 1000))) AS tenant_id,
  generateUUIDv4(number) AS event_id,
  concat('type_', toString(toUInt32(pow((cityHash64(number, 2) % 1000000) / 1000000, 2) * 21))) AS type,
  toDateTime64('2026-10-29 00:00:00', 3, 'UTC') + toIntervalMillisecond(cityHash64(number, 3) % 2592000000) AS occurred_at,
  (cityHash64(number, 4) % 100000) / 100 AS value,
  concat('{"i":', toString(number), '}') AS payload
FROM numbers({n:UInt64})
SETTINGS max_insert_block_size = 2000000, min_insert_block_size_rows = 2000000, max_partitions_per_insert_block = 100
