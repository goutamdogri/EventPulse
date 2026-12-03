-- Stage 4 (S4-F8, 8.3): N synthetic events for the dashboard query benchmark (make ch-generate N=100000000), into the
-- bench database (eventpulse_bench, migrated like the others), never the dev or test one.
--   tenants   1,000 (bench_0 .. bench_999), skewed: pow(rand, 3) puts most events on the first tenants (bench_0 is
--             the heaviest: the worst case a dashboard sees)
--   types     21 per tenant (type_0 .. type_20), skewed the same way (pow(rand, 2))
--   time      occurred_at uniform over the 30 days [2026-10-29, 2026-11-28), received_at 0-5 s later
--   value     85 % numeric (0-1000, 2 decimals), else absent (has_value = 0)
-- The Path A views fill themselves during this insert. Path B is loaded day by day by tools/ch-bench (path_b_day.sql).
-- Every random call has its own argument (randCanonical(1), (2), (3)): ClickHouse merges identical expressions, so
-- three plain randCanonical() calls are ONE random number per row, and tenant, type and value would all be derived
-- from it (found by W1: every tenant had a single type, and bench_0's values were all below 100). The argument is
-- ignored except to keep the calls apart.
-- Params: n UInt64.
INSERT INTO events_raw (tenant_id, event_id, type, occurred_at, received_at, schema_version, value, has_value, source, payload, kafka_partition, kafka_offset)
SELECT
  concat('bench_', toString(toUInt32(pow(randCanonical(1), 3) * 1000))) AS tenant_id,
  generateUUIDv4(number) AS event_id,
  concat('type_', toString(toUInt32(pow(randCanonical(2), 2) * 21))) AS type,
  toDateTime64('2026-10-29 00:00:00', 3, 'UTC') + toIntervalMillisecond(rand64() % 2592000000) AS occurred_at,
  occurred_at + toIntervalMillisecond(rand() % 5000) AS received_at,
  1 AS schema_version,
  if(rand(1) % 100 < 85, round(randCanonical(3) * 1000, 2), 0) AS value,
  value != 0 AS has_value,
  NULL AS source,
  if(has_value, concat('{"value":', toString(value), ',"i":', toString(number), '}'), concat('{"i":', toString(number), '}')) AS payload,
  toUInt16(number % 6) AS kafka_partition,
  number AS kafka_offset
FROM numbers({n:UInt64})
SETTINGS max_insert_block_size = 2000000, min_insert_block_size_rows = 2000000, max_partitions_per_insert_block = 100
