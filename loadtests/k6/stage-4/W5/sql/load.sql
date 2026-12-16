-- Fill one W5 table: {n} rows, {tenants} tenants (tenant_0 .., uniform; default 1: the biggest tenant's data), {card} types (type_0 .. type_<card-1>,
-- uniform), occurred_at uniform over the 7 days [2026-11-21, 2026-11-28) UTC. Every value is a hash of the row number
-- (a different seed per column), not rand(): every variant and every repeat gets exactly the same rows, so the
-- variants differ only in how they store and sort them.
-- Params: table, n, card, tenants.
INSERT INTO {table:Identifier} (tenant_id, event_id, type, occurred_at, value, payload)
SELECT
  concat('tenant_', toString(cityHash64(number, 1) % {tenants:UInt32})) AS tenant_id,
  generateUUIDv4(number) AS event_id,
  concat('type_', toString(cityHash64(number, 2) % {card:UInt64})) AS type,
  toDateTime64('2026-11-21 00:00:00', 3, 'UTC') + toIntervalMillisecond(cityHash64(number, 3) % 604800000) AS occurred_at,
  (cityHash64(number, 4) % 100000) / 100 AS value,
  concat('{"i":', toString(number), '}') AS payload
FROM numbers({n:UInt64})
SETTINGS max_insert_block_size = 1000000, min_insert_block_size_rows = 1000000, max_partitions_per_insert_block = 100
