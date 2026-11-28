-- Compressed vs uncompressed size per table and per column of events_raw (PRD section 9, W1).
SELECT table, formatReadableSize(sum(data_compressed_bytes)) AS compressed, formatReadableSize(sum(data_uncompressed_bytes)) AS raw,
       round(sum(data_uncompressed_bytes) / greatest(sum(data_compressed_bytes), 1), 1) AS ratio
FROM system.parts WHERE active AND database = 'eventpulse' GROUP BY table FORMAT PrettyCompact;

SELECT name, type, formatReadableSize(data_compressed_bytes) AS compressed, formatReadableSize(data_uncompressed_bytes) AS raw,
       round(data_uncompressed_bytes / greatest(data_compressed_bytes, 1), 1) AS ratio
FROM system.columns WHERE database = 'eventpulse' AND table = 'events_raw' ORDER BY data_compressed_bytes DESC FORMAT PrettyCompact;
