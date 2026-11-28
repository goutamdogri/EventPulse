-- Active parts, rows and size per table and partition (PRD section 9). Too many parts in one partition = inserts are
-- too small or too frequent (W6), or merges cannot keep up. make ch-parts
SELECT database, table, partition, count() AS parts, sum(rows) AS rows, formatReadableSize(sum(bytes_on_disk)) AS size
FROM system.parts
WHERE active AND database IN ('eventpulse', 'eventpulse_test')
GROUP BY database, table, partition
ORDER BY database, table, partition
FORMAT PrettyCompact;
