-- sink-clickhouse inserts over the last hour: how many, how big, how slow, and how many blocks ClickHouse dropped
-- because of their insert_deduplication_token (a retried batch). query_id prefix: sink-clickhouse-<role>-<instance>.
SELECT splitByChar('-', query_id)[3] AS role, count() AS inserts, sum(written_rows) AS rows_sent,
       countIf(ProfileEvents['DuplicatedInsertedBlocks'] > 0) AS dedup_blocks,
       round(avg(query_duration_ms), 1) AS avg_ms, max(query_duration_ms) AS max_ms
FROM system.query_log
WHERE type = 'QueryFinish' AND query_kind = 'Insert' AND startsWith(query_id, 'sink-clickhouse-') AND event_time > now() - INTERVAL 1 HOUR
GROUP BY role
FORMAT PrettyCompact;
