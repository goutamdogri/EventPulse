-- Cost of the last queries (PRD section 9): duration, rows and bytes read, memory.
SELECT event_time, query_duration_ms, read_rows, formatReadableSize(read_bytes) AS read, formatReadableSize(memory_usage) AS memory, substring(query, 1, 120) AS query
FROM system.query_log
WHERE type = 'QueryFinish' AND query_kind = 'Select' AND current_database IN ('eventpulse', 'eventpulse_test')
ORDER BY event_time DESC
LIMIT 20
FORMAT PrettyCompact;
