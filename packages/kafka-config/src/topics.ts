// One place for names shared by the producer (ingest-api) and the consumers (sink-clickhouse, processor, tools).
// Topics are created by infra/compose/docker-compose.kafka.yml (kafka-init); auto-create is off on the brokers.

export const TOPIC_EVENTS_RAW = 'events.raw';
export const TOPIC_EVENTS_DLQ = 'events.dlq';
/** Stage 3 (S3-F5): retry tiers, in order. Created by kafka-init with the partition count of events.raw. */
export const TOPICS_EVENTS_RETRY = ['events.retry.1', 'events.retry.2', 'events.retry.3'] as const;
/** Retired with consumer-sink (S4-F9): kept for scripts/retire-pg-sink.sh, which drains and deletes it. */
export const GROUP_SINK_POSTGRES = 'sink-postgres';
/** Stage 4 (S4-F1): sink-clickhouse, role raw (events.raw -> ClickHouse events_raw). */
export const GROUP_SINK_CLICKHOUSE = 'sink-clickhouse';
/** Stage 4 (S4-F2): the event-time processor (Path B). */
export const GROUP_PROCESSOR = 'processor';
/** Stage 4 (S4-F3): the processor's side output (events late beyond the allowed lateness) and its sink. */
export const TOPIC_EVENTS_LATE = 'events.late';
export const GROUP_SINK_CLICKHOUSE_LATE = 'sink-clickhouse-late';
/** Stage 4 (S4-F4): the processor's aggregate output (early, final and late-update records; key = window key). */
export const TOPIC_AGGREGATES_OUT = 'aggregates.out';
/** Stage 4 (S4-F6): sink-clickhouse, role agg (aggregates.out -> the Path B tables). */
export const GROUP_SINK_CLICKHOUSE_AGG = 'sink-clickhouse-agg';
