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

// Stage 5: names reserved in step 0, so every later step uses one spelling. The topics are created by kafka-init in
// the step that first uses them (9a: actions.pending; 9c: retry tiers and actions.dlq).
/** S5-F8: actions created by alert transitions (rule-engine outbox -> relay), consumed by the notifier. Key = endpoint id. */
export const TOPIC_ACTIONS_PENDING = 'actions.pending';
/** S5-F8: the notifier's retry tiers, in order (delays ACTION_RETRY_DELAYS_MS). */
export const TOPICS_ACTIONS_RETRY = ['actions.retry.1', 'actions.retry.2', 'actions.retry.3'] as const;
/** S5-F8: actions that exhausted their retries or failed permanently. */
export const TOPIC_ACTIONS_DLQ = 'actions.dlq';
/** S5-F7: the rule engine (aggregates.out -> alerts); one active leader holds all partitions. */
export const GROUP_RULE_ENGINE = 'rule-engine';
/** S5-F7: the rule engine's rule reload consumer on config.changed. */
export const GROUP_RULE_ENGINE_CONFIG = 'rule-engine-config';
/** S5-F8: the notifier on actions.pending; its retry tiers use `${GROUP_NOTIFIER_RETRY_PREFIX}<n>`. */
export const GROUP_NOTIFIER = 'notifier';
export const GROUP_NOTIFIER_RETRY_PREFIX = 'notifier-retry-';
/**
 * S5-F5: every API node consumes config.changed with its OWN group (every node has its own L1 cache to invalidate):
 * `${CONFIG_INVALIDATION_GROUP_PREFIX}<service>-<hostname>-<pid>`.
 */
export const CONFIG_INVALIDATION_GROUP_PREFIX = 'cfg-inval-';
/** Per-node invalidation group name (one place for the format). */
export const configInvalidationGroup = (service: string, host: string, pid: number) =>
  `${CONFIG_INVALIDATION_GROUP_PREFIX}${service}-${host}-${pid}`.replace(/[^A-Za-z0-9._-]/g, '_');

// Stage 6 (step 7a, S6-F7): hot-tenant salting on events.raw. A salted record's key is `${tenant}:${bucket}`; these
// headers say so. Consumers never read the tenant from the key (always the envelope's tenant_id).
/** Number of buckets K the tenant was salted with when the record was produced. */
export const HEADER_SALT = 'ep-salt';
/** The record's bucket: murmur3(event_id) mod K. */
export const HEADER_BUCKET = 'ep-bucket';

// Stage 9 (docs/plans/stage-9-server-build-plan.md): names reserved in step 0; each topic is created by kafka-init in
// the step that first uses it.
/** S9-F7 (step 7): alert transitions (rule-engine outbox, same transaction), compacted, key = tenant|rule_id. */
export const TOPIC_ALERTS_CHANGED = 'alerts.changed';
/** S9-F9 (step 9): synthetic aggregates from tools/agg-flood (dev only; the gateway reads it only for synthetic-* tenants). */
export const TOPIC_AGGREGATES_SYNTHETIC = 'aggregates.synthetic';
/**
 * S9-F6: the realtime gateway's Kafka identity is `${GATEWAY_IDENTITY_PREFIX}<GW_INSTANCE_ID>` (client id). Every
 * instance reads every partition itself (manual assignment, no committed offsets): fan-out by "own reader per
 * instance" (ADR 0030, step 8).
 */
export const GATEWAY_IDENTITY_PREFIX = 'gw-';
