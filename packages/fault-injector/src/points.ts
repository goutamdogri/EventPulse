// THE list of named crash points. Every component's fault injector only accepts names from here, and the
// crash-matrix runner (tests/correctness/crash-matrix) builds its scenarios from here, so a point added without
// a matrix scenario fails the build.
//
// Name format: <component>:<step>. Stage 4 adds raw-sink:*, agg-sink:*, processor:*.

export interface CrashPointInfo {
  readonly name: string;
  readonly component: string;
  /** What has happened (and what has not) when the process dies at this point. */
  readonly description: string;
}

export const CRASH_POINTS = [
  { name: 'consumer:before-parse', component: 'consumer', description: 'chunk fetched, nothing parsed or written' },
  { name: 'consumer:after-parse', component: 'consumer', description: 'chunk parsed, nothing written' },
  { name: 'consumer:before-insert', component: 'consumer', description: 'transaction open (BEGIN sent), INSERT not sent' },
  { name: 'consumer:after-insert-before-commit', component: 'consumer', description: 'INSERT done inside the open transaction, COMMIT not sent' },
  { name: 'consumer:after-db-commit', component: 'consumer', description: 'rows committed in Postgres, Kafka offset not committed' },
  { name: 'consumer:after-offset-commit', component: 'consumer', description: 'rows and Kafka offset both committed' },
  { name: 'api:before-produce', component: 'api', description: 'idempotency key acquired (inflight), event not produced, no response' },
  { name: 'api:after-produce-before-complete', component: 'api', description: 'event acknowledged by Kafka, key still inflight, no response' },
  { name: 'api:after-complete-before-response', component: 'api', description: 'event acknowledged, key marked done, no response sent' },
  { name: 'retry:before-insert', component: 'retry', description: 'retry-tier consumer: transaction open, the retried row not inserted' },
  { name: 'retry:after-retry-publish-before-commit', component: 'retry', description: 'record published to the next retry tier (acked), source offset not committed' },
  { name: 'dlq:after-dlq-publish-before-meta', component: 'dlq', description: 'dead letter acknowledged by events.dlq, no dlq_meta row, source offset not committed' },
  { name: 'dlq:after-meta-before-commit', component: 'dlq', description: 'dead letter in events.dlq and dlq_meta, source offset not committed' },
  { name: 'replay:after-produce-before-mark', component: 'replay', description: 'dlq-replay: dead letter re-injected into the source topic (acked), dlq_meta row not marked as replayed' },
  { name: 'admin:after-update-before-commit', component: 'admin', description: 'admin-api: tenant_config updated and outbox row inserted, transaction not committed' },
  { name: 'relay:before-publish', component: 'relay', description: 'outbox-relay: rows claimed (attempts + 1 committed) and locked, nothing produced' },
  { name: 'relay:after-publish-before-mark', component: 'relay', description: 'outbox-relay: batch acknowledged by Kafka, published_at not set' },
  { name: 'relay:after-mark-before-commit', component: 'relay', description: 'outbox-relay: batch acknowledged, published_at set, transaction not committed' },
  // Stage 4 (S4-F1): sink-clickhouse, role raw (group sink-clickhouse -> events_raw).
  { name: 'raw-sink:after-fetch', component: 'raw-sink', description: 'sink-clickhouse: records fetched and buffered (offsets resolved locally), nothing inserted or committed' },
  { name: 'raw-sink:before-insert', component: 'raw-sink', description: 'sink-clickhouse: batch cut and its dedup token fixed, INSERT not sent' },
  { name: 'raw-sink:after-insert-before-commit', component: 'raw-sink', description: 'sink-clickhouse: batch inserted into events_raw (acked), Kafka offset not committed' },
  { name: 'raw-sink:after-commit', component: 'raw-sink', description: 'sink-clickhouse: batch inserted and its Kafka offset committed' },
  // Stage 4 (S4-F6): sink-clickhouse, role agg (group sink-clickhouse-agg, aggregates.out -> agg_1m / agg_1h / agg_5m_s1m).
  { name: 'agg-sink:after-insert-before-commit', component: 'agg-sink', description: 'sink-clickhouse agg role: batch inserted into the Path B tables (acked), Kafka offset not committed' },
  { name: 'agg-sink:after-commit', component: 'agg-sink', description: 'sink-clickhouse agg role: batch inserted and its Kafka offset committed' },
  // Stage 4 (S4-F5): the processor's checkpoint protocol (state + offset in one fenced Postgres transaction).
  { name: 'processor:after-update', component: 'processor', description: 'processor: batch merged into memory, nothing emitted, nothing checkpointed' },
  { name: 'processor:before-checkpoint', component: 'processor', description: 'processor: state serialized at a batch boundary, checkpoint transaction not started' },
  { name: 'processor:during-checkpoint', component: 'processor', description: 'processor: state row updated inside the open transaction, checkpoint row not' },
  { name: 'processor:after-checkpoint-before-emit', component: 'processor', description: 'processor: checkpoint committed with pending emissions in it, those emissions not produced' },
  { name: 'processor:after-emit-before-checkpoint', component: 'processor', description: 'processor: aggregate records acked by aggregates.out, the newer state not checkpointed' },
  { name: 'processor:after-side-output-before-checkpoint', component: 'processor', description: 'processor: late records acked by events.late, the newer state not checkpointed' },
] as const satisfies readonly CrashPointInfo[];

export type CrashPointName = (typeof CRASH_POINTS)[number]['name'];

export const CRASH_POINT_NAMES: readonly string[] = CRASH_POINTS.map((p) => p.name);

export const isCrashPoint = (s: string): s is CrashPointName => CRASH_POINT_NAMES.includes(s);

export const pointsOf = (component: string): CrashPointInfo[] => CRASH_POINTS.filter((p) => p.component === component);

/** Stage 2 CRASH_AT values (K5 scripts) mapped to the new names. */
export const LEGACY_CRASH_AT: Readonly<Record<string, CrashPointName>> = {
  before_parse: 'consumer:before-parse',
  after_parse: 'consumer:after-parse',
  after_db_commit: 'consumer:after-db-commit',
};
