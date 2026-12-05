// THE list of named crash points. Every component's fault injector only accepts names from here, and the
// crash-matrix runner (tests/correctness/crash-matrix) builds its scenarios from here, so a point added without
// a matrix scenario fails the build.
//
// Name format: <component>:<step>. Stage 4 adds raw-sink:*, agg-sink:*, processor:*. S4-F9 retired the Postgres sink:
// its consumer:* points map to raw-sink:* (LEGACY_POINT_ALIASES, for old scripts), its retry:* points are gone with
// the retry tiers, and the dlq:* points are now hit by sink-clickhouse's dead-letter path.

export interface CrashPointInfo {
  readonly name: string;
  readonly component: string;
  /** What has happened (and what has not) when the process dies at this point. */
  readonly description: string;
}

export const CRASH_POINTS = [
  { name: 'api:before-produce', component: 'api', description: 'idempotency key acquired (inflight), event not produced, no response' },
  { name: 'api:after-produce-before-complete', component: 'api', description: 'event acknowledged by Kafka, key still inflight, no response' },
  { name: 'api:after-complete-before-response', component: 'api', description: 'event acknowledged, key marked done, no response sent' },
  { name: 'dlq:after-dlq-publish-before-meta', component: 'dlq', description: 'sink-clickhouse: dead letter acknowledged by events.dlq, no dlq_meta row, source offset not committed' },
  { name: 'dlq:after-meta-before-commit', component: 'dlq', description: 'sink-clickhouse: dead letter in events.dlq and dlq_meta, source offset not committed' },
  { name: 'replay:after-produce-before-mark', component: 'replay', description: 'dlq-replay: dead letter re-injected into the source topic (acked), dlq_meta row not marked as replayed' },
  { name: 'admin:after-update-before-commit', component: 'admin', description: 'admin-api: an admin write (config, limits, rule, endpoint, API key) done and its outbox row(s) inserted, transaction not committed' },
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
  // Stage 5 (S5-F7): the rule engine (aggregates.out -> alerts / alert_transitions, offsets in Postgres).
  { name: 'rule-engine:after-eval-before-tx', component: 'rule-engine', description: 'rule-engine: closed windows evaluated in memory (transitions computed), nothing written' },
  { name: 'rule-engine:after-tx-before-commit', component: 'rule-engine', description: 'rule-engine: transitions, alert states, actions and their outbox rows written inside the open transaction, not committed' },
  { name: 'rule-engine:between-shard-commits', component: 'rule-engine', description: 'rule-engine (S6-F5): one shard\'s transaction of the tick committed (its transitions, states, actions and offsets), the next shard\'s not yet' },
  { name: 'rule-engine:after-tx-before-offset', component: 'rule-engine', description: 'rule-engine: alert states and transitions committed, consumer offsets not saved' },
  { name: 'rule-engine:after-offset', component: 'rule-engine', description: 'rule-engine: states, transitions and offsets committed' },
  // Stage 5 (S5-F8): the notifier (actions.pending -> webhook, action_log dedup, manual commits).
  { name: 'notifier:after-deliver-before-mark', component: 'notifier', description: 'notifier: webhook answered 2xx, action_log not marked delivered, offset not committed (delivered again on restart: the receiver dedups by Idempotency-Key)' },
  { name: 'notifier:after-mark-before-commit', component: 'notifier', description: 'notifier: action_log marked (delivered / failed / dlq), offset not committed (the message comes again and is skipped as a duplicate)' },
  // Stage 6 (S6-F1, step 3b): partition-maint.
  { name: 'partition-maint:after-detach-before-drop', component: 'partition-maint', description: 'partition-maint: an expired partition detached (committed), not dropped yet: a detached table named like a partition is left; the next pass drops it' },
  // Stage 6 (S6-F6, step 6a): services/tenant-migrator.
  { name: 'migrator:after-capture-before-state', component: 'migrator', description: 'tenant-migrator: the tenant is in migration_capture on the source (changes are being logged), the migration is still PLANNED: re-entering PLANNED is idempotent' },
  { name: 'migrator:mid-copy-batch', component: 'migrator', description: 'tenant-migrator (COPYING): a batch of rows upserted on the target, its cursor not saved: the batch is copied again (upserts make it harmless)' },
  { name: 'migrator:mid-catchup', component: 'migrator', description: 'tenant-migrator (DUAL_WRITE): changelog entries applied to the target (current source rows re-read), not deleted from the changelog: applied again on restart (idempotent)' },
  { name: 'migrator:mid-verify', component: 'migrator', description: 'tenant-migrator (VERIFYING): some tables checksummed, the verification not finished: it starts again (read-only)' },
  { name: 'migrator:after-freeze-before-drain', component: 'migrator', description: 'tenant-migrator (CUTOVER): the freezing fence is on the source (the tenant\'s writes get EP002), the changelog not drained: a restart drains and continues, or unfreezes if the freeze grew past CUTOVER_MAX_FREEZE_MS' },
  { name: 'migrator:after-directory-flip-before-moved-fence', component: 'migrator', description: 'tenant-migrator (CUTOVER): the directory says target, the source still has the freezing fence (stale routers get EP002, then their refresh routes them): a restart writes the moved fence and goes on to CLEANUP' },
  { name: 'migrator:mid-cleanup', component: 'migrator', description: 'tenant-migrator (CLEANUP): a batch of the moved tenant\'s rows deleted on the old shard: the batched delete resumes' },
  { name: 'partition-maint:mid-default-split', component: 'partition-maint', description: 'partition-maint: inside the transaction that moves DEFAULT rows into a new partition (DEFAULT detached, partition created, rows moved), not committed: everything rolls back' },
] as const satisfies readonly CrashPointInfo[];

export type CrashPointName = (typeof CRASH_POINTS)[number]['name'];

export const CRASH_POINT_NAMES: readonly string[] = CRASH_POINTS.map((p) => p.name);

export const isCrashPoint = (s: string): s is CrashPointName => CRASH_POINT_NAMES.includes(s);

export const pointsOf = (component: string): CrashPointInfo[] => CRASH_POINTS.filter((p) => p.component === component);

/**
 * Names of retired points that still work, mapped to the point at the same step of the sink that replaced them
 * (S4-F9: consumer-sink -> sink-clickhouse raw role). Old K5 / crash scripts keep running; a retired point without an
 * equivalent (retry:*, the retry tiers are gone) is rejected with a message that says so.
 */
export const LEGACY_POINT_ALIASES: Readonly<Record<string, CrashPointName>> = {
  'consumer:before-parse': 'raw-sink:after-fetch',
  'consumer:after-parse': 'raw-sink:before-insert',
  'consumer:before-insert': 'raw-sink:before-insert',
  'consumer:after-insert-before-commit': 'raw-sink:before-insert',
  'consumer:after-db-commit': 'raw-sink:after-insert-before-commit',
  'consumer:after-offset-commit': 'raw-sink:after-commit',
};

/** Retired points with no equivalent, and why (FaultConfigError message). */
export const RETIRED_POINTS: Readonly<Record<string, string>> = {
  'retry:before-insert': 'the retry tiers were retired with consumer-sink (S4-F9): sink-clickhouse retries whole batches',
  'retry:after-retry-publish-before-commit': 'the retry tiers were retired with consumer-sink (S4-F9): sink-clickhouse retries whole batches',
};

/** Stage 2 CRASH_AT values (K5 scripts) mapped to today's names (the raw sink since S4-F9). */
export const LEGACY_CRASH_AT: Readonly<Record<string, CrashPointName>> = {
  before_parse: 'raw-sink:after-fetch',
  after_parse: 'raw-sink:before-insert',
  after_db_commit: 'raw-sink:after-insert-before-commit',
};
