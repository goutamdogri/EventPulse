-- Stage 4 (S4-F1): raw events, written by sink-clickhouse (group sink-clickhouse) from events.raw.
-- Applied by tools/ch-migrate (make ch-migrate). Statements must stay idempotent (see packages/clickhouse/src/migrations.ts).
--
-- Every key, partition and type choice here is a HYPOTHESIS for the Stage 4 experiments (ADR 0009):
--   ORDER BY (tenant_id, type, occurred_at, event_id)
--       Built from the queries (all tenant-scoped, usually by type, always by time range): the sparse primary index
--       prunes on tenant first, then type, then time. event_id last makes a duplicate's key identical to the
--       original's (same tenant, type, occurred_at, id), which is what the engine below needs to collapse them.
--   PARTITION BY toYYYYMMDD(occurred_at)
--       For data lifecycle (drop a day) and coarse pruning, not for speed. Late data lands in old partitions (W10).
--   ENGINE = ReplacingMergeTree(inserted_at)   (the PRD's starting point is plain MergeTree; ADR 0010, dedup option 2)
--       Copies of one event (same sorting key) are collapsed in background merges, eventually. Until a merge, a
--       query sees them unless it uses FINAL or an argMax/GROUP BY pattern. inserted_at as the version keeps the
--       latest copy; copies are identical anyway (the content of a key never changes: S3-F2).
--   non_replicated_deduplication_window = 1000   (ADR 0010, dedup option 3)
--       Block-level insert dedup is OFF by default on a non-replicated table. With it, an insert that carries the
--       same insert_deduplication_token as one of the last 1000 inserts is dropped: a retried sink batch is not
--       stored twice even before any merge. It does NOT catch a re-sent event inside a different batch.
--   value / has_value
--       The numeric payload field (AGG_VALUE_FIELD, default "value") extracted by packages/windowing extractValue,
--       the same function the processor uses. has_value = 0: counted, but not in sum/min/max.
--   kafka_partition / kafka_offset
--       Where the row came from (audit, backfill and dedup debugging).
--
-- variants (documentation only, never executed): the PRD's plain-MergeTree table, for the W8 comparison:
--   CREATE TABLE IF NOT EXISTS events_raw_plain AS events_raw
--   ENGINE = MergeTree PARTITION BY toYYYYMMDD(occurred_at) ORDER BY (tenant_id, type, occurred_at, event_id);

CREATE TABLE IF NOT EXISTS events_raw (
  tenant_id       LowCardinality(String),
  event_id        UUID,
  type            LowCardinality(String),
  occurred_at     DateTime64(3, 'UTC'),
  received_at     DateTime64(3, 'UTC'),
  inserted_at     DateTime64(3, 'UTC') DEFAULT now64(3),
  schema_version  UInt16,
  value           Float64,
  has_value       UInt8,
  source          LowCardinality(Nullable(String)),
  payload         String CODEC(ZSTD(3)),
  kafka_partition UInt16,
  kafka_offset    UInt64
) ENGINE = ReplacingMergeTree(inserted_at)
PARTITION BY toYYYYMMDD(occurred_at)
ORDER BY (tenant_id, type, occurred_at, event_id)
SETTINGS non_replicated_deduplication_window = 1000;
