# ADR 0010: Deduplication at the ClickHouse boundary

- **Status:** Accepted. Raw implemented in S4-F1, aggregates in S4-F6. Measured costs are filled in by W8.
- **Date:** 2026-11-28
- **Author:** Goutam Dogri
- **Stage:** 4 (Stream Processing and Analytics), requirements S4-F1 and S4-F6
- **Affects:** `clickhouse/migrations/0001_events_raw.sql`, `0004_path_b.sql`, `services/sink-clickhouse/src/raw/*`, `src/agg/*`, `packages/clickhouse`, `packages/windowing/src/dedup.ts`, `services/processor`

## Context

Up to Stage 3, the Postgres primary key `(tenant_id, event_id)` made every duplicate harmless at insert time (ADR 0002, 0003). ClickHouse has **no uniqueness constraint**: its primary key is a sparse index, not a constraint. Duplicates still reach the analytics sink:

| Source of the duplicate | Same batch (same offsets)? |
| --- | --- |
| The sink crashes after the insert, before the Kafka commit, and the batch is re-read | usually yes (see "batch boundaries") |
| An insert times out after the server stored it (lost response), and the sink retries | yes |
| A client or producer re-sends an event that is already in the log (a new offset) | no |
| A DLQ replay, or an offset reset (backfill) | no |

The PRD lists four options.

## Options

| # | Option | Catches same-batch retries | Catches re-sent events | Query-time cost | Write-time cost |
| --- | --- | --- | --- | --- | --- |
| 1 | Dedup step before the sink (state keyed by event id, TTL = dedup window) | yes | within the TTL | none | a stateful service, more memory, more failure modes |
| 2 | `ReplacingMergeTree` with `event_id` in the ordering key | eventually (merge) | eventually (merge) | `FINAL` or `argMax` / `GROUP BY` on every correct query | background merges (already happen) |
| 3 | Block-level insert dedup (`insert_deduplication_token`) | **yes, immediately** | no | none | a small hash log per table (`non_replicated_deduplication_window`) |
| 4 | Accept duplicates in raw, protect the aggregates (the processor dedups) | for aggregates | for aggregates | raw counts are not exact | processor state |

## Decision

**Raw (`events_raw`): option 2 + option 3. Aggregates: option 4 (S4-F6).**

1. **Option 3, block dedup per batch.** Every batch belongs to one partition, and its token is `<topic>@<topicId>:<partition>:<firstOffset>-<lastOffset>`. The table sets `non_replicated_deduplication_window = 1000`, which turns block dedup on for a non-replicated MergeTree (it is off by default there). Re-inserting the same token inside the window is dropped by ClickHouse.
   - **The Kafka topic id is part of the token** (added in step 3). A topic that is deleted and recreated under the same name (`make reset`) starts again at offset 0. Without the id, its first batches would repeat tokens still inside the 1000-token window, and ClickHouse would silently drop **new** data as "duplicates". This was found when a test reusing a fixed token lost its rows. Asserted by "a topic deleted and recreated" in `services/sink-clickhouse/test/raw-sink.e2e-spec.ts`.
   - The Path A views are covered by the same token (`deduplicate_blocks_in_dependent_materialized_views`, `0002_path_a.sql`).
   - **Batch boundaries are deterministic for a backlog.** The consumer restarts at the committed offset, which is the end of the last committed batch, and cuts batches of exactly `CH_BATCH_MAX_ROWS` consecutive offsets. So a re-read backlog produces the same batches with the same tokens. A batch is retried exactly as it was cut, kept in memory even when more records arrived in the meantime.
   - A batch cut by the **time** trigger (low traffic) can be re-cut differently after a restart. Its copies then fall through to option 2.
   - A bisected batch (one bad row) uses deterministic sub-tokens `<token>/a`, `<token>/b`, so a retry splits the same way.
2. **Option 2, `ReplacingMergeTree(inserted_at)` ordered by `(tenant_id, type, occurred_at, event_id)`.** Copies of an event have the same sorting key, and merges collapse them eventually. Until then, a correct query must use `FINAL` (or `argMax` / `GROUP BY event_id`). A plain `count()` may over-count. This is documented, and asserted by `services/sink-clickhouse/test/raw-sink.e2e-spec.ts`.
3. **Option 4 for aggregates (S4-F6).** The processor deduplicates by `(tenant_id, event_id)` in its checkpointed state, bounded by the lateness horizon. Path B aggregates are therefore exact. Path A (materialized views over raw inserts) sees every inserted block before any merge, so it **double counts** re-sent events. That is an accepted, documented weakness of Path A (S4-F7).

### The aggregate half, as implemented (S4-F6)

Two layers, one per kind of duplicate:

| Duplicate | Layer | Mechanism |
| --- | --- | --- |
| The same **event** twice in `events.raw` (new offset) | processor | `DedupIndex` per source partition, keyed by `tenant\|event_id`. A copy is skipped (no contribution, no version change). The id is forgotten once `occurred_at + largest window + ALLOWED_LATENESS_MS <= watermark`: all windows it could touch are evicted, so a later copy is beyond the lateness everywhere and goes to `events.late` with `possible_duplicate = true`. The index is bounded by the state's horizon. `PROCESSOR_DEDUP=false` turns it off (W8, W12). |
| The same **record** twice (outbox retry, replay, backfill, sink retry) | agg sink + tables | Deterministic key and version (`2 × contributions + is_final`). `agg_1m` / `agg_1h` / `agg_5m_s1m` are `ReplacingMergeTree(version)` on `(tenant_id, type, window_start, src_partition)`. Rows replace, never add. Sink batches carry the option 3 token suffixed by the table (`...#agg_1m`), so a retried batch is dropped at once. |
| An **older version** after a newer one | tables | The highest version wins, whatever the insert order. |

- **Reads:** every Path B query uses `FINAL` or `argMax(col, version)` per key, then sums over `src_partition` (`clickhouse/queries/path_b/`). A static test rejects a `path_b` query without either. Without them, a plain read over-counts by the versions not merged yet.
- **Exactly-once state is not exactly-once output.** Checkpoints (S4-F5) make the state exact after a crash, but records after the last checkpoint are published again, and the ClickHouse sink is outside any Kafka transaction. So the output is at least once by design and effectively once by shape (key + version + replace).
- **Evidence:** `services/sink-clickhouse/test/agg-sink.e2e-spec.ts` (retried batches write 0 rows; interleaved and stale versions; crashes at `agg-sink:*`), `tests/stream/test/duplicates.e2e-spec.ts` (10 % re-sent: Path B exact, Path A over by exactly the copies, raw FINAL unchanged), `replay.e2e-spec.ts`, `backfill.e2e-spec.ts`, and the crash matrix rows `agg-sink:*`.

Option 1 was rejected for raw: it adds a stateful hop with its own crash story to protect a table whose readers can already use `FINAL`. For aggregates it is what option 4 does inside the processor anyway.

## Consequences

- Path B is exact under `FINAL` / `argMax` against duplicates, replays, backfills and sink crashes. The dedup index costs memory proportional to events within the lateness horizon (see docs/design/processor.md, "Idempotent emission").
- Raw is exact under `FINAL`, and stays exact without `FINAL` for the common crash cases. The crash matrix shows "copies before a merge: 0" at every `raw-sink:*` point, because the re-inserted batch's token is dropped.
- A re-sent event in another batch is a visible copy until a merge, which W8 measures. `OPTIMIZE TABLE events_raw FINAL` forces the merge (tests only; expensive on big tables).
- **Detecting a dedup hit:** ClickHouse 25.8 answers a deduplicated insert like a stored one (the same `written_rows` in the response summary). The sink therefore reads `ProfileEvents['DuplicatedInsertedBlocks']` of its own `query_id`s from `system.query_log` (`DedupTracker`, metrics `ep_ch_sink_dedup_token_hits_total` and `ep_ch_sink_rows_deduplicated_total`), a few seconds behind.
- `CH_DEDUP_TOKEN=false` (debug) turns option 3 off for W8.
- **Async inserts** (`CH_ASYNC_INSERT=true`, W6) follow different dedup rules (`async_insert_deduplicate`). Check the server documentation before trusting the token with them.

## Measured cost (filled in by W8)

| Measurement | Value |
| --- | --- |
| Raw count without `FINAL` after N re-sent events, before a merge | _W8_ |
| `FINAL` vs plain query latency at 100M rows | _W8_ |
| Time until merges collapse the copies | _W8_ |
| Path A over-count per re-sent event | _W8_ |
