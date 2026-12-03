# ADR 0012: Processor checkpoints in Postgres (bytea, one fenced transaction per partition)

- **Status:** Accepted for Stage 4. To revisit past the size limit below, or when checkpoint load shows in Postgres.
- **Date:** 2026-11-28
- **Author:** Goutam Dogri
- **Stage:** 4 (Stream Processing and Analytics), requirement S4-F5
- **Affects:** `db/migrations/0009_processor_checkpoint.sql`, `services/processor/src/checkpoint/*`, `services/processor/src/processor.ts`, `packages/windowing` (engine snapshots, remote watermarks)

## Context

Up to step 6 the processor kept its state in memory and rebuilt every assigned partition from the earliest retained offset. That works only while the log is short. Recovery time grows with retention, and it breaks the moment retention deletes records that some window still needs. The PRD asks for state checkpointed **atomically with the source offsets** and restored on restart, with Kafka commits used for lag monitoring only.

The state of one partition is the window entries, the dedup index (S4-F6), the pending emissions, the partition clock and the unsent side output. With the default windows that is a few MB of JSON per partition before gzip (docs/design/processor.md, "How big it gets").

The property that matters is that **the state and the offset it reflects are never seen apart**. A restored state with a later offset loses events, and one with an earlier offset counts them twice. Fencing matters too: after a rebalance, a slow former owner must not overwrite the new owner's checkpoint.

## Options

| # | Option | Atomic state + offset | Fencing | Recovery | Operational cost |
| --- | --- | --- | --- | --- | --- |
| 1 | **Postgres: one row per partition (bytea blob) + one checkpoint row, written in one transaction, conditional on the previous id** | yes, by the transaction | `WHERE checkpoint_id = $prev`, plus a claim (id + 1) on assignment | read 2 rows, decode, seek | Postgres is already a dependency (dlq_meta, outbox); one row update per partition per interval |
| 2 | Compacted changelog topic + local state (RocksDB), Kafka Streams style | with Kafka transactions (state changelog + consumer offsets in one transaction) | producer epochs (transactional id) | restore = replay the changelog into the local store (fast if the local disk survives) | a transactional producer, a local store, standby replicas to make restore fast; a lot of machinery for one service |
| 3 | Kafka offsets as the truth + state in an external KV (Redis) | no: two systems, no common transaction | none built in | read state, seek to the committed offset | a gap between "state written" and "offset committed" in every crash |
| 4 | Object storage snapshots (S3-style) with offsets in the manifest | yes (manifest written last) | manifest versioning | download + decode | another dependency, coarse intervals |

## Decision

**Option 1.** Format 1 is a header (JSON, readable without inflating) followed by gzip of a compact JSON body. It is written every `CHECKPOINT_INTERVAL_MS` (5 s) per partition, and on revoke.

- **One transaction, fenced.**
  - The state row and the checkpoint row (offset, watermark, idle, owner) are updated in one transaction, both conditional on `checkpoint_id = $prev`.
  - 0 rows touched means another instance wrote in the meantime: roll back, drop the partition, stop processing it.
  - On assignment, the new owner **claims** the partition first by bumping the id on both rows. A zombie that still holds the old id is the one that gets fenced.
- **The checkpoint row doubles as the watermark exchange.** Other instances read `watermark_ms` and `idle` to compute the global minimum across the group. That completes the multi-instance watermark of S4-F3 without a second channel.
- **Kafka commits are for lag only:** written after each checkpoint, never read back.
- **Output stays at least once.** Records published after the last checkpoint are published again after a restore. The output's deterministic key and version, together with the replacing agg sink (ADR 0010), make that effectively once. Kafka transactions (option 2) would not help here: the ClickHouse sink is outside any Kafka transaction anyway.

Option 2 is the industrial answer and scales further. Here it would add a transactional producer, a local store and a changelog restore path to a service whose state is a few MB per partition. Options 3 and 4 give up the single transaction (3), or add a dependency and coarse intervals (4).

## Consequences

- Recovery is: read 2 rows, decode, and replay at most one interval of records. It is measured in `tests/stream/test/recovery.e2e-spec.ts` and written to `docs/generated/recovery-measurements.json`, with an SLO in the test.
- **The size limit to revisit:** the blob is rewritten **whole** at every checkpoint. Cost grows with state size × partitions ÷ interval. Watch `ep_processor_checkpoint_size_bytes` and `ep_processor_checkpoint_duration_seconds`. Past roughly **10–50 MB per partition**, or when checkpoints show in Postgres load (W-experiments with high cardinality, W5), move to incremental state: a changelog of window deltas (option 2), or at least a per-window row layout.
- A config change of the windows, the lateness or the value field is detected by the blob's `windowsConfigHash`, and the restore is **refused** by default (`ON_CONFIG_CHANGE=refuse|reset`). It is handled as a backfill ([runbook](../runbooks/processor-recovery.md)).
- `PROCESSOR_ID` is the checkpoint namespace. Two deployments with the same id would fence each other, so the id must be unique per logical processor. The backfill tool runs without checkpoints.
- Postgres is now on the processor's critical path at **assignment**: a partition cannot be restored while Postgres is down, and the process exits so that it is restarted. A failure during steady-state checkpointing is only counted and retried: processing and emission continue, and the replay window grows.
- The global watermark in a multi-instance group lags by up to one checkpoint interval (remote watermarks are as fresh as their owner's last checkpoint).
