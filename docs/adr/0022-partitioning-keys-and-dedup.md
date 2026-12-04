# ADR 0022: Time partitioning with deterministic partition keys where a unique key dedups

- **Status:** Accepted for Stage 6.
- **Date:** 2026-12-04
- **Author:** Goutam Dogri
- **Stage:** 6, requirement S6-F1 (step 3a)
- **Affects:** `db/shard-migrations/0002`, `0003`, `db/migrations/0020`, `0021`, `packages/outbox` (relay mark),
  `packages/retry` + `packages/sink-common` + `services/notifier` (source record timestamp), `services/notifier`
  (action_log), `tools/dlq-replay` (reindex), [Postgres notes](../postgres-notes.md)

## Context

Five metadata tables grow with traffic and time: `outbox`, `alert_transitions`, `action_log`,
`webhook_security_audit` (every tenant shard) and `dlq_meta` (core). Retention by row-level `DELETE` leaves dead tuples,
vacuum work and bloat; retention by dropping a whole time partition is a metadata operation (step 3b).

Postgres requires every primary key and unique constraint of a partitioned table to contain the partition key. Three
of these tables use a unique key as their **dedup mechanism**:

| Table | Dedup key before | What it dedups |
| --- | --- | --- |
| `alert_transitions` | `(rule_id, alert_id, seq)` | a replayed transition is a no-op (`ON CONFLICT DO NOTHING`), so no second action |
| `action_log` | `(idempotency_key)` | the notifier delivers one action effectively once |
| `dlq_meta` | `(source_topic, source_partition, source_offset)` | a dead letter re-published after a crash is a counted duplicate, never a second row |

Adding a time column to those keys keeps the dedup only if **the same record always gets the same time**. Otherwise
the second copy lands in another partition, satisfies the (wider) unique key, and becomes a second row: the dedup is
silently gone.

## Options for the partition key

1. **`created_at` / `now()` everywhere.** Simple, but not a function of the record: a replay, a retry or a
   re-consumption after a crash happens at another time. Breaks all three dedups.
2. **A deterministic time from the record itself.**
   - `alert_transitions.window_start`: the window that caused the transition; a replay recomputes the same transition
     from the same window.
   - `action_log.window_start` (new column): the action's window start (`ActionRecord.window.start`); one idempotency
     key always carries the same window.
   - `dlq_meta.source_ts` (new column): the Kafka timestamp of the **source** record (where it was first consumed),
     carried through the notifier's retry tiers (`retry.original_timestamp`) and onto the dead letter
     (`dlq.original_timestamp`). The failed record's own timestamp would not do: two copies of one source record on a
     retry tier have different timestamps.
3. **A separate unpartitioned dedup table** (`(key) PRIMARY KEY`) next to the partitioned data. Exact, but that table
   grows without the cheap retention and needs its own row-level cleanup.

## Decision

Option 2 for the three dedup tables; `created_at` (outbox, daily) and `at` (audit, monthly) for the two tables that do
not dedup on a unique key. Monthly partitions for the rest. Every table has a `DEFAULT` partition so a write whose
period has no partition yet still succeeds (step 3b moves those rows out). Every unique key contains the partition key
(checked by `tests/sharding/test/partitioning.int-spec.ts` on every shard).

Fallbacks, documented where they apply: `dlq_meta` rows written before this change, and dead letters of records routed
before it (no timestamp header), use `first_failed_at`; the sink and `tools/dlq-replay reindex` apply the same rule, so
they agree on the key. `action_log` rows written before this change take the window from their `actions` row.

## Conversion

The tables are small (hundreds of rows), so each is converted in one locked transaction in the migration: rename to
`<t>_legacy`, create the partitioned table (a partition for every period that has rows, plus a window around today, plus
`DEFAULT`), copy, keep the sequence. Row counts and checksums of every row were compared before and after on the test
databases (identical, sequences continued); the legacy copies were dropped by a second migration after the suites
passed.

For a large table the same steps would be done online: create the partitioned table, copy in batches by primary key
while writes continue (a trigger or the outbox high-water mark catches rows written meanwhile), then a short locked
transaction to copy the remainder and swap names. Not needed at this size; experiment S4 measures the 100M-row case.

## Consequences

- Retention becomes `DETACH` + `DROP` of whole partitions (step 3b), including the outbox (the relay's row-level
  retention stays until step 3b replaces it).
- Queries that carry the partition key read one partition; those that do not (lookups by idempotency key alone, by
  source record alone, admin lists) read every partition: extra indexes `action_log (idempotency_key)` and
  `dlq_meta (source_topic, source_partition, source_offset)` keep those cheap. The notifier passes `window_start`.
- **Precision trap (found by the e2e suite):** the relay marked rows with `created_at = ANY($2)` taking `created_at`
  back from node-postgres as a JS `Date`. A `Date` has milliseconds, the column microseconds: nothing matched, nothing
  was ever marked published, every batch was re-published. The lock query now also returns `created_at::text` and the
  mark uses that; an integration test checks that a `Date` would match nothing and the text matches the row. Any code
  that matches a partition key it read back must keep it as text.
- A pruned `UPDATE` needs a condition the planner can use: `(id, created_at) IN (SELECT unnest(...))` is not pruned at
  plan time, `id = ANY($1) AND created_at = ANY($2)` is (exact because `id` alone is unique across partitions).
- Shards hold the same partitioned parents but different partitions (they cover the periods each shard has data for):
  the schema-parity test compares parents, not partitions.
