-- Up Migration
-- Stage 7 (step 6c, S7-F4): the rule engine becomes a normal consumer-group member that owns whole aggregates.out
-- partitions (no global leader lock any more). Ownership of a partition is fenced here, on EVERY shard (s1 = the core
-- database included), next to that shard's rule_engine_offsets:
--
--   on assignment   the new owner claims the partition on every shard: a new claim_token, generation + 1
--                   (INSERT ... ON CONFLICT DO UPDATE: atomic per row)
--   every write     the tick's transaction on a shard first reads the claim rows of the partitions it writes for
--                   (FOR SHARE) and aborts if one carries another token (FencedError): a zombie owner (a paused
--                   process whose partitions moved during a rebalance) can never commit a transition, a state or an
--                   offset after the new owner claimed. The row lock also orders a claim after an in-flight write.
--
-- A table of its own rather than columns of rule_engine_offsets: a claim of a partition never read yet would have to
-- write an offset row, and the engine resumes each partition at the MINIMUM offset over the shards.
CREATE TABLE IF NOT EXISTS rule_engine_owners (
  topic       text        NOT NULL,
  partition   int         NOT NULL,
  owner_id    text        NOT NULL,
  claim_token text        NOT NULL,
  generation  bigint      NOT NULL CHECK (generation >= 1),
  claimed_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (topic, partition)
);

-- The evaluation watermark the offsets were saved at (same transaction): every window of the partition's tenants
-- with end + grace <= it was evaluated. A new owner (rebalance, restart) starts a rule without a cursor (one that
-- never left OK has no alerts row) AFTER that point: the data of those windows lies before the saved offset and is
-- not read again, so evaluating them again would see them empty (an absence rule fired a window early: found by the
-- rebalance test).
ALTER TABLE rule_engine_offsets ADD COLUMN IF NOT EXISTS eval_watermark_ms bigint;

-- Down Migration
ALTER TABLE rule_engine_offsets DROP COLUMN IF EXISTS eval_watermark_ms;
DROP TABLE IF EXISTS rule_engine_owners;
