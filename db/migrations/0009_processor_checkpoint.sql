-- Up Migration
-- Stage 4 (S4-F5): the processor's checkpoints. Per (processor_id, partition): the serialized window state (+ dedup
-- index, pending emissions, unsent side output) and the offset it reflects, written together in ONE transaction, so
-- they can never disagree. Both rows carry checkpoint_id; every write is conditional on the previous id (fencing: a
-- zombie owner after a rebalance updates 0 rows and drops the partition). Kafka group commits are for lag only.
--
--   processor_checkpoint   small and hot: the offset to resume at and the partition's watermark, which the other
--                          instances of the group read to compute the global watermark (watermark sharing)
--   processor_state        the state blob (format 1: header + gzip JSON, services/processor/src/checkpoint/codec.ts)
CREATE TABLE processor_checkpoint (
  processor_id  text        NOT NULL,
  partition     int         NOT NULL,
  checkpoint_id bigint      NOT NULL,
  kafka_offset  bigint      NOT NULL,        -- next offset to read: the state reflects every offset below it
  watermark_ms  bigint,                      -- this partition's watermark (max event time - out-of-orderness); NULL before its first event
  max_event_ts  bigint,
  idle          boolean     NOT NULL DEFAULT false, -- silent and caught up: left out of the global minimum
  owner         text        NOT NULL,        -- instance that wrote it (processor id + pid + start time)
  updated_at    timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (processor_id, partition)
);

CREATE TABLE processor_state (
  processor_id  text     NOT NULL,
  partition     int      NOT NULL,
  checkpoint_id bigint   NOT NULL,
  format        smallint NOT NULL,           -- serialization format version
  state         bytea    NOT NULL,
  size_bytes    int      NOT NULL,
  PRIMARY KEY (processor_id, partition)
);

-- Down Migration
DROP TABLE processor_state;
DROP TABLE processor_checkpoint;
