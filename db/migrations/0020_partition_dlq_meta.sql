-- Up Migration
-- Stage 6 (step 3a, S6-F1): range-partition dlq_meta (core database) by source_ts, monthly.
--
-- dlq_meta's dedup key is UNIQUE (source_topic, source_partition, source_offset): a dead letter re-published after a
-- crash is a counted duplicate, never a second row. A unique constraint of a partitioned table must contain the
-- partition key, so the key must be a pure function of the source record: source_ts = the Kafka timestamp of the
-- SOURCE record (where it was first consumed), carried through retry tiers and onto the dead letter in the headers
-- retry.original_timestamp / dlq.original_timestamp. first_failed_at or created_at would NOT do: a record re-consumed
-- after a crash fails again at a new time and would land in another row (ADR 0022).
-- Rows written before this migration have no source timestamp: they get first_failed_at (their row is never written
-- again, and a dead letter without the header falls back the same way, see packages/sink-common dlq.ts).
--
-- Conversion as in db/shard-migrations/0002 (one locked transaction; dlq_meta_legacy dropped by 0021). The ep_*
-- helpers are the same functions as there (CREATE OR REPLACE: the core database is shard s1 and gets both).

CREATE OR REPLACE FUNCTION ep_partition_start(granularity text, t timestamptz) RETURNS timestamptz
LANGUAGE sql STABLE AS $$
  SELECT date_trunc(CASE granularity WHEN 'day' THEN 'day' WHEN 'month' THEN 'month' END, t, 'UTC')
$$;

CREATE OR REPLACE FUNCTION ep_partition_next(granularity text, lo timestamptz) RETURNS timestamptz
LANGUAGE sql STABLE AS $$
  SELECT ((lo AT TIME ZONE 'UTC') + CASE granularity WHEN 'day' THEN interval '1 day' ELSE interval '1 month' END) AT TIME ZONE 'UTC'
$$;

CREATE OR REPLACE FUNCTION ep_partition_name(parent text, granularity text, lo timestamptz) RETURNS text
LANGUAGE sql STABLE AS $$
  SELECT parent || '_p' || to_char(lo AT TIME ZONE 'UTC', CASE granularity WHEN 'day' THEN 'YYYYMMDD' ELSE 'YYYYMM' END)
$$;

-- The partition of `parent` that contains t (created if missing). Returns 1 if created, 0 if it existed.
CREATE OR REPLACE FUNCTION ep_ensure_partition_for(parent text, granularity text, t timestamptz) RETURNS integer
LANGUAGE plpgsql AS $$
DECLARE
  lo timestamptz := ep_partition_start(granularity, t);
  name text := ep_partition_name(parent, granularity, lo);
BEGIN
  IF granularity NOT IN ('day', 'month') THEN RAISE EXCEPTION 'ep_ensure_partition_for: granularity % (day | month)', granularity; END IF;
  IF to_regclass(name) IS NOT NULL THEN RETURN 0; END IF;
  EXECUTE format('CREATE TABLE %I PARTITION OF %I FOR VALUES FROM (%L) TO (%L)', name, parent, lo, ep_partition_next(granularity, lo));
  RETURN 1;
END
$$;

-- Every partition covering [from_ts, to_ts] (created if missing). Returns how many were created.
CREATE OR REPLACE FUNCTION ep_ensure_partitions(parent text, granularity text, from_ts timestamptz, to_ts timestamptz) RETURNS integer
LANGUAGE plpgsql AS $$
DECLARE
  lo timestamptz := ep_partition_start(granularity, from_ts);
  n integer := 0;
BEGIN
  WHILE lo <= to_ts LOOP
    n := n + ep_ensure_partition_for(parent, granularity, lo);
    lo := ep_partition_next(granularity, lo);
  END LOOP;
  RETURN n;
END
$$;

-- ---------------------------------------------------------------------------------------------------------- dlq_meta
LOCK TABLE dlq_meta IN ACCESS EXCLUSIVE MODE;
ALTER TABLE dlq_meta RENAME TO dlq_meta_legacy;
ALTER INDEX dlq_meta_pkey RENAME TO dlq_meta_legacy_pkey;
ALTER INDEX dlq_meta_source_topic_source_partition_source_offset_key RENAME TO dlq_meta_legacy_source_key;
ALTER INDEX dlq_meta_unreplayed_idx RENAME TO dlq_meta_legacy_unreplayed_idx;
ALTER INDEX dlq_meta_class_idx RENAME TO dlq_meta_legacy_class_idx;

CREATE TABLE dlq_meta (
  id               bigint      NOT NULL DEFAULT nextval('dlq_meta_id_seq'),
  source_topic     text        NOT NULL,
  source_partition int         NOT NULL,
  source_offset    bigint      NOT NULL,
  source_ts        timestamptz NOT NULL,  -- Kafka timestamp of the source record: the partition key, deterministic
  failed_topic     text        NOT NULL,
  dlq_topic        text        NOT NULL,
  dlq_partition    int         NOT NULL,
  dlq_offset       bigint      NOT NULL,
  tenant_id        text,
  event_id         uuid,
  error_class      text        NOT NULL,
  error_code       text,
  error_message    text,
  attempts         int         NOT NULL,
  first_failed_at  timestamptz NOT NULL,
  last_failed_at   timestamptz NOT NULL,
  created_at       timestamptz NOT NULL DEFAULT now(),
  replayed_at      timestamptz,
  replay_count     int         NOT NULL DEFAULT 0,
  last_replay_id   uuid,
  PRIMARY KEY (id, source_ts),
  CONSTRAINT dlq_meta_source_key UNIQUE (source_topic, source_partition, source_offset, source_ts)
) PARTITION BY RANGE (source_ts);
ALTER SEQUENCE dlq_meta_id_seq OWNED BY dlq_meta.id;
CREATE TABLE dlq_meta_default PARTITION OF dlq_meta DEFAULT;
SELECT ep_ensure_partition_for('dlq_meta', 'month', d) FROM (SELECT DISTINCT first_failed_at AS d FROM dlq_meta_legacy) s;
SELECT ep_ensure_partitions('dlq_meta', 'month', now() - interval '1 month', now() + interval '3 months');
INSERT INTO dlq_meta (id, source_topic, source_partition, source_offset, source_ts, failed_topic, dlq_topic, dlq_partition, dlq_offset,
                      tenant_id, event_id, error_class, error_code, error_message, attempts, first_failed_at, last_failed_at,
                      created_at, replayed_at, replay_count, last_replay_id)
  SELECT id, source_topic, source_partition, source_offset, first_failed_at, failed_topic, dlq_topic, dlq_partition, dlq_offset,
         tenant_id, event_id, error_class, error_code, error_message, attempts, first_failed_at, last_failed_at,
         created_at, replayed_at, replay_count, last_replay_id
    FROM dlq_meta_legacy;
CREATE INDEX dlq_meta_unreplayed_idx ON dlq_meta (first_failed_at) WHERE replayed_at IS NULL;
CREATE INDEX dlq_meta_class_idx ON dlq_meta (error_class, tenant_id);
-- lookups by the source record alone (audit check J, reindex) without the timestamp
CREATE INDEX dlq_meta_source_idx ON dlq_meta (source_topic, source_partition, source_offset);

-- Down Migration
DROP TABLE IF EXISTS dlq_meta_legacy;
CREATE TABLE dlq_meta_plain (LIKE dlq_meta INCLUDING DEFAULTS);
INSERT INTO dlq_meta_plain SELECT * FROM dlq_meta;
ALTER SEQUENCE dlq_meta_id_seq OWNED BY dlq_meta_plain.id;
DROP TABLE dlq_meta;
ALTER TABLE dlq_meta_plain RENAME TO dlq_meta;
ALTER TABLE dlq_meta DROP COLUMN source_ts;
ALTER TABLE dlq_meta ADD PRIMARY KEY (id);
ALTER TABLE dlq_meta ADD UNIQUE (source_topic, source_partition, source_offset);
CREATE INDEX dlq_meta_unreplayed_idx ON dlq_meta (first_failed_at) WHERE replayed_at IS NULL;
CREATE INDEX dlq_meta_class_idx ON dlq_meta (error_class, tenant_id);
