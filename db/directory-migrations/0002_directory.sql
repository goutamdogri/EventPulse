-- Up Migration
-- Stage 6 (step 5b, S6-F5): the shard directory, the control plane of the data layer.
--
--   shards            the registry: every Postgres shard, its PgBouncer DSNs (no credentials: a service adds its own),
--                     weight and state (active takes new tenants and serves; draining serves, takes none; spare is
--                     registered and migrated, not used yet; retired is gone)
--   shard_map_epoch   ONE row: +1 on every directory change. Every router knows the epoch of the map it routes with.
--   tenant_placement  where a tenant's data ACTUALLY is (only the migrator of step 6 changes shard_id)
--   tenant_override   operator pins (big tenants): override > placement > ring for routing a NEW tenant
--   api_key_index     key hash -> tenant, global (the key row itself lives on the tenant's shard, step 5c)
--   ring_membership   the Redis ring memberships (step 5a moved here from the rings file): the packages/hashring
--                     Membership document plus the node addresses
--   directory_audit   who changed what
--   outbox            config.changed kind=shard_map | ring, published by a relay on this database (same shape as the
--                     shards' outbox, partitioned by day like it, maintained by partition-maint)
--
-- Every change runs in ONE transaction: the change, shard_map_epoch + 1, a directory_audit row and the outbox row
-- (packages/shard-router DirectoryStore). Either all of it commits or none.

CREATE TABLE shards (
  shard_id    text        PRIMARY KEY CHECK (shard_id ~ '^s[0-9]{1,4}$'),
  dsn_txn     text        NOT NULL,
  dsn_session text        NOT NULL,
  dsn_replica text,
  weight      numeric     NOT NULL DEFAULT 1 CHECK (weight > 0),
  state       text        NOT NULL CHECK (state IN ('active', 'draining', 'spare', 'retired')),
  created_at  timestamptz NOT NULL DEFAULT now(),
  updated_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE shard_map_epoch (
  id         integer     PRIMARY KEY CHECK (id = 1),
  epoch      bigint      NOT NULL,
  changed_at timestamptz NOT NULL
);
INSERT INTO shard_map_epoch (id, epoch, changed_at) VALUES (1, 1, now());

CREATE TABLE tenant_placement (
  tenant_id  text        PRIMARY KEY,
  shard_id   text        NOT NULL REFERENCES shards,
  epoch      bigint      NOT NULL,
  status     text        NOT NULL CHECK (status IN ('active', 'migrating')),
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX tenant_placement_shard_idx ON tenant_placement (shard_id);

CREATE TABLE tenant_override (
  tenant_id  text        PRIMARY KEY,
  shard_id   text        NOT NULL REFERENCES shards,
  reason     text        NOT NULL,
  created_by text        NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE api_key_index (
  key_hash   text        PRIMARY KEY,
  tenant_id  text        NOT NULL,
  revoked_at timestamptz
);
CREATE INDEX api_key_index_tenant_idx ON api_key_index (tenant_id);

CREATE TABLE ring_membership (
  ring_id    text        PRIMARY KEY,
  membership jsonb       NOT NULL,
  addresses  jsonb       NOT NULL DEFAULT '{}',
  epoch      bigint      NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now(),
  CHECK ((membership ->> 'epoch')::bigint = epoch AND membership ->> 'ringId' = ring_id)
);

CREATE TABLE directory_audit (
  id       bigserial   PRIMARY KEY,
  at       timestamptz NOT NULL DEFAULT now(),
  operator text        NOT NULL,
  action   text        NOT NULL,
  epoch    bigint      NOT NULL,
  detail   jsonb       NOT NULL
);

-- ----------------------------------------------------------------- partition helpers (same as the shards', step 3a)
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

-- ------------------------------------------------------------------------------------------------------------ outbox
CREATE SEQUENCE outbox_id_seq;
CREATE TABLE outbox (
  id           bigint      NOT NULL DEFAULT nextval('outbox_id_seq'),
  aggregate_id text        NOT NULL,
  topic        text        NOT NULL,
  msg_key      text        NOT NULL,
  payload      bytea       NOT NULL,
  headers      jsonb       NOT NULL DEFAULT '{}',
  created_at   timestamptz NOT NULL DEFAULT now(),
  attempts     integer     NOT NULL DEFAULT 0,
  published_at timestamptz,
  PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);
ALTER SEQUENCE outbox_id_seq OWNED BY outbox.id;
CREATE TABLE outbox_default PARTITION OF outbox DEFAULT;
SELECT ep_ensure_partitions('outbox', 'day', now() - interval '1 day', now() + interval '7 days');
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;
CREATE INDEX outbox_published_at_idx ON outbox (published_at) WHERE published_at IS NOT NULL;

-- Down Migration
DROP TABLE outbox;
DROP FUNCTION ep_ensure_partitions(text, text, timestamptz, timestamptz);
DROP FUNCTION ep_ensure_partition_for(text, text, timestamptz);
DROP FUNCTION ep_partition_name(text, text, timestamptz);
DROP FUNCTION ep_partition_next(text, timestamptz);
DROP FUNCTION ep_partition_start(text, timestamptz);
DROP TABLE directory_audit;
DROP TABLE ring_membership;
DROP TABLE api_key_index;
DROP TABLE tenant_override;
DROP TABLE tenant_placement;
DROP TABLE shard_map_epoch;
DROP TABLE shards;
