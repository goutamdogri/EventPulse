-- Up Migration
-- Stage 6 (step 7a, S6-F7): hot-tenant salting.
--
--   hot_tenants     tenants whose events.raw key is salted: key = tenant:bucket, bucket = murmur3(event_id) mod buckets
--                   (packages/kafka-config saltBucket). source: auto (the detector in services/tenant-migrator) or
--                   manual (an operator, PUT /v1/admin/tenants/:id/salting). The detector never changes or removes a
--                   manual row. epoch = the shard_map_epoch of the change (every change is a directory change:
--                   epoch bump, directory_audit, config.changed kind=hot_list).
--   leader_lease    single-leader leases in the directory (PgBouncer transaction mode allows no session advisory
--                   lock): the hot detector runs only on the tenant-migrator that holds 'hot-detector'. token goes up
--                   at every new holder, so a paused old leader's writes can be told apart.
CREATE TABLE hot_tenants (
  tenant_id text        PRIMARY KEY,
  buckets   int         NOT NULL CHECK (buckets IN (1, 2, 4, 8, 16, 32)),
  source    text        NOT NULL CHECK (source IN ('auto', 'manual')),
  since     timestamptz NOT NULL DEFAULT now(),
  epoch     bigint      NOT NULL,
  reason    jsonb       NOT NULL DEFAULT '{}'
);

CREATE TABLE leader_lease (
  name   text        PRIMARY KEY,
  owner  text        NOT NULL,
  until  timestamptz NOT NULL,
  token  bigint      NOT NULL DEFAULT 1
);

-- Down Migration
DROP TABLE leader_lease;
DROP TABLE hot_tenants;
