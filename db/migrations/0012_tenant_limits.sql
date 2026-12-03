-- Up Migration
-- Stage 5 (S5-F6, S5-F1): per-tenant limits, and ONE version for everything the admin API changes about a tenant.
--
-- tenants.config_version: bumped by EVERY admin write of the tenant (config, limits, rule, endpoint, API key), in the
-- same transaction, once per config.changed event. It is the `version` of config.changed from Stage 5 on, so
-- "apply if version > mine" works across all kinds, and the cache (cfg:{tenant}, S5-F5) compares against it. It
-- STARTS at the tenant's current tenant_config.version: before Stage 5 that was the published version, and a consumer
-- that already applied version N must not ignore the next event because it says 1.
--
-- tenant_limits: one row per tenant that has its own limits; tenants without a row use the defaults in
-- packages/tenant-config (DEFAULT_TENANT_LIMITS). `version` is the row's own version (If-Match / ETag of
-- /limits). Bounds are repeated here so no writer can store limits the enforcement code cannot handle.
ALTER TABLE tenants ADD COLUMN config_version bigint NOT NULL DEFAULT 0 CHECK (config_version >= 0);
UPDATE tenants t SET config_version = c.version FROM tenant_config c WHERE c.tenant_id = t.tenant_id;

CREATE TABLE tenant_limits (
  tenant_id           text          PRIMARY KEY REFERENCES tenants,
  rate_per_s          numeric(12,3) NOT NULL CHECK (rate_per_s > 0 AND rate_per_s <= 1000000),
  burst               integer       NOT NULL CHECK (burst >= 1 AND burst >= ceil(rate_per_s)),
  max_payload_bytes   integer       NOT NULL CHECK (max_payload_bytes BETWEEN 256 AND 1048576),
  -- Step 7 (S5-F10): per-tenant in-flight requests at one ingest node.
  max_inflight        integer       NOT NULL DEFAULT 64  CHECK (max_inflight BETWEEN 1 AND 10000),
  -- Step 9a (S5-F8): outbound actions per minute (alert storms) and concurrent webhook deliveries.
  action_rate_per_min integer       NOT NULL DEFAULT 60  CHECK (action_rate_per_min BETWEEN 1 AND 100000),
  action_concurrency  integer       NOT NULL DEFAULT 4   CHECK (action_concurrency BETWEEN 1 AND 256),
  max_rules           integer       NOT NULL DEFAULT 100 CHECK (max_rules BETWEEN 0 AND 10000),
  version             bigint        NOT NULL DEFAULT 1 CHECK (version >= 1),
  updated_at          timestamptz   NOT NULL DEFAULT now()
);

-- tenant_config.config.rate_limit_per_s (Stage 3, never enforced) moves to tenant_limits.rate_per_s, burst = 2 x rate
-- (other columns: the defaults above; max_payload_bytes 65536 = ingest-api's BODY_LIMIT default). The key is removed
-- from the stored documents; the DTO now rejects it with a message pointing at /limits.
INSERT INTO tenant_limits (tenant_id, rate_per_s, burst, max_payload_bytes)
SELECT tenant_id, (config->>'rate_limit_per_s')::numeric, 2 * ceil((config->>'rate_limit_per_s')::numeric)::int, 65536
FROM tenant_config
WHERE jsonb_typeof(config->'rate_limit_per_s') = 'number' AND (config->>'rate_limit_per_s')::numeric > 0
ON CONFLICT (tenant_id) DO NOTHING;
UPDATE tenant_config SET config = config - 'rate_limit_per_s' WHERE config ? 'rate_limit_per_s';

-- Down Migration
DROP TABLE tenant_limits;
ALTER TABLE tenants DROP COLUMN config_version;
