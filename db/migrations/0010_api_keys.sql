-- Up Migration
-- Stage 4 (S4-F8): API keys of the public APIs (ingest-api, query-api), packages/tenant-auth. The key itself is never
-- stored: key_hash = sha256(key) hex. A key resolves to exactly one tenant; revoked keys do not resolve (the services
-- cache answers for AUTH_CACHE_TTL_MS, so a revocation takes effect within it). Seeded by scripts/seed-tenants.sh from
-- API_KEYS (the Stage 1-3 static mapping), including the freshness prober's reserved tenant __probe.
CREATE TABLE api_keys (
  key_hash   text        PRIMARY KEY CHECK (key_hash ~ '^[0-9a-f]{64}$'),
  tenant_id  text        NOT NULL REFERENCES tenants,
  label      text,
  created_at timestamptz NOT NULL DEFAULT now(),
  revoked_at timestamptz
);
CREATE INDEX api_keys_tenant_idx ON api_keys (tenant_id);

-- Down Migration
DROP TABLE api_keys;
