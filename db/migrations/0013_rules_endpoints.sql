-- Up Migration
-- Stage 5 (S5-F6): webhook endpoints and rules, written by services/admin-api (transaction + outbox, kind endpoint /
-- rule), read by the rule engine (S5-F7) and the notifier (S5-F8).
--
-- Soft delete (deleted_at) for both: the rule engine and the notifier learn about a delete from config.changed and
-- may still have alerts / actions that reference the row, so it must stay resolvable. Deleted rows are never
-- returned by the admin API and never count against max_rules.
--
-- secret_enc: the endpoint's signing secret, AES-256-GCM with WEBHOOK_SECRET_KEY (packages/webhook-signing). The
-- plain secret is returned ONCE, in the create response. Step 10 adds rotation columns.
CREATE TABLE webhook_endpoints (
  endpoint_id     text        PRIMARY KEY CHECK (endpoint_id ~ '^e_[0-9A-HJKMNP-TV-Z]{26}$'),
  tenant_id       text        NOT NULL REFERENCES tenants,
  url             text        NOT NULL CHECK (length(url) BETWEEN 8 AND 2048),
  description     text        CHECK (length(description) <= 256),
  enabled         boolean     NOT NULL DEFAULT true,
  secret_enc      bytea       NOT NULL,
  max_concurrency integer     NOT NULL DEFAULT 2    CHECK (max_concurrency BETWEEN 1 AND 32),
  timeout_ms      integer     NOT NULL DEFAULT 5000 CHECK (timeout_ms BETWEEN 100 AND 15000),
  version         bigint      NOT NULL DEFAULT 1    CHECK (version >= 1),
  created_at      timestamptz NOT NULL DEFAULT now(),
  updated_at      timestamptz NOT NULL DEFAULT now(),
  deleted_at      timestamptz
);
CREATE INDEX endpoints_tenant_idx ON webhook_endpoints (tenant_id) WHERE deleted_at IS NULL;

-- definition: the whole rule as validated and normalized by packages/rules (parseRule), defaults filled in. The
-- columns next to it are what the admin API and the rule engine filter on without parsing JSON.
CREATE TABLE rules (
  rule_id     text        PRIMARY KEY CHECK (rule_id ~ '^r_[0-9A-HJKMNP-TV-Z]{26}$'),
  tenant_id   text        NOT NULL REFERENCES tenants,
  endpoint_id text        NOT NULL REFERENCES webhook_endpoints,
  definition  jsonb       NOT NULL,
  enabled     boolean     NOT NULL DEFAULT true,
  version     bigint      NOT NULL DEFAULT 1 CHECK (version >= 1),
  created_at  timestamptz NOT NULL DEFAULT now(),
  updated_at  timestamptz NOT NULL DEFAULT now(),
  deleted_at  timestamptz
);
CREATE INDEX rules_tenant_idx ON rules (tenant_id) WHERE deleted_at IS NULL;
-- "Which enabled rules use this endpoint?" (endpoint delete: 409 or disable them with ?force=true).
CREATE INDEX rules_endpoint_idx ON rules (endpoint_id) WHERE deleted_at IS NULL;

-- Down Migration
DROP TABLE rules;
DROP TABLE webhook_endpoints;
