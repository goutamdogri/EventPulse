-- Up Migration
-- Stage 5 (S5-F9, step 10): webhook SSRF audit log and signing-secret rotation.
--
-- webhook_security_audit: one row per blocked destination.
--   stage register   admin-api endpoint create / update (the URL, or what its host resolved to)
--   stage connect    the notifier's socket lookup (the address DNS gives at connect time: DNS rebinding)
--   stage redirect   a redirect's Location, or what its host resolved to
-- url is stored without its query string. reason: the guard's label (loopback, private, metadata, unresolvable, ...).
--
-- Secret rotation (POST .../endpoints/:id/rotate-secret):
--   secret_enc            the current secret: every webhook is signed with it
--   secret_next_enc       the new secret during the overlap: webhooks carry a v1= signature for each
--   secret_rotated_at     when the rotation happened
--   secret_overlap_until  end of the overlap (rotated_at + WEBHOOK_SECRET_OVERLAP, fixed by admin-api at rotation so
--                         the notifier needs no copy of the setting). After it the next secret replaces the current
--                         one, lazily: whoever reads the row next (notifier load, admin-api rotate) promotes it.
CREATE TABLE webhook_security_audit (
  id           bigserial   PRIMARY KEY,
  at           timestamptz NOT NULL DEFAULT now(),
  tenant_id    text,
  endpoint_id  text,
  stage        text        NOT NULL CHECK (stage IN ('register', 'connect', 'redirect')),
  url          text        NOT NULL,
  resolved_ips text[]      NOT NULL DEFAULT '{}',
  reason       text        NOT NULL
);
CREATE INDEX webhook_security_audit_tenant_idx ON webhook_security_audit (tenant_id, at DESC);
CREATE INDEX webhook_security_audit_at_idx ON webhook_security_audit (at);

ALTER TABLE webhook_endpoints
  ADD COLUMN secret_next_enc      bytea,
  ADD COLUMN secret_rotated_at    timestamptz,
  ADD COLUMN secret_overlap_until timestamptz,
  ADD CONSTRAINT webhook_endpoints_secret_next_chk CHECK ((secret_next_enc IS NULL) = (secret_overlap_until IS NULL));

-- Down Migration
ALTER TABLE webhook_endpoints
  DROP CONSTRAINT webhook_endpoints_secret_next_chk,
  DROP COLUMN secret_overlap_until,
  DROP COLUMN secret_rotated_at,
  DROP COLUMN secret_next_enc;
DROP TABLE webhook_security_audit;
