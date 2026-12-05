-- Up Migration
-- Stage 6 (step 6a, S6-F6): change capture for tenant migrations, on every shard.
--
--   migration_capture    the tenants being migrated FROM this shard (the migrator inserts the tenant before it takes
--                        its copy snapshot, so nothing written during the copy can be missed)
--   migration_changelog  one row per change of a captured tenant's row: table, primary key, op. Written by the trigger
--                        IN THE SAME TRANSACTION as the change: a committed change always has its changelog row
--   ep_capture_change()  AFTER INSERT / UPDATE / DELETE, FOR EACH ROW, on every tenant table (the list and the
--                        primary keys are packages/shard-router/src/tenant-tables.ts; tests/sharding checks this
--                        migration agrees with it). Arguments: the table (a partition's trigger reports the parent
--                        name, not the partition's), then the primary key columns.
--
-- Fast path for every other tenant: one primary-key EXISTS on migration_capture, a table of a few rows. The catch-up
-- (services/tenant-migrator) re-reads the CURRENT source row of each changelog key, so the changelog stores keys only:
-- re-applying it is idempotent and order-safe.

CREATE TABLE migration_capture (
  tenant_id    text        PRIMARY KEY,
  migration_id text        NOT NULL,
  since        timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE migration_changelog (
  seq       bigserial   PRIMARY KEY,
  tenant_id text        NOT NULL,
  tbl       text        NOT NULL,
  pk        jsonb       NOT NULL,
  op        char(1)     NOT NULL CHECK (op IN ('I', 'U', 'D')),
  at        timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX migration_changelog_tenant_idx ON migration_changelog (tenant_id, seq);

CREATE FUNCTION ep_capture_change() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  r record;
  pk jsonb := '{}';
  i integer;
BEGIN
  IF TG_OP = 'DELETE' THEN r := OLD; ELSE r := NEW; END IF;
  IF r.tenant_id IS NULL OR NOT EXISTS (SELECT 1 FROM migration_capture WHERE tenant_id = r.tenant_id) THEN
    RETURN NULL;
  END IF;
  FOR i IN 1 .. TG_NARGS - 1 LOOP
    pk := pk || jsonb_build_object(TG_ARGV[i], to_jsonb(r) -> TG_ARGV[i]);
  END LOOP;
  INSERT INTO migration_changelog (tenant_id, tbl, pk, op) VALUES (r.tenant_id, TG_ARGV[0], pk, left(TG_OP, 1));
  -- an UPDATE that moved a row to another tenant: the old tenant's row is gone too
  IF TG_OP = 'UPDATE' AND OLD.tenant_id IS DISTINCT FROM NEW.tenant_id AND EXISTS (SELECT 1 FROM migration_capture WHERE tenant_id = OLD.tenant_id) THEN
    INSERT INTO migration_changelog (tenant_id, tbl, pk, op) VALUES (OLD.tenant_id, TG_ARGV[0], pk, 'D');
  END IF;
  RETURN NULL;
END
$$;

CREATE TRIGGER ep_capture AFTER INSERT OR UPDATE OR DELETE ON tenants FOR EACH ROW EXECUTE FUNCTION ep_capture_change('tenants', 'tenant_id');
CREATE TRIGGER ep_capture AFTER INSERT OR UPDATE OR DELETE ON tenant_config FOR EACH ROW EXECUTE FUNCTION ep_capture_change('tenant_config', 'tenant_id');
CREATE TRIGGER ep_capture AFTER INSERT OR UPDATE OR DELETE ON tenant_limits FOR EACH ROW EXECUTE FUNCTION ep_capture_change('tenant_limits', 'tenant_id');
CREATE TRIGGER ep_capture AFTER INSERT OR UPDATE OR DELETE ON webhook_endpoints FOR EACH ROW EXECUTE FUNCTION ep_capture_change('webhook_endpoints', 'endpoint_id');
CREATE TRIGGER ep_capture AFTER INSERT OR UPDATE OR DELETE ON api_keys FOR EACH ROW EXECUTE FUNCTION ep_capture_change('api_keys', 'key_hash');
CREATE TRIGGER ep_capture AFTER INSERT OR UPDATE OR DELETE ON rules FOR EACH ROW EXECUTE FUNCTION ep_capture_change('rules', 'rule_id');
CREATE TRIGGER ep_capture AFTER INSERT OR UPDATE OR DELETE ON alerts FOR EACH ROW EXECUTE FUNCTION ep_capture_change('alerts', 'rule_id', 'alert_key');
CREATE TRIGGER ep_capture AFTER INSERT OR UPDATE OR DELETE ON alert_transitions FOR EACH ROW EXECUTE FUNCTION ep_capture_change('alert_transitions', 'rule_id', 'alert_id', 'seq', 'window_start');
CREATE TRIGGER ep_capture AFTER INSERT OR UPDATE OR DELETE ON actions FOR EACH ROW EXECUTE FUNCTION ep_capture_change('actions', 'action_id');
CREATE TRIGGER ep_capture AFTER INSERT OR UPDATE OR DELETE ON action_log FOR EACH ROW EXECUTE FUNCTION ep_capture_change('action_log', 'idempotency_key', 'window_start');
CREATE TRIGGER ep_capture AFTER INSERT OR UPDATE OR DELETE ON endpoint_breaker_state FOR EACH ROW EXECUTE FUNCTION ep_capture_change('endpoint_breaker_state', 'endpoint_id', 'instance');
CREATE TRIGGER ep_capture AFTER INSERT OR UPDATE OR DELETE ON webhook_security_audit FOR EACH ROW EXECUTE FUNCTION ep_capture_change('webhook_security_audit', 'id', 'at');

-- Down Migration
DROP TRIGGER ep_capture ON tenants;
DROP TRIGGER ep_capture ON tenant_config;
DROP TRIGGER ep_capture ON tenant_limits;
DROP TRIGGER ep_capture ON webhook_endpoints;
DROP TRIGGER ep_capture ON api_keys;
DROP TRIGGER ep_capture ON rules;
DROP TRIGGER ep_capture ON alerts;
DROP TRIGGER ep_capture ON alert_transitions;
DROP TRIGGER ep_capture ON actions;
DROP TRIGGER ep_capture ON action_log;
DROP TRIGGER ep_capture ON endpoint_breaker_state;
DROP TRIGGER ep_capture ON webhook_security_audit;
DROP FUNCTION ep_capture_change();
DROP TABLE migration_changelog;
DROP TABLE migration_capture;
