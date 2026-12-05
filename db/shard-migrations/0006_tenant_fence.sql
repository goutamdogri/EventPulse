-- Up Migration
-- Stage 6 (step 6b, S6-F6): storage-level fencing of a tenant being moved, on every shard.
--
--   tenant_fence     one row per tenant fenced on THIS shard:
--                      freezing  the cutover's short write freeze: writes fail with SQLSTATE EP002 (retryable: the
--                                router waits and retries; after the cutover they go to the new shard)
--                      moved     the tenant lives on `moved_to` since map `epoch`: writes fail with EP001 (not
--                                retryable here: the router refreshes its map and retries once on the new shard)
--                    A moved fence stays after the cleanup (a stale router must keep failing loudly here) until the
--                    tenant moves back: that cutover removes it.
--   ep_fence_check   BEFORE INSERT / UPDATE / DELETE, FOR EACH ROW, on every tenant table (registry:
--                    packages/shard-router/src/tenant-tables.ts): one primary-key lookup on a table of a few rows.
--
-- The migrator's own writes on a fenced tenant (the cleanup's deletes on the old shard, a copy onto a shard the
-- tenant once left) set the transaction-local `ep.fence_bypass = on` (set_config(..., true)): nothing else does.

CREATE TABLE tenant_fence (
  tenant_id    text        PRIMARY KEY,
  state        text        NOT NULL CHECK (state IN ('freezing', 'moved')),
  moved_to     text,
  epoch        bigint      NOT NULL,
  migration_id text        NOT NULL,
  at           timestamptz NOT NULL DEFAULT now(),
  CHECK (state = 'freezing' OR moved_to IS NOT NULL)
);

CREATE FUNCTION ep_fence_check() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  r record;
  f record;
BEGIN
  IF TG_OP = 'DELETE' THEN r := OLD; ELSE r := NEW; END IF;
  IF r.tenant_id IS NOT NULL AND coalesce(current_setting('ep.fence_bypass', true), '') <> 'on' THEN
    SELECT state, moved_to, epoch INTO f FROM tenant_fence WHERE tenant_id = r.tenant_id;
    IF FOUND THEN
      IF f.state = 'moved' THEN
        RAISE EXCEPTION 'tenant % moved to shard % (map epoch %)', r.tenant_id, f.moved_to, f.epoch
          USING ERRCODE = 'EP001', DETAIL = json_build_object('tenant_id', r.tenant_id, 'moved_to', f.moved_to, 'epoch', f.epoch)::text,
                HINT = 'refresh the shard map and retry on the new shard';
      ELSE
        RAISE EXCEPTION 'tenant % is frozen for a cutover', r.tenant_id
          USING ERRCODE = 'EP002', DETAIL = json_build_object('tenant_id', r.tenant_id, 'epoch', f.epoch)::text,
                HINT = 'retry shortly';
      END IF;
    END IF;
  END IF;
  IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
  RETURN NEW;
END
$$;

CREATE TRIGGER ep_fence BEFORE INSERT OR UPDATE OR DELETE ON tenants FOR EACH ROW EXECUTE FUNCTION ep_fence_check();
CREATE TRIGGER ep_fence BEFORE INSERT OR UPDATE OR DELETE ON tenant_config FOR EACH ROW EXECUTE FUNCTION ep_fence_check();
CREATE TRIGGER ep_fence BEFORE INSERT OR UPDATE OR DELETE ON tenant_limits FOR EACH ROW EXECUTE FUNCTION ep_fence_check();
CREATE TRIGGER ep_fence BEFORE INSERT OR UPDATE OR DELETE ON webhook_endpoints FOR EACH ROW EXECUTE FUNCTION ep_fence_check();
CREATE TRIGGER ep_fence BEFORE INSERT OR UPDATE OR DELETE ON api_keys FOR EACH ROW EXECUTE FUNCTION ep_fence_check();
CREATE TRIGGER ep_fence BEFORE INSERT OR UPDATE OR DELETE ON rules FOR EACH ROW EXECUTE FUNCTION ep_fence_check();
CREATE TRIGGER ep_fence BEFORE INSERT OR UPDATE OR DELETE ON alerts FOR EACH ROW EXECUTE FUNCTION ep_fence_check();
CREATE TRIGGER ep_fence BEFORE INSERT OR UPDATE OR DELETE ON alert_transitions FOR EACH ROW EXECUTE FUNCTION ep_fence_check();
CREATE TRIGGER ep_fence BEFORE INSERT OR UPDATE OR DELETE ON actions FOR EACH ROW EXECUTE FUNCTION ep_fence_check();
CREATE TRIGGER ep_fence BEFORE INSERT OR UPDATE OR DELETE ON action_log FOR EACH ROW EXECUTE FUNCTION ep_fence_check();
CREATE TRIGGER ep_fence BEFORE INSERT OR UPDATE OR DELETE ON endpoint_breaker_state FOR EACH ROW EXECUTE FUNCTION ep_fence_check();
CREATE TRIGGER ep_fence BEFORE INSERT OR UPDATE OR DELETE ON webhook_security_audit FOR EACH ROW EXECUTE FUNCTION ep_fence_check();

-- Down Migration
DROP TRIGGER ep_fence ON tenants;
DROP TRIGGER ep_fence ON tenant_config;
DROP TRIGGER ep_fence ON tenant_limits;
DROP TRIGGER ep_fence ON webhook_endpoints;
DROP TRIGGER ep_fence ON api_keys;
DROP TRIGGER ep_fence ON rules;
DROP TRIGGER ep_fence ON alerts;
DROP TRIGGER ep_fence ON alert_transitions;
DROP TRIGGER ep_fence ON actions;
DROP TRIGGER ep_fence ON action_log;
DROP TRIGGER ep_fence ON endpoint_breaker_state;
DROP TRIGGER ep_fence ON webhook_security_audit;
DROP FUNCTION ep_fence_check();
DROP TABLE tenant_fence;
