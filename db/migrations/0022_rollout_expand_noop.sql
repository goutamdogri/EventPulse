-- Up Migration
-- Stage 7 step 9 (S7-F5): a no-op EXPAND migration, so the first `make rollout-audit COMPONENT=all ACTION=upgrade`
-- to a version that contains it proves the hook order under load: ep-jobs' migrate-core (a pre-upgrade hook) runs
-- and finishes before any new app pod starts, while the old pods keep serving. COMMENT ON takes a SHARE UPDATE
-- EXCLUSIVE lock: it never blocks reads or writes of the table.
COMMENT ON TABLE tenants IS 'EventPulse tenants (rollout drill: migration 0022 ran)';

-- Down Migration
COMMENT ON TABLE tenants IS NULL;
