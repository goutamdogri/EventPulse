-- Up Migration
-- Stage 6 (step 3a, S6-F1): the pre-partitioning copies kept by 0002 while the step's tests ran (row counts and
-- checksums were compared before and after the conversion, and every suite passed on the partitioned tables).
DROP TABLE IF EXISTS outbox_legacy;
DROP TABLE IF EXISTS alert_transitions_legacy;
DROP TABLE IF EXISTS action_log_legacy;
DROP TABLE IF EXISTS webhook_security_audit_legacy;

-- Down Migration
-- Nothing to restore: 0002's down migration rebuilds the plain tables from the partitioned data.
SELECT 1;
