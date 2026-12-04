-- Up Migration
-- Stage 6 (step 3a, S6-F1): the pre-partitioning copy kept by 0020 while the step's tests ran.
DROP TABLE IF EXISTS dlq_meta_legacy;

-- Down Migration
-- Nothing to restore: 0020's down migration rebuilds the plain table from the partitioned data.
SELECT 1;
