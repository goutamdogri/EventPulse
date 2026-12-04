-- Up Migration
-- Stage 6 (step 2a, S6-F2): replication heartbeat. One row, rewritten every second on the primary
-- (packages/pg HeartbeatWriter, run by admin-api: HEARTBEAT_INTERVAL_MS). Read on the replica, now() - ts is how stale
-- the replica is (an upper bound: it includes up to one heartbeat interval). Unlike pg_last_xact_replay_timestamp(),
-- it keeps meaning something when nothing else is written. Read by packages/pg ReplicaLagProbe (the read router's
-- lag, step 2b) and by the exporters (ep heartbeat age per node, alert ReplicaLagHigh).
CREATE TABLE replication_heartbeat (
  id      integer     PRIMARY KEY CHECK (id = 1),
  ts      timestamptz NOT NULL DEFAULT now(),
  writer  text        NOT NULL DEFAULT 'migration'
);
INSERT INTO replication_heartbeat (id) VALUES (1);

-- Down Migration
DROP TABLE replication_heartbeat;
