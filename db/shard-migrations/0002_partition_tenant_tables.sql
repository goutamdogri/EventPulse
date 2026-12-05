-- Up Migration
-- Stage 6 (step 3a, S6-F1): range-partition the growing tenant tables by time, on every shard.
--
--   table                   partition key   granularity  why this key
--   outbox                  created_at      day          retention by published day (step 3b); nothing dedups on it
--   alert_transitions       window_start    month        DETERMINISTIC: the primary key dedups replayed transitions
--                                                        (INSERT ... ON CONFLICT DO NOTHING); created_at = now() would
--                                                        put a replay into another row, window_start is the same
--   action_log              window_start    month        DETERMINISTIC (new column: the action's window start, from the
--                                                        action record): the primary key IS the notifier's dedup
--   webhook_security_audit  at              month        an append-only log; nothing dedups on it
--
-- A unique constraint of a partitioned table must contain the partition key, so every dedup key gains a column that is
-- a pure function of the record: the same record always lands in the same partition and hits the same unique row
-- (ADR 0022). Each table also gets a DEFAULT partition: a write whose period has no partition yet (the maintenance job
-- of step 3b was down) still succeeds, and step 3b moves those rows out.
--
-- Conversion: one locked transaction per table (the old table is renamed <t>_legacy, a partitioned <t> is created with
-- a partition for every period that has rows plus a window around today, the rows are copied, the sequences are kept).
-- Fine for the sizes here (hundreds of rows); the online, batched method for large tables is in ADR 0022. The
-- <t>_legacy tables are dropped by 0003 once the step's tests pass. ep_* helper functions are shared with
-- db/migrations/0020 (core) and partition-maint (step 3b).

-- ---------------------------------------------------------------------------------------------------------- helpers
CREATE OR REPLACE FUNCTION ep_partition_start(granularity text, t timestamptz) RETURNS timestamptz
LANGUAGE sql STABLE AS $$
  SELECT date_trunc(CASE granularity WHEN 'day' THEN 'day' WHEN 'month' THEN 'month' END, t, 'UTC')
$$;

CREATE OR REPLACE FUNCTION ep_partition_next(granularity text, lo timestamptz) RETURNS timestamptz
LANGUAGE sql STABLE AS $$
  SELECT ((lo AT TIME ZONE 'UTC') + CASE granularity WHEN 'day' THEN interval '1 day' ELSE interval '1 month' END) AT TIME ZONE 'UTC'
$$;

CREATE OR REPLACE FUNCTION ep_partition_name(parent text, granularity text, lo timestamptz) RETURNS text
LANGUAGE sql STABLE AS $$
  SELECT parent || '_p' || to_char(lo AT TIME ZONE 'UTC', CASE granularity WHEN 'day' THEN 'YYYYMMDD' ELSE 'YYYYMM' END)
$$;

-- The partition of `parent` that contains t (created if missing). Returns 1 if created, 0 if it existed.
CREATE OR REPLACE FUNCTION ep_ensure_partition_for(parent text, granularity text, t timestamptz) RETURNS integer
LANGUAGE plpgsql AS $$
DECLARE
  lo timestamptz := ep_partition_start(granularity, t);
  name text := ep_partition_name(parent, granularity, lo);
BEGIN
  IF granularity NOT IN ('day', 'month') THEN RAISE EXCEPTION 'ep_ensure_partition_for: granularity % (day | month)', granularity; END IF;
  IF to_regclass(name) IS NOT NULL THEN RETURN 0; END IF;
  EXECUTE format('CREATE TABLE %I PARTITION OF %I FOR VALUES FROM (%L) TO (%L)', name, parent, lo, ep_partition_next(granularity, lo));
  RETURN 1;
END
$$;

-- Every partition covering [from_ts, to_ts] (created if missing). Returns how many were created.
CREATE OR REPLACE FUNCTION ep_ensure_partitions(parent text, granularity text, from_ts timestamptz, to_ts timestamptz) RETURNS integer
LANGUAGE plpgsql AS $$
DECLARE
  lo timestamptz := ep_partition_start(granularity, from_ts);
  n integer := 0;
BEGIN
  WHILE lo <= to_ts LOOP
    n := n + ep_ensure_partition_for(parent, granularity, lo);
    lo := ep_partition_next(granularity, lo);
  END LOOP;
  RETURN n;
END
$$;

-- ------------------------------------------------------------------------------------------------------------ outbox
LOCK TABLE outbox IN ACCESS EXCLUSIVE MODE;
ALTER TABLE outbox RENAME TO outbox_legacy;
ALTER INDEX outbox_pkey RENAME TO outbox_legacy_pkey;
ALTER INDEX outbox_unpublished_idx RENAME TO outbox_legacy_unpublished_idx;
ALTER INDEX outbox_published_at_idx RENAME TO outbox_legacy_published_at_idx;

CREATE TABLE outbox (
  id           bigint      NOT NULL DEFAULT nextval('outbox_id_seq'),
  aggregate_id text        NOT NULL,
  topic        text        NOT NULL,
  msg_key      text        NOT NULL,
  payload      bytea       NOT NULL,
  headers      jsonb       NOT NULL DEFAULT '{}',
  created_at   timestamptz NOT NULL DEFAULT now(),
  attempts     integer     NOT NULL DEFAULT 0,
  published_at timestamptz,
  PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);
ALTER SEQUENCE outbox_id_seq OWNED BY outbox.id;
CREATE TABLE outbox_default PARTITION OF outbox DEFAULT;
SELECT ep_ensure_partition_for('outbox', 'day', d) FROM (SELECT DISTINCT created_at AS d FROM outbox_legacy) s;
SELECT ep_ensure_partitions('outbox', 'day', now() - interval '1 day', now() + interval '7 days');
INSERT INTO outbox SELECT id, aggregate_id, topic, msg_key, payload, headers, created_at, attempts, published_at FROM outbox_legacy;
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;
CREATE INDEX outbox_published_at_idx ON outbox (published_at) WHERE published_at IS NOT NULL;

-- ------------------------------------------------------------------------------------------------- alert_transitions
LOCK TABLE alert_transitions IN ACCESS EXCLUSIVE MODE;
ALTER TABLE alert_transitions RENAME TO alert_transitions_legacy;
ALTER INDEX alert_transitions_pkey RENAME TO alert_transitions_legacy_pkey;
ALTER INDEX alert_transitions_tenant_idx RENAME TO alert_transitions_legacy_tenant_idx;
ALTER TABLE alert_transitions_legacy RENAME CONSTRAINT alert_transitions_transition_check TO alert_transitions_legacy_transition_check;

CREATE TABLE alert_transitions (
  rule_id      text             NOT NULL,
  alert_id     text             NOT NULL,
  seq          integer          NOT NULL,
  transition   text             NOT NULL CONSTRAINT alert_transitions_transition_check
                                CHECK (transition = ANY (ARRAY['PENDING', 'PENDING_CANCELLED', 'FIRING', 'RESOLVED'])),
  tenant_id    text             NOT NULL,
  window_start timestamptz      NOT NULL,
  window_end   timestamptz      NOT NULL,
  value        double precision,
  threshold    double precision,
  reason       text,
  created_at   timestamptz      NOT NULL DEFAULT now(),
  PRIMARY KEY (rule_id, alert_id, seq, window_start)
) PARTITION BY RANGE (window_start);
CREATE TABLE alert_transitions_default PARTITION OF alert_transitions DEFAULT;
SELECT ep_ensure_partition_for('alert_transitions', 'month', d) FROM (SELECT DISTINCT window_start AS d FROM alert_transitions_legacy) s;
SELECT ep_ensure_partitions('alert_transitions', 'month', now() - interval '1 month', now() + interval '3 months');
INSERT INTO alert_transitions SELECT rule_id, alert_id, seq, transition, tenant_id, window_start, window_end, value, threshold, reason, created_at FROM alert_transitions_legacy;
CREATE INDEX alert_transitions_tenant_idx ON alert_transitions (tenant_id, created_at);

-- -------------------------------------------------------------------------------------------------------- action_log
LOCK TABLE action_log IN ACCESS EXCLUSIVE MODE;
ALTER TABLE action_log RENAME TO action_log_legacy;
ALTER INDEX action_log_pkey RENAME TO action_log_legacy_pkey;
ALTER INDEX action_log_endpoint_idx RENAME TO action_log_legacy_endpoint_idx;
ALTER TABLE action_log_legacy RENAME CONSTRAINT action_log_status_check TO action_log_legacy_status_check;

CREATE TABLE action_log (
  idempotency_key  text        NOT NULL,
  window_start     timestamptz NOT NULL,  -- the action's window start (ActionRecord.window.start): deterministic
  action_id        text        NOT NULL,
  endpoint_id      text        NOT NULL,
  tenant_id        text        NOT NULL,
  status           text        NOT NULL CONSTRAINT action_log_status_check
                               CHECK (status = ANY (ARRAY['delivering', 'retrying', 'delivered', 'failed', 'dlq'])),
  attempts         integer     NOT NULL DEFAULT 0,
  last_status_code integer,
  last_error       text,
  first_attempt_at timestamptz,
  delivered_at     timestamptz,
  updated_at       timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (idempotency_key, window_start)
) PARTITION BY RANGE (window_start);
CREATE TABLE action_log_default PARTITION OF action_log DEFAULT;
-- the window of an existing row: from its action (actions.payload is the ActionRecord), else its first attempt
CREATE TEMP TABLE action_log_windows ON COMMIT DROP AS
  SELECT l.idempotency_key,
         coalesce(to_timestamp((a.payload -> 'window' ->> 'start')::bigint / 1000.0), l.first_attempt_at, l.updated_at) AS window_start
    FROM action_log_legacy l LEFT JOIN actions a USING (idempotency_key);
SELECT ep_ensure_partition_for('action_log', 'month', d) FROM (SELECT DISTINCT window_start AS d FROM action_log_windows) s;
SELECT ep_ensure_partitions('action_log', 'month', now() - interval '1 month', now() + interval '3 months');
INSERT INTO action_log (idempotency_key, window_start, action_id, endpoint_id, tenant_id, status, attempts, last_status_code, last_error, first_attempt_at, delivered_at, updated_at)
  SELECT l.idempotency_key, w.window_start, l.action_id, l.endpoint_id, l.tenant_id, l.status, l.attempts, l.last_status_code, l.last_error, l.first_attempt_at, l.delivered_at, l.updated_at
    FROM action_log_legacy l JOIN action_log_windows w USING (idempotency_key);
CREATE INDEX action_log_endpoint_idx ON action_log (endpoint_id, updated_at);
-- the dedup lookup by key alone (isDelivered, admin views) without scanning every partition's primary key range
CREATE INDEX action_log_key_idx ON action_log (idempotency_key);

-- -------------------------------------------------------------------------------------------- webhook_security_audit
LOCK TABLE webhook_security_audit IN ACCESS EXCLUSIVE MODE;
ALTER TABLE webhook_security_audit RENAME TO webhook_security_audit_legacy;
ALTER INDEX webhook_security_audit_pkey RENAME TO webhook_security_audit_legacy_pkey;
ALTER INDEX webhook_security_audit_tenant_idx RENAME TO webhook_security_audit_legacy_tenant_idx;
ALTER INDEX webhook_security_audit_at_idx RENAME TO webhook_security_audit_legacy_at_idx;
ALTER TABLE webhook_security_audit_legacy RENAME CONSTRAINT webhook_security_audit_stage_check TO webhook_security_audit_legacy_stage_check;

CREATE TABLE webhook_security_audit (
  id           bigint      NOT NULL DEFAULT nextval('webhook_security_audit_id_seq'),
  at           timestamptz NOT NULL DEFAULT now(),
  tenant_id    text,
  endpoint_id  text,
  stage        text        NOT NULL CONSTRAINT webhook_security_audit_stage_check
                           CHECK (stage = ANY (ARRAY['register', 'connect', 'redirect'])),
  url          text        NOT NULL,
  resolved_ips text[]      NOT NULL DEFAULT '{}',
  reason       text        NOT NULL,
  PRIMARY KEY (id, at)
) PARTITION BY RANGE (at);
ALTER SEQUENCE webhook_security_audit_id_seq OWNED BY webhook_security_audit.id;
CREATE TABLE webhook_security_audit_default PARTITION OF webhook_security_audit DEFAULT;
SELECT ep_ensure_partition_for('webhook_security_audit', 'month', d) FROM (SELECT DISTINCT at AS d FROM webhook_security_audit_legacy) s;
SELECT ep_ensure_partitions('webhook_security_audit', 'month', now() - interval '1 month', now() + interval '3 months');
INSERT INTO webhook_security_audit SELECT id, at, tenant_id, endpoint_id, stage, url, resolved_ips, reason FROM webhook_security_audit_legacy;
CREATE INDEX webhook_security_audit_tenant_idx ON webhook_security_audit (tenant_id, at DESC);
CREATE INDEX webhook_security_audit_at_idx ON webhook_security_audit (at);

-- Down Migration
-- Back to the plain tables (the legacy copies, if 0003 has not dropped them yet, are not used: rebuilt from the
-- partitioned data, so a down after new writes keeps them).
DO $$
DECLARE t text;
BEGIN
  FOREACH t IN ARRAY ARRAY['outbox', 'alert_transitions', 'action_log', 'webhook_security_audit'] LOOP
    IF to_regclass(t || '_legacy') IS NOT NULL THEN EXECUTE format('DROP TABLE %I', t || '_legacy'); END IF;
  END LOOP;
END $$;
CREATE TABLE outbox_plain (LIKE outbox INCLUDING DEFAULTS);
INSERT INTO outbox_plain SELECT * FROM outbox;
ALTER SEQUENCE outbox_id_seq OWNED BY outbox_plain.id;
DROP TABLE outbox;
ALTER TABLE outbox_plain RENAME TO outbox;
ALTER TABLE outbox ADD PRIMARY KEY (id);
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;
CREATE INDEX outbox_published_at_idx ON outbox (published_at) WHERE published_at IS NOT NULL;

CREATE TABLE alert_transitions_plain (LIKE alert_transitions INCLUDING DEFAULTS INCLUDING CONSTRAINTS);
INSERT INTO alert_transitions_plain SELECT * FROM alert_transitions;
DROP TABLE alert_transitions;
ALTER TABLE alert_transitions_plain RENAME TO alert_transitions;
ALTER TABLE alert_transitions ADD PRIMARY KEY (rule_id, alert_id, seq);
CREATE INDEX alert_transitions_tenant_idx ON alert_transitions (tenant_id, created_at);

CREATE TABLE action_log_plain (LIKE action_log INCLUDING DEFAULTS INCLUDING CONSTRAINTS);
INSERT INTO action_log_plain SELECT * FROM action_log;
DROP TABLE action_log;
ALTER TABLE action_log_plain RENAME TO action_log;
ALTER TABLE action_log DROP COLUMN window_start;
ALTER TABLE action_log ADD PRIMARY KEY (idempotency_key);
CREATE INDEX action_log_endpoint_idx ON action_log (endpoint_id, updated_at);

CREATE TABLE webhook_security_audit_plain (LIKE webhook_security_audit INCLUDING DEFAULTS INCLUDING CONSTRAINTS);
INSERT INTO webhook_security_audit_plain SELECT * FROM webhook_security_audit;
ALTER SEQUENCE webhook_security_audit_id_seq OWNED BY webhook_security_audit_plain.id;
DROP TABLE webhook_security_audit;
ALTER TABLE webhook_security_audit_plain RENAME TO webhook_security_audit;
ALTER TABLE webhook_security_audit ADD PRIMARY KEY (id);
CREATE INDEX webhook_security_audit_tenant_idx ON webhook_security_audit (tenant_id, at DESC);
CREATE INDEX webhook_security_audit_at_idx ON webhook_security_audit (at);

DROP FUNCTION ep_ensure_partitions(text, text, timestamptz, timestamptz);
DROP FUNCTION ep_ensure_partition_for(text, text, timestamptz);
DROP FUNCTION ep_partition_name(text, text, timestamptz);
DROP FUNCTION ep_partition_next(text, timestamptz);
DROP FUNCTION ep_partition_start(text, timestamptz);
