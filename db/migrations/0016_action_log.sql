-- Up Migration
-- Stage 5 (S5-F8, step 9b): the notifier's delivery log, one row per action (its idempotency key).
--
-- The notifier consumes actions.pending at least once. Before delivering it looks the key up: delivered -> skip
-- (a duplicate message: counted, offset committed); otherwise it upserts status delivering and attempts + 1, POSTs
-- with Idempotency-Key = the key, and records the outcome. A crash between the POST and the mark delivers again on
-- restart: the receiver dedups by Idempotency-Key (at-least-once delivery, one effective delivery per key).
CREATE TABLE action_log (
  idempotency_key  text        PRIMARY KEY,
  action_id        text        NOT NULL,
  endpoint_id      text        NOT NULL,
  tenant_id        text        NOT NULL,
  status           text        NOT NULL CHECK (status IN ('delivering', 'delivered', 'failed', 'dlq')),
  attempts         int         NOT NULL DEFAULT 0,
  last_status_code int,
  last_error       text,
  first_attempt_at timestamptz,
  delivered_at     timestamptz,
  updated_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX action_log_endpoint_idx ON action_log (endpoint_id, updated_at);

-- Down Migration
DROP TABLE action_log;
