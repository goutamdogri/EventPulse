-- Up Migration
-- Stage 5 (S5-F8, step 9a): one row per alert action (FIRING / RESOLVED transitions, storm summaries), written by the
-- rule engine in the SAME transaction as the transition and the outbox row for actions.pending.
--
-- idempotency_key (unique) = rule_id:alert_id:transition, or storm:<tenant>:<minute>: a replayed transition hits
-- ON CONFLICT DO NOTHING, so there is one logical action per transition. status:
--   pending     enqueued (outbox -> actions.pending); the notifier (9b) sets delivered / dlq
--   suppressed  over the tenant's action rate (alert storm): recorded, never enqueued (a storm summary is)
CREATE TABLE actions (
  action_id       text        PRIMARY KEY CHECK (action_id ~ '^a_[0-9A-HJKMNP-TV-Z]{26}$'),
  idempotency_key text        NOT NULL UNIQUE,
  kind            text        NOT NULL DEFAULT 'alert' CHECK (kind IN ('alert', 'storm')),
  tenant_id       text        NOT NULL,
  rule_id         text        NOT NULL,
  alert_id        text        NOT NULL,
  transition      text        NOT NULL CHECK (transition IN ('FIRING', 'RESOLVED', 'STORM')),
  endpoint_id     text        NOT NULL,
  payload         jsonb       NOT NULL,
  status          text        NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'delivered', 'dlq', 'suppressed')),
  created_at      timestamptz NOT NULL DEFAULT now(),
  delivered_at    timestamptz
);
CREATE INDEX actions_tenant_idx ON actions (tenant_id, created_at);
CREATE INDEX actions_status_idx ON actions (status) WHERE status = 'pending';

-- Down Migration
DROP TABLE actions;
