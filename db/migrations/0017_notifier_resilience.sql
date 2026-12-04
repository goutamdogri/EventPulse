-- Up Migration
-- Stage 5 (S5-F8, step 9c): the notifier's retry tiers, breakers and DLQ.
--
-- action_log.status gains 'retrying': the action failed transiently and waits on a retry tier (actions.retry.N) with
-- attempts and last_error kept. Its end states are delivered or dlq ('failed' is no longer written: a permanent
-- error goes to the DLQ).
--
-- endpoint_breaker_state: each notifier instance keeps its OWN live breaker per endpoint and mirrors every change
-- here, so the other instances and the admin API (GET .../endpoints/:id/health) see it. One row per
-- (endpoint, instance).
ALTER TABLE action_log DROP CONSTRAINT action_log_status_check;
ALTER TABLE action_log ADD CONSTRAINT action_log_status_check CHECK (status IN ('delivering', 'retrying', 'delivered', 'failed', 'dlq'));

CREATE TABLE endpoint_breaker_state (
  endpoint_id          text        NOT NULL,
  instance             text        NOT NULL,
  tenant_id            text        NOT NULL,
  state                text        NOT NULL CHECK (state IN ('closed', 'open', 'half-open')),
  consecutive_failures int         NOT NULL DEFAULT 0,
  cooldown_ms          int         NOT NULL,
  half_open_at         timestamptz,
  changed_at           timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (endpoint_id, instance)
);
CREATE INDEX endpoint_breaker_tenant_idx ON endpoint_breaker_state (tenant_id, endpoint_id);

-- Down Migration
DROP TABLE endpoint_breaker_state;
ALTER TABLE action_log DROP CONSTRAINT action_log_status_check;
ALTER TABLE action_log ADD CONSTRAINT action_log_status_check CHECK (status IN ('delivering', 'delivered', 'failed', 'dlq'));
