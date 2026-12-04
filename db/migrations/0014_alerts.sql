-- Up Migration
-- Stage 5 (S5-F7, step 8b): the rule engine's evaluation state and alert history.
--
-- alerts             one row per (rule, alert key): the authoritative AlertState of packages/rules. Written only when
--                    the state machine leaves OK or a field of a non-OK state changes (a rule that stays OK costs
--                    nothing). Updates are optimistic on last_window_start (a concurrent or replayed write is a no-op).
-- alert_transitions  history; the primary key (rule_id, alert_id, seq) makes a replayed transition a no-op.
-- rule_engine_offsets  the engine's own consumer offsets of aggregates.out, committed only up to the lowest offset
--                    an unevaluated window still needs (per partition low water). `topic` lets tests use their own.
CREATE TABLE alerts (
  rule_id           text        NOT NULL,
  tenant_id         text        NOT NULL,
  alert_key         text        NOT NULL DEFAULT '',  -- '' = the rule's single series (per-key alerts: later)
  state             text        NOT NULL CHECK (state IN ('OK', 'PENDING', 'FIRING', 'RESOLVED')),
  alert_id          text,                              -- current / last episode: rule_id:window_start
  breach_streak     int         NOT NULL DEFAULT 0,
  clear_streak      int         NOT NULL DEFAULT 0,
  prev_value        double precision,
  last_window_start timestamptz,
  cooldown_until    timestamptz,
  last_fired_at     timestamptz,
  transition_seq    int         NOT NULL DEFAULT 0,
  rule_version      bigint      NOT NULL,
  updated_at        timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (rule_id, alert_key)
);
CREATE INDEX alerts_tenant_idx ON alerts (tenant_id, state);

CREATE TABLE alert_transitions (
  rule_id      text             NOT NULL,
  alert_id     text             NOT NULL,
  seq          int              NOT NULL,
  transition   text             NOT NULL CHECK (transition IN ('PENDING', 'PENDING_CANCELLED', 'FIRING', 'RESOLVED')),
  tenant_id    text             NOT NULL,
  window_start timestamptz      NOT NULL,
  window_end   timestamptz      NOT NULL,
  value        double precision,
  threshold    double precision,
  reason       text,                                   -- rule_disabled | rule_changed (not caused by a window)
  created_at   timestamptz      NOT NULL DEFAULT now(),
  PRIMARY KEY (rule_id, alert_id, seq)
);
CREATE INDEX alert_transitions_tenant_idx ON alert_transitions (tenant_id, created_at);

CREATE TABLE rule_engine_offsets (
  topic       text        NOT NULL,
  partition   int         NOT NULL,
  next_offset bigint      NOT NULL CHECK (next_offset >= 0),
  updated_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (topic, partition)
);

-- Down Migration
DROP TABLE rule_engine_offsets;
DROP TABLE alert_transitions;
DROP TABLE alerts;
