-- Up Migration
-- Stage 6 (step 0): the tenant-scoped schema every Postgres shard holds, exactly as the core database had it after
-- db/migrations 0018 (generated with pg_dump --schema-only of these 13 tables, then trimmed; not hand-typed).
--
-- From Stage 6 on, tenant-scoped DDL lives in db/shard-migrations and is applied to EVERY shard (tools/pg-migrate,
-- make migrate-shards, migrations table shard_pgmigrations); db/migrations keeps only the global tables (processor
-- checkpoints, DLQ, replays, the Stage 3 archive) and stays on the core database.
--
-- Shard s1 IS the core database: it already has these tables (from db/migrations 0008-0018), so the runner marks
-- this baseline as applied there WITHOUT running it (node-pg-migrate fake). New shards (pg-shard-2..4) run it.
-- tests/sharding schema-parity checks that every shard ends up identical.
--
-- Tenant tables: tenants, tenant_config, tenant_limits, api_keys, rules, webhook_endpoints, alerts, alert_transitions,
-- actions, action_log, endpoint_breaker_state, webhook_security_audit, outbox.

CREATE TABLE public.action_log (
    idempotency_key text NOT NULL,
    action_id text NOT NULL,
    endpoint_id text NOT NULL,
    tenant_id text NOT NULL,
    status text NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    last_status_code integer,
    last_error text,
    first_attempt_at timestamp with time zone,
    delivered_at timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT action_log_status_check CHECK ((status = ANY (ARRAY['delivering'::text, 'retrying'::text, 'delivered'::text, 'failed'::text, 'dlq'::text])))
);

CREATE TABLE public.actions (
    action_id text NOT NULL,
    idempotency_key text NOT NULL,
    kind text DEFAULT 'alert'::text NOT NULL,
    tenant_id text NOT NULL,
    rule_id text NOT NULL,
    alert_id text NOT NULL,
    transition text NOT NULL,
    endpoint_id text NOT NULL,
    payload jsonb NOT NULL,
    status text DEFAULT 'pending'::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    delivered_at timestamp with time zone,
    CONSTRAINT actions_action_id_check CHECK ((action_id ~ '^a_[0-9A-HJKMNP-TV-Z]{26}$'::text)),
    CONSTRAINT actions_kind_check CHECK ((kind = ANY (ARRAY['alert'::text, 'storm'::text]))),
    CONSTRAINT actions_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'delivered'::text, 'dlq'::text, 'suppressed'::text]))),
    CONSTRAINT actions_transition_check CHECK ((transition = ANY (ARRAY['FIRING'::text, 'RESOLVED'::text, 'STORM'::text])))
);

CREATE TABLE public.alert_transitions (
    rule_id text NOT NULL,
    alert_id text NOT NULL,
    seq integer NOT NULL,
    transition text NOT NULL,
    tenant_id text NOT NULL,
    window_start timestamp with time zone NOT NULL,
    window_end timestamp with time zone NOT NULL,
    value double precision,
    threshold double precision,
    reason text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT alert_transitions_transition_check CHECK ((transition = ANY (ARRAY['PENDING'::text, 'PENDING_CANCELLED'::text, 'FIRING'::text, 'RESOLVED'::text])))
);

CREATE TABLE public.alerts (
    rule_id text NOT NULL,
    tenant_id text NOT NULL,
    alert_key text DEFAULT ''::text NOT NULL,
    state text NOT NULL,
    alert_id text,
    breach_streak integer DEFAULT 0 NOT NULL,
    clear_streak integer DEFAULT 0 NOT NULL,
    prev_value double precision,
    last_window_start timestamp with time zone,
    cooldown_until timestamp with time zone,
    last_fired_at timestamp with time zone,
    transition_seq integer DEFAULT 0 NOT NULL,
    rule_version bigint NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT alerts_state_check CHECK ((state = ANY (ARRAY['OK'::text, 'PENDING'::text, 'FIRING'::text, 'RESOLVED'::text])))
);

CREATE TABLE public.api_keys (
    key_hash text NOT NULL,
    tenant_id text NOT NULL,
    label text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    revoked_at timestamp with time zone,
    CONSTRAINT api_keys_key_hash_check CHECK ((key_hash ~ '^[0-9a-f]{64}$'::text))
);

CREATE TABLE public.endpoint_breaker_state (
    endpoint_id text NOT NULL,
    instance text NOT NULL,
    tenant_id text NOT NULL,
    state text NOT NULL,
    consecutive_failures integer DEFAULT 0 NOT NULL,
    cooldown_ms integer NOT NULL,
    half_open_at timestamp with time zone,
    changed_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT endpoint_breaker_state_state_check CHECK ((state = ANY (ARRAY['closed'::text, 'open'::text, 'half-open'::text])))
);

CREATE TABLE public.outbox (
    id bigint NOT NULL,
    aggregate_id text NOT NULL,
    topic text NOT NULL,
    msg_key text NOT NULL,
    payload bytea NOT NULL,
    headers jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    published_at timestamp with time zone
);

CREATE SEQUENCE public.outbox_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.outbox_id_seq OWNED BY public.outbox.id;

CREATE TABLE public.rules (
    rule_id text NOT NULL,
    tenant_id text NOT NULL,
    endpoint_id text NOT NULL,
    definition jsonb NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    version bigint DEFAULT 1 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    CONSTRAINT rules_rule_id_check CHECK ((rule_id ~ '^r_[0-9A-HJKMNP-TV-Z]{26}$'::text)),
    CONSTRAINT rules_version_check CHECK ((version >= 1))
);

CREATE TABLE public.tenant_config (
    tenant_id text NOT NULL,
    config jsonb NOT NULL,
    version bigint NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT tenant_config_version_check CHECK ((version >= 1))
);

CREATE TABLE public.tenant_limits (
    tenant_id text NOT NULL,
    rate_per_s numeric(12,3) NOT NULL,
    burst integer NOT NULL,
    max_payload_bytes integer NOT NULL,
    max_inflight integer DEFAULT 64 NOT NULL,
    action_rate_per_min integer DEFAULT 60 NOT NULL,
    action_concurrency integer DEFAULT 4 NOT NULL,
    max_rules integer DEFAULT 100 NOT NULL,
    version bigint DEFAULT 1 NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT tenant_limits_action_concurrency_check CHECK (((action_concurrency >= 1) AND (action_concurrency <= 256))),
    CONSTRAINT tenant_limits_action_rate_per_min_check CHECK (((action_rate_per_min >= 1) AND (action_rate_per_min <= 100000))),
    CONSTRAINT tenant_limits_check CHECK (((burst >= 1) AND ((burst)::numeric >= ceil(rate_per_s)))),
    CONSTRAINT tenant_limits_max_inflight_check CHECK (((max_inflight >= 1) AND (max_inflight <= 10000))),
    CONSTRAINT tenant_limits_max_payload_bytes_check CHECK (((max_payload_bytes >= 256) AND (max_payload_bytes <= 1048576))),
    CONSTRAINT tenant_limits_max_rules_check CHECK (((max_rules >= 0) AND (max_rules <= 10000))),
    CONSTRAINT tenant_limits_rate_per_s_check CHECK (((rate_per_s > (0)::numeric) AND (rate_per_s <= (1000000)::numeric))),
    CONSTRAINT tenant_limits_version_check CHECK ((version >= 1))
);

CREATE TABLE public.tenants (
    tenant_id text NOT NULL,
    name text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    config_version bigint DEFAULT 0 NOT NULL,
    CONSTRAINT tenants_config_version_check CHECK ((config_version >= 0))
);

CREATE TABLE public.webhook_endpoints (
    endpoint_id text NOT NULL,
    tenant_id text NOT NULL,
    url text NOT NULL,
    description text,
    enabled boolean DEFAULT true NOT NULL,
    secret_enc bytea NOT NULL,
    max_concurrency integer DEFAULT 2 NOT NULL,
    timeout_ms integer DEFAULT 5000 NOT NULL,
    version bigint DEFAULT 1 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    secret_next_enc bytea,
    secret_rotated_at timestamp with time zone,
    secret_overlap_until timestamp with time zone,
    CONSTRAINT webhook_endpoints_description_check CHECK ((length(description) <= 256)),
    CONSTRAINT webhook_endpoints_endpoint_id_check CHECK ((endpoint_id ~ '^e_[0-9A-HJKMNP-TV-Z]{26}$'::text)),
    CONSTRAINT webhook_endpoints_max_concurrency_check CHECK (((max_concurrency >= 1) AND (max_concurrency <= 32))),
    CONSTRAINT webhook_endpoints_secret_next_chk CHECK (((secret_next_enc IS NULL) = (secret_overlap_until IS NULL))),
    CONSTRAINT webhook_endpoints_timeout_ms_check CHECK (((timeout_ms >= 100) AND (timeout_ms <= 15000))),
    CONSTRAINT webhook_endpoints_url_check CHECK (((length(url) >= 8) AND (length(url) <= 2048))),
    CONSTRAINT webhook_endpoints_version_check CHECK ((version >= 1))
);

CREATE TABLE public.webhook_security_audit (
    id bigint NOT NULL,
    at timestamp with time zone DEFAULT now() NOT NULL,
    tenant_id text,
    endpoint_id text,
    stage text NOT NULL,
    url text NOT NULL,
    resolved_ips text[] DEFAULT '{}'::text[] NOT NULL,
    reason text NOT NULL,
    CONSTRAINT webhook_security_audit_stage_check CHECK ((stage = ANY (ARRAY['register'::text, 'connect'::text, 'redirect'::text])))
);

CREATE SEQUENCE public.webhook_security_audit_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.webhook_security_audit_id_seq OWNED BY public.webhook_security_audit.id;

ALTER TABLE ONLY public.outbox ALTER COLUMN id SET DEFAULT nextval('public.outbox_id_seq'::regclass);

ALTER TABLE ONLY public.webhook_security_audit ALTER COLUMN id SET DEFAULT nextval('public.webhook_security_audit_id_seq'::regclass);

ALTER TABLE ONLY public.action_log
    ADD CONSTRAINT action_log_pkey PRIMARY KEY (idempotency_key);

ALTER TABLE ONLY public.actions
    ADD CONSTRAINT actions_idempotency_key_key UNIQUE (idempotency_key);

ALTER TABLE ONLY public.actions
    ADD CONSTRAINT actions_pkey PRIMARY KEY (action_id);

ALTER TABLE ONLY public.alert_transitions
    ADD CONSTRAINT alert_transitions_pkey PRIMARY KEY (rule_id, alert_id, seq);

ALTER TABLE ONLY public.alerts
    ADD CONSTRAINT alerts_pkey PRIMARY KEY (rule_id, alert_key);

ALTER TABLE ONLY public.api_keys
    ADD CONSTRAINT api_keys_pkey PRIMARY KEY (key_hash);

ALTER TABLE ONLY public.endpoint_breaker_state
    ADD CONSTRAINT endpoint_breaker_state_pkey PRIMARY KEY (endpoint_id, instance);

ALTER TABLE ONLY public.outbox
    ADD CONSTRAINT outbox_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.rules
    ADD CONSTRAINT rules_pkey PRIMARY KEY (rule_id);

ALTER TABLE ONLY public.tenant_config
    ADD CONSTRAINT tenant_config_pkey PRIMARY KEY (tenant_id);

ALTER TABLE ONLY public.tenant_limits
    ADD CONSTRAINT tenant_limits_pkey PRIMARY KEY (tenant_id);

ALTER TABLE ONLY public.tenants
    ADD CONSTRAINT tenants_pkey PRIMARY KEY (tenant_id);

ALTER TABLE ONLY public.webhook_endpoints
    ADD CONSTRAINT webhook_endpoints_pkey PRIMARY KEY (endpoint_id);

ALTER TABLE ONLY public.webhook_security_audit
    ADD CONSTRAINT webhook_security_audit_pkey PRIMARY KEY (id);

CREATE INDEX action_log_endpoint_idx ON public.action_log USING btree (endpoint_id, updated_at);

CREATE INDEX actions_status_idx ON public.actions USING btree (status) WHERE (status = 'pending'::text);

CREATE INDEX actions_tenant_idx ON public.actions USING btree (tenant_id, created_at);

CREATE INDEX alert_transitions_tenant_idx ON public.alert_transitions USING btree (tenant_id, created_at);

CREATE INDEX alerts_tenant_idx ON public.alerts USING btree (tenant_id, state);

CREATE INDEX api_keys_tenant_idx ON public.api_keys USING btree (tenant_id);

CREATE INDEX endpoint_breaker_tenant_idx ON public.endpoint_breaker_state USING btree (tenant_id, endpoint_id);

CREATE INDEX endpoints_tenant_idx ON public.webhook_endpoints USING btree (tenant_id) WHERE (deleted_at IS NULL);

CREATE INDEX outbox_published_at_idx ON public.outbox USING btree (published_at) WHERE (published_at IS NOT NULL);

CREATE INDEX outbox_unpublished_idx ON public.outbox USING btree (id) WHERE (published_at IS NULL);

CREATE INDEX rules_endpoint_idx ON public.rules USING btree (endpoint_id) WHERE (deleted_at IS NULL);

CREATE INDEX rules_tenant_idx ON public.rules USING btree (tenant_id) WHERE (deleted_at IS NULL);

CREATE INDEX webhook_security_audit_at_idx ON public.webhook_security_audit USING btree (at);

CREATE INDEX webhook_security_audit_tenant_idx ON public.webhook_security_audit USING btree (tenant_id, at DESC);

ALTER TABLE ONLY public.api_keys
    ADD CONSTRAINT api_keys_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(tenant_id);

ALTER TABLE ONLY public.rules
    ADD CONSTRAINT rules_endpoint_id_fkey FOREIGN KEY (endpoint_id) REFERENCES public.webhook_endpoints(endpoint_id);

ALTER TABLE ONLY public.rules
    ADD CONSTRAINT rules_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(tenant_id);

ALTER TABLE ONLY public.tenant_config
    ADD CONSTRAINT tenant_config_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(tenant_id);

ALTER TABLE ONLY public.tenant_limits
    ADD CONSTRAINT tenant_limits_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(tenant_id);

ALTER TABLE ONLY public.webhook_endpoints
    ADD CONSTRAINT webhook_endpoints_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(tenant_id);


-- Down Migration
DROP TABLE IF EXISTS webhook_security_audit, outbox, endpoint_breaker_state, action_log, actions, alert_transitions,
  alerts, rules, webhook_endpoints, api_keys, tenant_limits, tenant_config, tenants;
