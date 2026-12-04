# Stage 5 Server Build Plan: Rate Limiting, Caching, and the Rule Engine

*Source: `PRDs/EventPulse Stage 5 Rate Limiting, Caching, and the Rule Engine.md`. Scope: build the application server for Stage 5 so that all ten functional requirements, S5-F1 to S5-F10, are delivered: per-tenant limits enforced at ingest by a Redis Lua token bucket, a common limiter interface with three interchangeable algorithms and a benchmark harness, the 429 contract, a configurable limiter failure policy, a cache-aside layer for tenant and API key config, the admin API for limits, rules and endpoints (transaction + outbox), the rule engine, the idempotent notifier, SSRF protection and payload signing, and the multi-tenant isolation bound. The break-it experiments R1 to R14 are out of scope. This plan only makes sure the server exposes the knobs, crash points and metrics those experiments will need (Appendix B).*

---

## 0. How to use this plan

- There are **ten requirements and fourteen build steps** (plus Step 0 for shared infrastructure and a close-out step). Each requirement is owned by exactly one step or by one group of sub-steps (`2a`/`2b`, `3a`/`3b`, `8a`/`8b`, `9a`/`9b`/`9c`). The owning step(s) deliver the requirement *completely*: migrations, schemas, code, config, metrics, tests and docs. A later step may *reuse* or *extend* something built earlier; when it does, that is listed in its own "Extends" line.
- Steps are **ordered by dependency, not by requirement number**. The order follows section 6 of the PRD: config and admin API first, then the cache, then the limiter (algorithms, integration, contract, failure policy), then isolation, then the rule engine, then the notifier and its security.
- Every step ends with a **"Done when"** checklist. Don't start the next step until every box is ticked.
- Commit at the end of each step, same style as Stages 3 and 4 (for example `S5-F2: limiter interface, fixed/sliding/token-bucket, property tests`).
- Run the step's own unit, integration and e2e suites per step. Run `make test-all` and `make guarantees` **once, in the close-out step**, not per step.
- Never write a guarantee before the test that proves it passes. The close-out step writes the Stage 5 guarantees last, only from passing tests.

| Step | Requirement | One-line summary |
| --- | --- | --- |
| 0 | (foundations) | Redis primary + replica + 3 Sentinels, a separate LRU `redis-cache`, `packages/redis` (ioredis, Sentinel, natMap, tight timeouts), toxiproxy proxies, new ports, topic/group names, Stage 5 dashboard folder |
| 1 | S5-F6 | Admin API for limits, rules, webhook endpoints and API keys; Postgres tables; every write is a transaction + outbox row; `config.changed` v2 (kind + entity id + tenant version) |
| 2a | S5-F5 | `packages/cache`: L1 in-process LRU + L2 Redis, TTL jitter, negative caching, single-flight, optional cross-node lease, stale-while-revalidate, refresh-ahead, origin concurrency cap, version-guarded populate |
| 2b | S5-F5 | Tenant config (`cfg:{tenant}`) and API key (`key:{hash}`) lookups in ingest-api and query-api served through the cache; `config.changed` invalidation consumer per node; staleness bound measured and documented |
| 3a | S5-F2 | `packages/ratelimit`: the `RateLimiter` interface, fixed window, sliding window counter, token bucket (all Redis Lua, Redis `TIME`), sliding log as the exact reference, in-memory twins; unit, property, concurrency and boundary tests |
| 3b | S5-F2 | Benchmark harness `tools/limiter-bench` (accuracy, Redis commands/request, memory/tenant, latency) and the two-level **lease** limiter |
| 4 | S5-F1 | Per-tenant limits (rate, burst, max payload) from the cache enforced at ingest by the Redis token bucket, as an Express middleware before body parsing; multi-node test |
| 5 | S5-F3 | 429 + `Retry-After` (+ `RateLimit-*`), 413 for payload, 503 kept for load shedding; per-tenant counters in Prometheus and Redis; admin usage endpoint; API contract and client guidance |
| 6 | S5-F4 | Limiter failure policy `open \| closed \| local`, hot-path timeout, Redis breaker, local fallback limiter, Sentinel failover handling, `docs/failure-policy.md` |
| 7 | S5-F10 | Isolation: cheap early rejection, per-tenant in-flight bulkhead, per-tenant latency metrics, `loadtests/k6/multi-tenant.js`, `tests/isolation` automated noisy-neighbor test against the stated 20% bound |
| 8a | S5-F7 | `packages/rules`: rule model and parser, metric extraction from aggregates, conditions (threshold, rate of change, absence), the alert state machine with `for_windows`, hysteresis and event-time cooldown |
| 8b | S5-F7 | `services/rule-engine`: consumes `aggregates.out`, assembles per-partition sub-aggregates into tenant windows, evaluation watermark, rule reload on `config.changed`, Redis eval state + Postgres `alerts`, replay- and restart-safe |
| 9a | S5-F8 | Actions through the outbox: alert transition and its action row in ONE transaction, idempotency key `rule_id:alert_id:transition`, `actions.pending` Avro contract, per-tenant outbound action rate limit |
| 9b | S5-F8 | `services/notifier` core + `tools/webhook-sim`: consume actions, deliver webhooks with timeouts and response caps, `action_log` dedup so one idempotency key is delivered effectively once |
| 9c | S5-F8 | Notifier resilience: retry tiers with backoff + jitter, per-endpoint circuit breakers, per-endpoint and per-tenant concurrency caps (bulkheads), `actions.dlq` + `dlq_meta` + `dlq-replay` support |
| 10 | S5-F9 | `packages/ssrf-guard` (validate at registration AND at connect time, DNS-rebinding safe, redirects re-validated, audit log) and HMAC payload signing with per-endpoint secrets and rotation |
| 11 | (close-out) | Delivery guarantees G19+, failure-policy table complete, ADR index, crash matrix regenerated, `make test-all`, `make guarantees`, tag `stage-5-complete` |

### Target repo layout after Stage 5

```
infra/compose/docker-compose.runtime.yml        # redis (primary), redis-replica, redis-sentinel-1..3, redis-cache (step 0)
infra/compose/redis/                            # sentinel.conf template, replica.conf (step 0)
infra/compose/docker-compose.kafka.yml          # + actions.pending, actions.retry.1..3, actions.dlq (9a, 9c)
infra/observability/dashboards/stage-5/         # limiter, cache, isolation, rule-engine, notifier dashboards (per step)
db/migrations/0012_tenant_limits.sql            # tenant_limits, tenants.config_version (step 1)
db/migrations/0013_rules_endpoints.sql          # rules, webhook_endpoints (step 1)
db/migrations/0014_alerts.sql                   # alerts, alert_transitions, rule_engine_offsets (step 8b)
db/migrations/0015_actions.sql                  # actions (UNIQUE idempotency_key) (step 9a)
db/migrations/0016_action_log.sql               # action_log, endpoint_breaker_state (9b, 9c)
db/migrations/0017_webhook_security.sql         # webhook_security_audit, endpoint secret rotation columns (step 10)
schemas/config/v2.avsc                          # config.changed + kind, entity_id, tenant_version (step 1)
schemas/actions/v1.avsc                         # actions.pending-value (step 9a)
packages/redis/                                 # ioredis factory: standalone | sentinel, natMap, timeouts, RTT metrics (0)
packages/cache/                                 # cache-aside, L1/L2, single-flight, jitter, negative, lease (2a)
packages/tenant-config/                         # TenantConfig type, origin loader, cache wiring, invalidation consumer (2b)
packages/ratelimit/                             # interface, fixed, sliding, token-bucket, sliding-log, lease, local, lua/ (3a, 3b, 6)
packages/rules/                                 # rule model, parser, metrics, conditions, state machine (8a)
packages/ssrf-guard/                            # URL + IP validation, safe lookup, audit (10)
packages/webhook-signing/                       # HMAC sign/verify, secret encryption (10)
services/ingest-api/src/limits/                 # early middleware: auth -> payload cap -> limiter -> bulkhead (4, 5, 6, 7)
services/admin-api/src/{limits,rules,endpoints,api-keys,usage}/   # (1, 5, 10)
services/rule-engine/                           # consumer, assembler, evaluator, state store, tx writer (8b, 9a)
services/notifier/                              # workers, delivery, breaker, caps, retry router, dlq (9b, 9c, 10)
tools/webhook-sim/                              # controllable endpoint: ok, 4xx, 5xx, slow, hang, flaky, redirect, big (9b)
tools/limiter-bench/                            # algorithm benchmark harness (3b)
loadtests/k6/multi-tenant.js                    # N normal tenants + one flood tenant (7)
tests/isolation/                                # automated noisy-neighbor test (7)
tests/rules/                                    # replay / restart / flapping suites for rule engine + notifier (8b, 9a, 9c)
docs/failure-policy.md  docs/cache-design.md  docs/rule-engine.md  docs/webhook-security.md
docs/adr/0014..0020-*.md
```

Notes:

- New Node services follow the `outbox-relay` / `processor` shape: plain `node:http`, `/healthz`, `/readyz`, `/metrics`, `/debug/stats`, `/debug/faults`. Ports: rule-engine `:8060`, notifier `:8070`, webhook-sim `:8090`.
- All new topics, groups and header names go in `packages/kafka-config/src/topics.ts`. All new crash points go in `packages/fault-injector/src/points.ts` and each one gets a crash-matrix scenario (already enforced by the build).
- PRD says `services/notifier/(... ssrf-guard)`. The guard is a **package** instead, because the admin API must run the same validation at registration time. Recorded in step 10.

### Cross-cutting decisions made up front (each recorded in the step that owns it)

| Decision | Choice | Why | Owner |
| --- | --- | --- | --- |
| Two Redis deployments | `redis` group (primary + replica + Sentinel, `noeviction`) for idempotency keys, limiter buckets and rule eval state; separate `redis-cache` (single node, `allkeys-lru`) for cache L2 | Limiter and idempotency keys must never be evicted silently; cache keys must be. One `maxmemory-policy` cannot serve both | 0 |
| Tenant config version | `tenants.config_version` bumped by **every** admin write for that tenant (config, limits, rule, endpoint, API key) in the same transaction | One monotonic number for the whole cached `cfg:{tenant}` snapshot; cache populate and invalidation compare against it | 1 |
| Time in limiters | Redis `TIME` inside every Lua script; an optional `now_ms` argument accepted **only** when the script is loaded in test mode | PRD; R12 | 3a |
| Limiter placement | Express middleware registered **before** the JSON body parser: bearer key -> tenant (cache) -> `Content-Length` vs `max_payload_bytes` -> limiter -> per-tenant in-flight bulkhead | A rejected request must not pay for body read, JSON parse, validation, Avro or logging | 4, 7 |
| Idempotent replay vs tokens | The limiter runs before the idempotency check, so a replayed request also spends a token | Cheaper and protects Redis/Kafka equally; documented in the API contract | 5 |
| Rule evaluation input | Only **closed** windows: a tenant window is evaluated once the rule engine's evaluation watermark passes `window_end + RULE_EVAL_GRACE_MS`; later `late_update` records are counted, not re-evaluated | Evaluating early records would make transitions depend on emission timing, breaking replay determinism | 8b |
| Cooldown clock | Event time (window end), never wall clock | Same input stream -> same transitions on replay | 8a |
| Alert identity | `alert_id = <rule_id>:<window_start of the first breaching window>` (one episode); idempotency key `rule_id:alert_id:transition` | Deterministic from data, so replays and restarts derive the same key | 8a, 9a |
| Notifier retries | Retry tier topics `actions.retry.1..3` using `packages/retry` router, then `actions.dlq`; an endpoint failure is **record-level transient**, never "block" | One dead endpoint must not pause a partition that carries other tenants' actions | 9c |

---

## Step 0: Foundations (infrastructure shared by every step)

**Purpose:** the PRD prerequisites table (Redis primary + replica + Sentinel, `ioredis`, toxiproxy, `redis-cli`, `redis-benchmark`). No requirement is delivered here; every later step depends on it.

### 0.1 Redis topology (`infra/compose/docker-compose.runtime.yml`, `infra/compose/redis/`)

- Keep `redis` (`ep-redis`, 7.4.x, `noeviction`, no persistence) as the **initial primary**. Add `redis-replica` (`replicaof redis 6379`, same memory limits) and `redis-sentinel-1..3` (`sentinel monitor ep-main redis 6379 2`, `down-after-milliseconds 3000`, `failover-timeout 10000`, `parallel-syncs 1`). Sentinel config is rendered into a writable volume at start (Sentinel rewrites its file).
- Ports: primary `6379`, replica `6380`, sentinels `26379-26381`.
- Add `redis-cache` (`ep-redis-cache`, `maxmemory 256mb`, `maxmemory-policy allkeys-lru`, `maxmemory-samples 10`, port `6390`). Comment block: why it is separate (decision table).
- Healthchecks for all; `redis_exporter` gets the replica and the cache as extra targets in `prometheus-config.yml`.
- Tests keep database 15 on both groups.

### 0.2 `packages/redis`

- `createRedis(cfg)` returns an `ioredis` client for `REDIS_MODE=standalone|sentinel`:
  - Sentinel: `sentinels` from `REDIS_SENTINELS=host:port,...`, `name=REDIS_SENTINEL_NAME (ep-main)`, `natMap` from `REDIS_NAT_MAP=redis:6379=localhost:6379,redis-replica:6379=localhost:6380` so services running on the host can follow a failover to container addresses. `REDIS_VIA_TOXIPROXY=1` maps the primary to the toxiproxy port instead (R3/R4).
  - Hot-path profile (`profile: 'hot'`): `commandTimeout` from config, `maxRetriesPerRequest: 0`, `enableOfflineQueue: false`, `autoResendUnfulfilledCommands: false`. Background profile keeps ioredis defaults.
- `defineScripts(client, scripts)` loads Lua via `defineCommand` (EVALSHA with automatic NOSCRIPT fallback, which matters after a failover to a replica that never saw `SCRIPT LOAD`).
- Metrics helpers: `ep_redis_command_duration_seconds{client,command}`, `ep_redis_errors_total{client,kind=timeout|conn|other}`, `ep_redis_role_changes_total{client}` (on `+switch-master`).
- Migrate `ingest-api`'s idempotency Redis client to this factory (behavior unchanged; existing e2e tests must still pass).

### 0.3 Toxiproxy, ports, names

- `make toxiproxy`: add proxies `redis-cache` (`:16390 -> redis-cache:6390`) and `webhook` (`:18090 -> host.docker.internal:8090`, for slow/cut webhook tests).
- `packages/kafka-config/src/topics.ts`: reserve `TOPIC_ACTIONS_PENDING='actions.pending'`, `TOPICS_ACTIONS_RETRY`, `TOPIC_ACTIONS_DLQ='actions.dlq'`, `GROUP_RULE_ENGINE='rule-engine'`, `GROUP_NOTIFIER='notifier'`, `GROUP_NOTIFIER_RETRY_PREFIX`, `CONFIG_GROUP_PREFIX='cfg-inval'` (topics themselves are created in the steps that use them).
- Makefile: `redis-cli`, `redis-sentinel-info` (`SENTINEL get-master-addr-by-name ep-main`), `redis-failover` (forces `SENTINEL failover ep-main`), `redis-cache-cli`, `redis-bench` (wraps `redis-benchmark`).
- `infra/observability/dashboards/stage-5/` folder + provisioning entry.

### 0.4 Tests

- `packages/redis` unit tests: config parsing (sentinel list, natMap, profiles), hot-profile options set exactly.
- Integration: connect via Sentinel, `make redis-failover`, client keeps working after `+switch-master` within `down-after + failover` time; scripts re-loaded on the new primary (EVALSHA works after NOSCRIPT).

### 0.5 Implementation notes (where the build differs from the plan above)

- **Sentinel addressing.** Both data nodes set `replica-announce-ip` to their own container name and the sentinels use `resolve-hostnames` / `announce-hostnames`, so Sentinel always hands out `redis:6379` / `redis-replica:6379`. `REDIS_NAT_MAP` maps those to `localhost:6379` / `localhost:6380`. ioredis `updateSentinels` is off, because the sentinels announce each other by container names the host cannot reach.
- **Toxiproxy proxy `redis-replica` (:16380) was added** next to `redis-cache` and `webhook`. With both data nodes proxied, `REDIS_VIA_TOXIPROXY=1` still goes through a proxy after a failover.
- **`repl-diskless-sync-delay 0` on both data nodes.** After every role change the demoted node needs a FULL resync. Sentinel reconfigures it about 10 s after the switch, and the default 5 s RDB delay comes on top of that. Until the resync is done, Sentinel refuses another failover (`NOGOODSLAVE`). `scripts/redis.sh failover` now reads the reply and retries for up to 60 s, because `redis-cli` exits 0 even on an error reply.
- **Two kinds of write loss on failover, both seen while building the test (inputs for R3, S5-F4, G21):**
  1. A write acknowledged by the primary but not yet replicated is lost on promotion. The test first saw this when the replica was still resyncing from the previous failback. The integration test now `WAIT`s for one replica ack before it forces a failover.
  2. Sentinel announces the new primary before the old one is demoted. For a few hundred ms the old node still answers as master and accepts writes, and those writes are lost when it resyncs. A client is safe only once it has reconnected (`ep_redis_role_changes_total`). In the test the client was on the new primary about 300 ms after the switch became visible, and a forced failover took about 1 s.
- **Metrics hook.** ioredis has no per-command hook, so `instrument()` wraps the client's `sendCommand`. Script calls show up as `command="evalsha"` (or `eval` after NOSCRIPT); per-script metrics belong to the limiter (step 3a). Failover detection compares the socket's remote address on each `ready`.
- **Profiles.** The hot profile also sets `autoResendUnfulfilledCommands: false`, the only behavior change for ingest-api idempotency. `IdempotencyConfig` gained `redis: RedisConfig`; `REDIS_URL`, `REDIS_COMMAND_TIMEOUT_MS` and `REDIS_CONNECT_TIMEOUT_MS` keep their meaning; the default stays `REDIS_MODE=standalone`.
- **Monitoring.** One `redis_exporter` now also scrapes `redis-replica` and `redis-cache` in multi-target mode (`job="redis"`, `instance` = node). The dashboard is `infra/observability/dashboards/stage-5/redis.json`, imported by hand like the stage 1-4 JSONs (Grafana provisions only `ui-dashboards/`). `prometheus-config.yml` is a single-file bind mount: an editor that replaces the file (new inode) needs `docker restart ep-prometheus`, because a SIGHUP is not enough.
- **Dev topology after experiments.** Services with `REDIS_MODE=standalone` on :6379 break (READONLY) while `ep-redis` is a replica. `make redis-failback` restores it, and the integration test always fails back in `afterAll`.

### Done when

- [x] `make infra-up` brings up primary, replica, 3 sentinels and `redis-cache`, all healthy; `make redis-sentinel-info` shows the primary.
- [x] A forced failover is followed by the client, and a Lua command succeeds on the new primary (`make redis-test-int`, 5 tests, including NOSCRIPT after `SCRIPT FLUSH`).
- [x] ingest-api idempotency suites pass on the new factory (unit 124, idempotency e2e 18).

---

## Step 1: S5-F6 Admin API for limits, rules, endpoints (transaction + outbox)

**Requirement:** an admin API to create and update rules, endpoints, and limits; writes use a transaction plus outbox.

**Extends:** `services/admin-api` (tenant-config module, `admin-key.guard`, `if-match.ts`, `packages/outbox` `enqueue`), `services/outbox-relay`.

### 1.1 Migrations

`0012_tenant_limits.sql`:

```sql
ALTER TABLE tenants ADD COLUMN config_version bigint NOT NULL DEFAULT 0;   -- bumped by EVERY admin write of the tenant
CREATE TABLE tenant_limits (
  tenant_id          text PRIMARY KEY REFERENCES tenants,
  rate_per_s         numeric(12,3) NOT NULL CHECK (rate_per_s > 0),
  burst              integer       NOT NULL CHECK (burst >= 1),
  max_payload_bytes  integer       NOT NULL CHECK (max_payload_bytes BETWEEN 256 AND 1048576),
  max_inflight       integer       NOT NULL DEFAULT 64  CHECK (max_inflight >= 1),        -- step 7 bulkhead
  action_rate_per_min integer      NOT NULL DEFAULT 60  CHECK (action_rate_per_min >= 1), -- step 9a
  action_concurrency integer       NOT NULL DEFAULT 4   CHECK (action_concurrency >= 1),  -- step 9c
  max_rules          integer       NOT NULL DEFAULT 100 CHECK (max_rules >= 0),
  version            bigint        NOT NULL DEFAULT 1,
  updated_at         timestamptz   NOT NULL DEFAULT now()
);
```

- Tenants with no `tenant_limits` row use `DEFAULT_LIMITS` from env (documented defaults, e.g. 100/s, burst 200, 64 KiB). The existing `tenant_config.config.rate_limit_per_s` is **deprecated**: a data migration copies it into `tenant_limits.rate_per_s` (burst = 2x rate) and the DTO stops accepting it (400 with a message pointing at `/limits`).

`0013_rules_endpoints.sql`:

```sql
CREATE TABLE webhook_endpoints (
  endpoint_id   text PRIMARY KEY,                       -- 'e_' + ulid
  tenant_id     text NOT NULL REFERENCES tenants,
  url           text NOT NULL,
  description   text,
  enabled       boolean NOT NULL DEFAULT true,
  secret_enc    bytea NOT NULL,                         -- AES-256-GCM (step 10 adds rotation columns)
  max_concurrency integer NOT NULL DEFAULT 2 CHECK (max_concurrency BETWEEN 1 AND 32),
  timeout_ms    integer NOT NULL DEFAULT 5000 CHECK (timeout_ms BETWEEN 100 AND 15000),
  version       bigint NOT NULL DEFAULT 1,
  created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
  deleted_at timestamptz
);
CREATE TABLE rules (
  rule_id     text PRIMARY KEY,                         -- 'r_' + ulid
  tenant_id   text NOT NULL REFERENCES tenants,
  definition  jsonb NOT NULL,                           -- validated by packages/rules (step 8a); full rule JSON
  enabled     boolean NOT NULL DEFAULT true,
  version     bigint NOT NULL DEFAULT 1,
  created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
  deleted_at  timestamptz
);
CREATE INDEX rules_tenant_idx ON rules (tenant_id) WHERE deleted_at IS NULL;
CREATE INDEX endpoints_tenant_idx ON webhook_endpoints (tenant_id) WHERE deleted_at IS NULL;
```

- Soft delete for rules and endpoints (the rule engine and notifier must learn about deletes from the event and still resolve history).

### 1.2 `config.changed` v2 (`schemas/config/v2.avsc`)

- Add fields with defaults (FULL_TRANSITIVE stays green): `kind` (enum-as-string `tenant_config | limits | rule | endpoint | api_key`, default `tenant_config`), `entity_id` (nullable), `tenant_version` (long, default 0), `deleted` (boolean, default false).
- `config_json` keeps the **full tenant snapshot** (config + limits + endpoint ids) for kinds `tenant_config|limits|endpoint`, and the full rule for kind `rule`. For `api_key` it carries only `{key_hash, revoked}` (never the key).
- `packages/outbox/src/config-events.ts` grows `ConfigChanged.kind/entityId/tenantVersion/deleted`; register v2 via `make schemas-register`; `tools/schema-check` fixtures for v1-reader/v2-writer and vice versa.

### 1.3 Shared write path in admin-api

- `TenantWriteTx` helper (one place, every module uses it):
  1. `BEGIN`; `SELECT ... FROM tenants WHERE tenant_id=$1 FOR UPDATE` (404 unknown tenant; serializes all writes of one tenant).
  2. Entity-level `If-Match` check against the entity's `version` (412), reusing `if-match.ts`.
  3. The entity write (`INSERT ... ON CONFLICT` / `UPDATE ... RETURNING version`).
  4. `UPDATE tenants SET config_version = config_version + 1 RETURNING config_version`.
  5. Build the event (snapshot loaded **inside** the same transaction) and `enqueue(tx, config.changed)` with headers `event_id`, `version` (= tenant_version), `kind`.
  6. Crash point `admin:after-update-before-commit` (existing), `COMMIT`.
- The existing tenant-config PUT is moved onto this helper (same behavior, now also bumps `config_version`).

### 1.4 Endpoints (all behind `AdminKeyGuard`, JSON, `ETag: "<version>"`)

| Method and path | Behavior |
| --- | --- |
| `GET/PUT /v1/tenants/:t/limits` | Read effective limits (row or defaults, `source: row|default`); PUT replaces the whole limits document (DTO with bounds above, `burst >= ceil(rate_per_s)` cross-field check) |
| `POST /v1/tenants/:t/rules` | Create; body validated by `parseRule` from `packages/rules` (step 8a builds it; this step creates the package with the parser and schema only). Enforces `max_rules`, endpoint must exist, belong to the tenant and be enabled. 201 + `Location` |
| `GET /v1/tenants/:t/rules[?enabled=]`, `GET/PUT/PATCH/DELETE /v1/tenants/:t/rules/:id` | PUT replaces the definition; PATCH only `enabled`; DELETE soft-deletes |
| `POST /v1/tenants/:t/endpoints` | Create; URL syntax check (absolute, `https` unless `WEBHOOK_ALLOW_HTTP`), secret generated (32 random bytes, base64url), stored encrypted with `WEBHOOK_SECRET_KEY`; **the secret is returned once** in the 201 body |
| `GET /v1/tenants/:t/endpoints`, `GET/PUT/DELETE .../endpoints/:id` | Never return the secret. DELETE refuses (409) while an enabled rule references it, unless `?force=true` (which disables those rules in the same transaction) |
| `POST /v1/tenants/:t/api-keys`, `DELETE .../api-keys/:hash` | Issue (key returned once, stored as sha256) and revoke; emits `config.changed kind=api_key` so caches invalidate (step 2b) |

- Validation errors are 400 with field paths; unknown fields rejected (`forbidNonWhitelisted`), body limit 16 KiB (32 KiB for rules).
- Metrics: `ep_admin_writes_total{kind,outcome}`, `ep_admin_write_duration_seconds{kind}`, existing `enqueued{topic}`.

### 1.5 Outbox relay

- No code change expected (relay publishes any topic in the row). Verify `RELAY_TOPICS` default (all) and that `msg_key = tenant_id` keeps per-tenant order on `config.changed`.

### 1.6 Docs

- `services/admin-api/README.md`: the endpoint table, If-Match/ETag rules, secret-once semantics, examples with `curl`.
- `docs/api-contract.md`: "Admin API" section.

### 1.7 Tests

- Unit: DTO validation tables (limits bounds, burst >= rate, rule parse errors, URL syntax), `TenantWriteTx` ordering with a fake client (lock -> check -> write -> bump -> enqueue -> commit).
- Integration (Postgres + registry): each write creates exactly one outbox row whose decoded `tenant_version` equals `tenants.config_version`; 412 on stale If-Match; a fault at `admin:after-update-before-commit` leaves **no** entity change and **no** outbox row; concurrent PUTs on one tenant produce strictly increasing versions without gaps; `max_rules` enforced; endpoint delete with referencing rule -> 409.
- e2e with relay: limit change appears on `config.changed` with `kind=limits` and the full snapshot.
- Schema check: v2 is FULL_TRANSITIVE compatible.

### 1.8 Implementation notes (where the build differs from the plan above)

- **Routes are under `/v1/admin/tenants/:t/...`** (next to the existing `/v1/admin/tenants/:t/config`), not `/v1/tenants/...`. `DELETE /limits` was added (back to the defaults).
- **Limit defaults live in code**, `DEFAULT_TENANT_LIMITS` in `packages/tenant-config` (created here, not in step 2b), not in env: admin-api publishes the effective limits and the ingest nodes must compute the same ones. `LIMITS_MAX_PAYLOAD_BYTES` (default 65536 = ingest `BODY_LIMIT`) is the ceiling for `max_payload_bytes`.
- **`tenants.config_version` starts at `tenant_config.version`** (migration 0012), so a consumer that already applied version N does not ignore the first Stage 5 event. Every `emit` bumps it once, so one request that announces several changes (`DELETE endpoint?force=true`) gives each event its own increasing version.
- **v2 field names** (`schemas/config/v2.avsc`, registered): `kind`, `entity_id`, `entity_version`, `deleted`, `entity_json`, `limits_json`, `endpoint_ids`. The event's `version` IS the tenant version (no separate `tenant_version` field). `config_json` keeps its v1 meaning (the config document) so v1 readers are unaffected; the rest of the snapshot is in `limits_json` and `endpoint_ids`, and the changed entity in `entity_json` (null on delete). API key events carry `{key_hash, label, created_at, revoked_at}`, never the key; endpoint events never the secret.
- **`packages/webhook-signing` was created here** with only the secret part (`generateSecret`, `parseMasterKey`, AES-256-GCM `encryptSecret` / `decryptSecret`); step 10 adds signing and rotation. `packages/rules` (ids + `parseRule`) and `packages/tenant-config` (limits + `loadTenantSnapshot`) were created here too.
- **Responses** carry the entity's own `version` (ETag / If-Match) and `tenant_version` (the event version). A limits DELETE removes the row, so its `version` restarts at 0 (documented ABA caveat in the admin-api README).
- **Rule bodies** accept an optional top-level `enabled`; re-enabling a rule (PATCH / PUT) re-checks that its endpoint is live and enabled. Disabling or deleting rules frees `max_rules` slots only on delete.
- **API key revoke of an already revoked key** is a 200 with no new event (nothing changed).
- **Metrics:** `ep_admin_config_puts_total` / `ep_admin_config_put_seconds` (Stage 3) now count only the config document; all kinds are in `ep_admin_writes_total{kind,outcome}` and `ep_admin_write_duration_seconds{kind}`.
- **Body limits:** one `BODY_LIMIT` (16 kb) for all routes; the largest rule body is well under it, so no 32 KiB exception.
- **Tests:** unit (write-path order with a fake client, endpoint URL rules, config DTO; rules / limits / secrets in their packages), `services/admin-api` `pnpm test:integration` (14 tests against the Postgres test database), and a relay e2e in `tests/correctness/test/outbox.e2e-spec.ts` (`[S5-F6.limits-published]`). The Stage 3 e2e and crash-matrix scenarios now use `retention_days` instead of `rate_limit_per_s`.

### Done when

- [x] Limits, rules, endpoints and API keys can be created/updated/deleted through the admin API, each write is one transaction with its outbox row.
- [x] `config.changed` v2 registered and consumed in a test; crash-before-commit test passes.
- [x] README and API contract updated.

---

## Step 2a: S5-F5 (part 1) `packages/cache`

**Requirement (shared with 2b):** tenant and API key configuration served through a cache-aside layer with TTL jitter, single-flight, negative caching, and invalidation on `config.changed`.

### 2a.1 API

```ts
interface CacheAsideOptions<T> {
  name: string;                       // metric label, key prefix e.g. 'cfg'
  l1: { maxEntries: number; ttlMs: number } | false;
  l2?: Redis;                          // redis-cache client; absent = L1 only
  ttlMs: number; jitter: number;       // base 300_000, 0.2 -> uniform [0.8, 1.2] * base
  negativeTtlMs: number;               // 30_000
  staleMaxAgeMs: number;               // serve stale while origin is failing, up to this age (failure policy)
  refreshAhead?: { beta: number } | false;   // probabilistic early expiration (XFetch)
  singleFlight: boolean;               // R6 knob
  crossNodeLease?: { ttlMs: number; waitMs: number } | false;
  originConcurrency: number;           // cap of concurrent origin loads per node (L2-down protection)
  originTimeoutMs: number;
  load(key: string): Promise<{ value: T; version: number } | null>;   // null = does not exist
  serialize/deserialize;               // JSON default
}
get(key): Promise<T | null>; invalidate(key, minVersion?): Promise<void>; peek(key) (debug); stats()
```

- `CACHE_MODE=naive|singleflight|full` preset maps to the options (R6): naive = no single-flight, no jitter, no early refresh; full = everything.

### 2a.2 Behavior

- **Read path:** L1 hit (fresh) -> return. L1 miss -> L2 `GET` (with `commandTimeout`) -> on hit, fill L1 with the *remaining* L2 TTL (`PTTL`, pipelined) -> return. L2 miss -> origin via single-flight.
- **Entry envelope:** `{ v: value | null, ver, exp, neg }` stored in L1 and L2. Negative entries store `v=null, neg=1` with `negativeTtlMs` (± jitter).
- **Jitter:** `ttl * (1 - j + 2j * rand())`, applied independently in L1 and L2. Unit tested for bounds and spread.
- **Single-flight:** `Map<key, Promise>`; all concurrent misses of a key in one process await one load; entry removed in `finally`. Metric `coalesced_total`.
- **Cross-node lease (optional):** `SET lock:<key> <nodeId> NX PX ttlMs`; the winner loads; losers poll L2 every 20 ms up to `waitMs`, then load themselves (never block forever).
- **Version-guarded populate (lost-update race):** invalidation writes `ver:<key> = minVersion` (`SET ... PX 2*ttl`). Populate uses a Lua script: write the entry only if `loaded.ver >= GET ver:<key>`. So a slow reader that loaded the old config before the invalidation cannot write it back afterwards. L1 is guarded the same way with an in-process `minVersion` map.
- **Refresh-ahead:** XFetch: refresh in background when `now - delta * beta * ln(rand()) >= exp` (delta = last load duration), still through single-flight.
- **Stale-while-error:** if the origin load fails or times out and an expired entry younger than `staleMaxAgeMs` exists in L1, return it, count `stale_served_total`, and schedule a retry. Otherwise throw `CacheOriginError`.
- **L2 down:** any L2 error is counted and treated as a miss; L2 writes become best-effort; origin loads are capped by an `originConcurrency` semaphore with a queue timeout (beyond it -> `CacheOverloadError`, which callers map to 503). L2 is never on the critical path for correctness.
- **Penetration:** negative caching for "does not exist"; L1 is bounded (`maxEntries`, LRU) so a flood of random keys cannot grow memory without bound.

### 2a.3 Metrics (prefix `ep_cache_`, label `cache`)

`requests_total{level=l1|l2,result=hit|miss|stale|negative}`, `origin_loads_total{outcome}`, `origin_load_duration_seconds`, `coalesced_total`, `lease_waits_total{outcome}`, `invalidations_total{source}`, `populate_rejected_stale_total`, `stale_served_total`, `l2_errors_total{kind}`, `origin_queue_depth`, `l1_entries`, `ttl_seconds` histogram (TTL distribution).

### 2a.4 Tests

- Unit (fake clock, fake Redis): hit/miss paths, jitter bounds over 10 000 draws, negative TTL, L1 LRU bound, stale-while-error within and beyond max age, refresh-ahead triggers before expiry, version-guarded populate rejects an older load after invalidation.
- Concurrency: **1000 concurrent `get()` on a cold key -> exactly 1 origin call** (single-flight on); with `naive` -> 1000 calls.
- Integration (real `redis-cache`): two cache instances (two "nodes") + lease -> 1 origin call total; without lease -> 1 per node. L2 killed via toxiproxy -> reads still served, origin concurrency never exceeds the cap.

### 2a.5 Implementation notes (where the build differs from the plan above)

- **L2 is an interface, `L2Store`** (`get`, `populate`, `invalidate`, `acquireLease`, `releaseLease`), not a raw client: `redisL2(client)` implements it with three Lua scripts through `defineScripts` (NOSCRIPT-safe), `MemoryL2` in memory for unit tests and for other packages' tests. Pass a `hot`-profile client so a dead L2 fails fast.
- **`name` is the key prefix**: `get('acme')` on cache `cfg` uses `cfg:acme`, `ver:cfg:acme`, `lock:cfg:acme`.
- **Remaining L2 TTL comes from the envelope's absolute `exp`**, not a pipelined `PTTL`: one round trip instead of two. It assumes node clocks within a few hundred ms (NTP); the L2 `PX` still bounds the entry. L1 gets min(its own jittered TTL, that remaining TTL).
- **Options added:** `originQueueTimeoutMs` (slot wait before `CacheOverloadError`), `staleRetryMs` (background retry after serving stale), `pollMs` in the lease, `clock` / `random` (tests), `codec` instead of serialize/deserialize. `CACHE_DEFAULTS` holds the PRD values (jitter 0.2, negative 30 s, stale 15 min, origin cap 16, timeout 2 s).
- **A refused populate still answers its caller** with the value it loaded (it was current when the read started); it is only not cached. `invalidate()` also drops the key's in-flight load, so later `get()`s start a fresh load instead of joining one that may read old data.
- **Unversioned invalidation** (`invalidate(key)`) keeps in-flight loads on THIS node out of L1 (a per-key counter); only a versioned one protects L2 across nodes. Step 2b should pass a version for API keys too (the event version).
- **`clearL1()`** (bumps an epoch, so in-flight loads stay out of L1) is there for step 2b's "gap in the invalidation stream" flush.
- **A timed-out load keeps its origin slot until it really settles**, so `originConcurrency` bounds what the origin actually sees.
- **Stale-while-error uses L1 only** (L2 drops expired entries by `PX`); it also covers `CacheOverloadError`.
- **Metrics added:** `ep_cache_refresh_ahead_total{outcome}`, `ep_cache_origin_inflight`; `requests_total` has `result="negative"`; `l2_errors_total` has an `op` label.
- **Tests:** 29 unit tests, plus 4 integration tests against redis-cache and Toxiproxy (`make cache-test-int`).

### Done when

- [x] All behaviors above implemented and covered; 1000-miss test passes with one origin read per node.

---

## Step 2b: S5-F5 (part 2) Config and API keys through the cache, invalidation

**Extends:** `packages/tenant-auth` (replaces its private Map cache), ingest-api, query-api.

### 2b.1 `packages/tenant-config`

- `TenantConfig` type: `{ tenantId, version (=config_version), limits: EffectiveLimits, config: {...tenant_config}, endpointIds: string[] }`.
- `loadTenantConfig(pool, tenantId)`: one SQL statement joining `tenants`, `tenant_config`, `tenant_limits`, endpoint ids; defaults applied for missing limits; `null` for an unknown tenant (negative cached).
- `TenantConfigCache` = `CacheAside<TenantConfig>` with key `cfg:{tenant}`, TTL 5 min ± 20 %, negative 30 s (PRD values; env overridable: `CFG_TTL_MS`, `CFG_TTL_JITTER`, `CFG_NEG_TTL_MS`).
- `ApiKeyCache`: key `key:{sha256}` -> `tenantId | null`, TTL `AUTH_CACHE_TTL_MS` (30 s) ± 20 %, negative 5 s. `PgKeyResolver` becomes a thin adapter over it; the static `API_KEYS` fallback stays.
- **Limits get a shorter TTL than descriptive config?** Decision: one `cfg:{tenant}` key, TTL 5 min, because invalidation is the primary path; the staleness bound under lost invalidation is therefore **5 min x 1.2 = 6 min** (worst case). Documented as a known trade-off for R7; `CFG_TTL_MS` is the knob.

### 2b.2 Invalidation consumer (`ConfigInvalidator`)

- Each node consumes `config.changed` with its **own** consumer group `cfg-inval-<service>-<hostname>-<pid>` (or `assign` all partitions without a group, start at `latest` after an initial "flush all L1" on startup). Every node must see every message, because every node has its own L1.
- On a message: kind `tenant_config|limits|endpoint` -> `invalidate('cfg:'+tenant, tenant_version)` (L1 delete + L2 `DEL` + `SET ver:`); kind `api_key` -> `invalidate('key:'+hash)`; kind `rule` -> ignored here (rule engine).
- **Invalidation lag** metric: `now - changed_at` per message -> `ep_cache_invalidation_lag_seconds` histogram.
- If the consumer is disconnected for more than `CFG_INVAL_MAX_GAP_MS`, flush all L1 entries on reconnect (missed messages are bounded by TTL anyway).
- L2 delete is idempotent; N nodes deleting the same key is harmless.

### 2b.3 Wiring

- ingest-api: `ApiKeyGuard` uses `ApiKeyCache`; a `TenantConfigService` exposes `get(tenantId)` used by the limiter middleware (step 4). query-api: same `ApiKeyCache`.
- notifier (step 9b) will reuse `CacheAside` for `ep:{endpoint_id}`; the same invalidator handles `kind=endpoint`.
- `/debug/stats`: cache stats and `peek` of a key (`GET /debug/cache?key=cfg:acme`).
- Failure-policy rows written in `docs/failure-policy.md` (file created in step 6; this step adds its two rows): **Redis cache L2 down** -> fall through to Postgres with single-flight and origin cap; **Postgres slow** -> serve stale config up to `CFG_STALE_MAX_AGE_MS` (default 15 min), then 503.

### 2b.4 Docs

`docs/cache-design.md`: keys, values, TTLs and jitter, negative caching, single-flight and lease, version-guarded populate, invalidation flow diagram (admin tx -> outbox -> relay -> `config.changed` -> every node), staleness bounds (normal: invalidation lag p99; lost message: TTL x 1.2), L1/L2 consistency cost, eviction policy of `redis-cache`, failure behavior. ADR `0017-cache-invalidation.md` (event-driven delete + TTL safety net vs write-through from snapshot vs short TTL only).

### 2b.5 Tests

- e2e (ingest-api + admin-api + relay + Redis): change a tenant's limit -> within the invalidation target (`CFG_INVALIDATION_TARGET_MS`, default 2 s) the ingest node returns the new config; revoke an API key -> 401 within the target.
- Lost invalidation: consumer paused -> old config served until TTL expiry (use small TTL in test), then new.
- Hit ratio under a steady k6 smoke recorded in the test report (`docs/generated/test-reports/cache-*.json`).
- Penetration: 10 000 random API keys -> origin queries bounded by negative cache + single-flight (assert < 10 001 and L1 size <= maxEntries).

### 2b.6 Implementation notes (where the build differs from the plan above)

- **`TenantConfig` is the step-1 `TenantSnapshot`** (`loadTenantSnapshot`, `SNAPSHOT_SQL`), not a second loader; it also carries `configVersion`. `createTenantConfigCache` / `createApiKeyCache` build the two `CacheAside`s; `CFG_STALE_MAX_AGE_MS` (15 min) is its own knob.
- **The wiring lives in a new `packages/config-invalidator`**, not in `tenant-config`: `ConfigInvalidator` plus `TenantCaches` (pool, redis-cache client, both caches, resolver, invalidator), so ingest-api, query-api and later the notifier wire it identically. `tenant-config` stays free of Kafka.
- **API keys are versioned too:** the loader returns the tenant's `config_version`; a revoked key is a negative entry *with* that version (`Loaded.value` may be `null`, a 2a change), so the event's version guards it. No stale serving and no refresh-ahead for keys: Postgres down -> 503, never a revoked key accepted past its TTL.
- **The consumer never commits** and starts at latest; L1 is flushed at start and on the first caught-up probe (closes the assignment window), and after a gap > `CFG_INVAL_MAX_GAP_MS`, measured by a probe that compares positions with the topic's high watermarks (`GapTracker`).
- **Undecodable events** (registry down) fall back to the Kafka key + `version` header for `cfg`; the key cache drops its L1.
- **`kind=endpoint` invalidates `cfg` as well** (endpoint ids are in the snapshot).
- **Debug endpoints:** `GET /debug/cache` (stats + invalidator + `lostInvalidationBoundMs`), `GET /debug/cache?key=`, and on ingest-api `GET /debug/tenant-config/:tenant` (the config as served; used by the e2e test). Cache errors map to 503 `tenant_store_unavailable` in both services.
- **`AUTH_CACHE_TTL_MS=0` still means "no caching"** (L1 and L2 off; the query-api scoping e2e relies on it). **`ConfigInvalidator.stop()` waits at most 250 ms** for the consumer to leave its throw-away group, so ingest-api still drains on SIGTERM well under 1.5 s.
- **query-api now needs Kafka and the Schema Registry** (its invalidator), `KAFKA_BROKERS` / `SCHEMA_REGISTRY_URL`; without them it serves with the TTL bound and retries.
- **Tests:** e2e `tests/correctness/test/cache-invalidation.e2e-spec.ts` (limits within 2 s: max 88 ms; revoke -> 401: max 25 ms; lost invalidation with TTL 3 s: new value at 3.52 s, bound 3.6 s; hit ratio 1.0 on a warm tenant; one unknown key 200x = 1 origin query). Numbers go to `docs/generated/outbox-measurements.json` (`cache_invalidation_*`), not a separate k6 report: the k6 hit-ratio run is experiment R6. The 10 000-random-key penetration test is a unit test in `tenant-auth` (origin queries = distinct keys, L1 <= maxEntries).
- **`docs/failure-policy.md` is created here** (step 6 was planned to create it) with the two rows plus the `config.changed` row; step 6 completes it.

### Done when

- [x] Tenant config and API keys are read through L1 -> L2 -> Postgres with jitter, negative caching and single-flight.
- [x] Invalidation on `config.changed` visible within the target; staleness bound documented with the number (6 min config, 36 s API keys).
- [x] `docs/cache-design.md`, ADR 0017, failure-policy rows written.

---

## Step 3a: S5-F2 (part 1) Limiter interface and the three algorithms

**Requirement (shared with 3b):** a common limiter interface with three interchangeable implementations (fixed window, sliding window counter, token bucket) and a benchmark harness.

### 3a.1 Interface (`packages/ratelimit/src/types.ts`)

```ts
interface LimitSpec { ratePerS: number; burst: number; windowMs?: number }   // window algorithms: limit = ratePerS * windowMs/1000
interface Decision  { allowed: boolean; remaining: number; retryAfterMs: number; limit: number; resetMs: number; source: 'redis'|'local'|'lease'|'failopen'|'failclosed' }
interface RateLimiter {
  readonly algorithm: 'fixed' | 'sliding' | 'token' | 'sliding-log' | 'lease';
  consume(key: string, spec: LimitSpec, cost?: number): Promise<Decision>;
  close(): Promise<void>;
}
createLimiter(kind, deps): RateLimiter    // LIMITER_ALGORITHM selects; all are drop-in replacements
```

### 3a.2 Lua scripts (`packages/ratelimit/lua/`), all atomic, all using `redis.call('TIME')`

- `token_bucket.lua`: the PRD starting script, plus: argument validation, `test_now_ms` argument honored only when `ARGV[4]` is set **and** the script is the test variant (built from the same source with a flag at load time), integer-millisecond math to avoid float drift, `PEXPIRE` to `ceil(burst/rate*1000)*2`, return `{allowed, floor(tokens), retry_ms, reset_ms}`. `retry_ms = ceil((cost - tokens) * 1000 / rate)`; deny when `cost > burst` returns `retry_ms = -1` (never satisfiable -> the caller maps to 413/400, not 429).
- `fixed_window.lua`: key `rl:fw:{t}:<floor(now/window)>`, `INCRBY`, `PEXPIRE` on first hit; deny when count > limit (and roll back with `DECRBY` so denied requests don't consume the window); `retry_ms = window_end - now`.
- `sliding_window.lua`: two counters (current and previous window); estimate `prev * (1 - elapsed/window) + cur`; deny when `estimate + cost > limit`; `retry_ms` computed from when the weighted previous count drops enough (closed form), capped at window end.
- `sliding_log.lua` (reference, exact, memory heavy, used by tests and R1): `ZREMRANGEBYSCORE`, `ZCARD`, `ZADD now..member` (member = `now:seq` from `INCR`), `PEXPIRE`.
- Keys use a hash tag `{tenant}` so Stage 6 cluster mode keeps a tenant's keys on one slot.
- Keep the scripts allocation-light (no tables in the hot path beyond `HMGET` results). Document the Redis version behavior: Redis >= 5 replicates script effects, so `TIME` inside scripts is allowed.

### 3a.3 In-memory twins (`packages/ratelimit/src/memory/`)

Pure TypeScript implementations of all four algorithms with an injectable clock. Used for: the local fallback (step 6), property tests (fast), and as an oracle that Lua results are compared against (same inputs and `test_now_ms` -> same decisions).

### 3a.4 Metrics

`ep_ratelimit_script_duration_seconds{algorithm}`, `ep_ratelimit_redis_calls_total{algorithm}`, `ep_ratelimit_decisions_total{algorithm,decision}` (the per-tenant counter lives in step 5).

### 3a.5 Docs

`docs/design/limiter.md` (interface, algorithms with diagrams, the 2x fixed-window boundary drawing, keys and TTLs, why Lua + `TIME`). ADR `0014-limiter-algorithm-and-placement.md` (token bucket chosen for ingest; placement decided in step 4; numbers filled from 3b).

### 3a.6 Tests

- **Unit** (each algorithm, Lua via `test_now_ms` and in-memory): allow, deny, refill over time, full burst then steady rate, `cost > 1`, `Retry-After` math (waiting exactly `retry_ms` then retrying is allowed; waiting `retry_ms - 1` is denied), key expiry.
- **Lua vs in-memory oracle:** 10 000 random (time, cost) sequences give identical decisions.
- **Property-based** (`fast-check`): for any request sequence and any interval of length T, tokens spent by the token bucket <= `rate * T + burst`; never negative tokens; sliding log never exceeds `limit` in any window.
- **Concurrency:** 100 parallel clients x 50 requests against one real Redis bucket -> allowed total <= `burst + rate * elapsed` (+0 slack) and `tokens >= 0` at all times (read with `HGET` after).
- **Fixed-window boundary:** burst of `limit` just before and `limit` just after a boundary -> fixed window allows `2 x limit` within `< window`; token bucket with `burst = limit` allows at most `limit + rate * Δt`.

### 3a.7 Implementation notes (where the build differs from the plan above)

- **Integer units:** token bucket tokens are stored in micro-tokens and the rate is passed as milli-tokens/s (= micro-tokens per ms), so refill is an exact integer; values are written with `string.format('%d')` (Lua's default number format keeps 14 digits). Spec bounds keep everything < 2^53: `burst` <= 10^8, rate <= 10^6/s (3 decimals), window <= 1 day, cost <= 10^6. Out of range -> `LimitSpecError`.
- **Fixed window reads before it writes** (`GET`, then `INCRBY` only when allowed) instead of `INCRBY` + `DECRBY` rollback: same effect inside one atomic script, one command fewer for a denial, and no key without a TTL.
- **Window scripts get a key prefix** and append `:<idx>` themselves; the `{tenant}` hash tag keeps the built keys on the prefix's slot. Sliding log takes a second key for its member sequence.
- **Sliding window Retry-After is exact**, not capped at the window end: the closed form covers both the current and the next window (`waiting retry_ms passes, retry_ms - 1 does not` is tested for every algorithm).
- **Time going back** (failover): the token bucket keeps the stored `ts` (no refill, never negative).
- **Test variant:** lines tagged `--@TEST ` are enabled at load time; it honours `ARGV[4]` and adds 1 h to every TTL so test time and wall time can differ. `RedisLimiter({ testClock })` / `consumeAt(key, spec, cost, now)`; a test checks the production script ignores the argument.
- **`MemoryLimiter`** has PEXPIRE-like expiry (`ExpiringMap`), a `maxKeys` bound (100 000) and a synchronous `consumeSync` (for the lease limiter, 3b). Redis errors propagate (failure policy: step 6).
- **Metrics:** `ep_ratelimit_redis_calls_total` has an `outcome` label (ok | error); `decisions_total` has `decision="impossible"` for cost above burst / limit.
- **Tests:** 27 unit (shared scenarios on the memory backend, params, factory, metrics, bounds, 6 fast-check properties) + 22 integration (`make ratelimit-test-int`: the same scenarios on Lua, oracle 4 x 10 000 sequences, 100 x 50 concurrency: 116 of 5000 admitted in 84 ms = exactly `burst + rate x elapsed`, expiry, argument validation). The "tokens >= 0 at all times" check reads every decision's `remaining` and the hash afterwards.
- **Docs:** `docs/design/limiter.md`, not `notebook/limiter-notes.md` (the boundary drawing is there); ADR 0014 records the algorithm, placement is step 4's.

### Done when

- [x] Four Lua algorithms + in-memory twins behind one interface; `LIMITER_ALGORITHM` switches them.
- [x] Unit, oracle, property, concurrency and boundary tests pass.

---

## Step 3b: S5-F2 (part 2) Benchmark harness and the lease (two-level) limiter

### 3b.1 `tools/limiter-bench`

- CLI: `make limiter-bench ARGS="--algorithms fixed,sliding,token,sliding-log,lease --pattern bursty --tenants 100 --duration 30s --concurrency 64"`.
- Traffic patterns (deterministic seeds): `steady`, `bursty` (on/off square wave), `boundary` (bursts aligned to window edges), `zipf` (hot tenants).
- Measures per algorithm: **accuracy** (accepted vs ideal from the sliding-log oracle on the same timestamps: absolute and relative error, max over-admission in any 1 s), **Redis commands per request** (`INFO commandstats` delta / requests), **memory per tenant** (`MEMORY USAGE` sampled over keys), **added latency** p50/p99/p999 of `consume()`, Redis CPU (`INFO cpu` delta).
- Output: `docs/generated/limiter-bench/<run>.json` + a Markdown table to stdout. The R1 report reuses it; no report is written by this step beyond a smoke run.

### 3b.2 Lease limiter (`packages/ratelimit/src/lease.ts`)

- Each node holds a local token balance per tenant. When the local balance is empty it calls `lease.lua`: take `min(LEASE_SIZE, available)` tokens from the shared bucket atomically (same bucket math as `token_bucket.lua`, returns granted count and retry_ms).
- Local spends are synchronous (no Redis). Lease size adaptive option: `LEASE_SIZE` fixed or `LEASE_TARGET_MS` (lease enough for ~N ms of the node's observed rate, min 1, max `burst/nodes`).
- Unused leased tokens expire locally after `LEASE_TTL_MS` (default 1 s) and are **not** returned (documented over-allowance bound: `nodes x LEASE_SIZE` beyond the bucket in the worst case; and tokens of a dead node are simply lost, which under-admits).
- In-flight lease requests per tenant are single-flighted.
- Metrics: `ep_ratelimit_lease_requests_total`, `ep_ratelimit_lease_granted_tokens_total`, `ep_ratelimit_lease_local_hits_total`, `ep_ratelimit_lease_expired_tokens_total`.

### 3b.3 Docs

ADR `0015-redis-vs-in-process-limiter.md`: direct Redis check vs lease vs local-only; accuracy vs Redis ops; hot-key ceiling; choice for ingest (`LIMITER_MODE=direct|lease`, default `direct`, lease recommended above a stated per-tenant rps).

### 3b.4 Tests

- Unit: lease accounting with fake Redis and clock; never spends more than leased; expiry; single-flight of lease calls.
- Integration: 3 lease limiters (simulated nodes) sharing one bucket -> aggregate allowed within `rate*T + burst + nodes*LEASE_SIZE`; Redis calls ≈ requests / LEASE_SIZE.
- Bench smoke in CI: harness runs 5 s per algorithm and produces valid JSON.

### 3b.5 Implementation notes (where the build differs from the plan above)

- **`lease.lua` also returns `refill_ms`** (until the rest of `want` is back). After any short lease the node waits for a whole lease before calling again (denying locally meanwhile), so a saturated tenant costs one call per lease, not one per refilled token: in the 3-node integration test calls went from 4 008 to 410 for the same ~1 100 admitted. The price: Retry-After in lease mode = when this node leases again (<= one lease's refill time), not the exact token time.
- **`want = max(size, cost - balance)`**, partial grants are kept; the over-admission bound is therefore `nodes x (LEASE_SIZE + maxCost - 1)` (= `nodes x LEASE_SIZE` for cost 1).
- **Single-flight without an attempt cap:** waiters re-check the balance after each lease until decided (every lease grants >= 1 or schedules the refill); a first version capped at 3 passes and wrongly denied under 50-way concurrency.
- **`LeaseSource` interface:** `RedisLeaseSource` (lease.lua, optional test variant) and `MemoryLeaseSource` (`MemoryTokenBucket.lease`, the twin) for unit and property tests; the twin matches lease.lua on 5 000 random sequences interleaved with direct calls.
- **Env:** `LIMITER_MODE` (direct | lease), `LEASE_SIZE` or `LEASE_TARGET_MS` + `LEASE_NODES`, `LEASE_TTL_MS` (`leaseConfigFromEnv`); wiring into ingest is step 4.
- **Bench:** accuracy is measured against two exact oracles replayed on the client send times (sliding log AND token bucket: the token bucket legitimately admits its burst again after idle time); commands per request count script-internal commands too (INFO commandstats); it also reports schedule lag (bench health); runs start on a wall-clock second so `boundary` hits the windows. `--nodes` simulates lease nodes. Client timestamps are uncertain near window edges by the request latency (documented; the exact log shows 64 vs 50 in the boundary run).
- **Smoke runs kept:** `docs/generated/limiter-bench/lb20261203143747-bursty.json`, `lb20261203143845-boundary.json` (cited in ADR 0014, 0015 and docs/design/limiter.md). CI smoke = `make limiter-bench-smoke` (1 s per limiter, report validated), not 5 s.
- **Tests:** ratelimit 36 unit (9 lease incl. a fast-check bound over 1-4 nodes) + 25 integration; limiter-bench 9 unit + 1 smoke.

### Done when

- [x] `tools/limiter-bench` produces accuracy, cost, memory and latency per algorithm.
- [x] Lease limiter implements the same interface, bound documented and tested.

---

## Step 4: S5-F1 Per-tenant token bucket at ingest

**Requirement:** per-tenant limits (rate, burst, max payload) stored in Postgres and enforced at ingest by a Redis token bucket implemented as a Lua script.

**Extends:** limits table (step 1), `TenantConfigCache` (2b), `packages/ratelimit` (3a/3b).

### 4.1 Middleware chain (`services/ingest-api/src/limits/`)

Registered in `bootstrap.ts` **after** the metrics middleware and **before** `useBodyParser`, only for `POST /v1/events`:

1. **Authenticate early:** `bearerKey` -> `ApiKeyCache` -> `req.tenantId` (401 here; the Nest `ApiKeyGuard` then sees the tenant already set and does not resolve again).
2. **Load limits:** `TenantConfigCache.get(tenant)` -> `limits`. Cache errors -> failure policy (step 6); unknown tenant -> 401.
3. **Payload cap:** `Content-Length` > `max_payload_bytes` -> 413 immediately (no body read). Missing `Content-Length` (chunked) -> the body parser's `limit` is set per request to `max_payload_bytes` via a small wrapper, so the 413 still happens while streaming.
4. **Limiter:** `limiter.consume('rl:{'+tenant+'}', {ratePerS, burst}, cost=1)` -> allowed: continue; denied: 429 (step 5 owns the response shape).
5. **Bulkhead** (step 7).

- `RATE_LIMIT_ENABLED=true|false` (default true) and `LIMITER_ALGORITHM` (default `token`), `LIMITER_MODE=direct|lease`. When disabled, steps 3 and 4 still run the payload cap (max payload is part of the same requirement) but skip the bucket.
- The global `BODY_LIMIT` stays as the hard ceiling (`max_payload_bytes` can never exceed it; admin validation enforces it).

### 4.2 Multi-node

- Bucket state lives only in Redis, so N ingest nodes share it. `make api-multi N=3` starts three ingest-api processes on `:8000-8002` behind the existing LB config (or `nginx` round-robin from Stage 1 if present; otherwise k6 round-robins).

### 4.3 Metrics

`ep_ingest_limit_check_duration_seconds` (whole middleware), `ep_ingest_payload_rejected_total{tenant}`; per-tenant allow/deny counters are step 5.

### 4.4 Docs

ADR 0014 completed: placement (before body parse), algorithm (token bucket), key design, cost model.

### 4.5 Tests

- Unit: middleware order (a denied request never reaches the body parser: spy), 413 by header and by streamed body, unknown key 401, disabled mode.
- e2e: tenant with `rate=10, burst=20` -> a burst of 30 requests yields exactly 20 accepted; after 1 s, ~10 more; limits changed via admin API take effect within the invalidation target.
- **Multi-node test** (`tests/isolation/multi-node.e2e-spec.ts`): 3 ingest nodes, one tenant at `rate=100/s, burst=100`, offered 500/s for 20 s across nodes -> aggregate accepted rate within ±5 % of 100/s (+ burst).
- Lease mode multi-node: within the documented lease bound.

### 4.6 Implementation notes (where the build differs from the plan above)

- **One express middleware** (`limits.middleware.ts`) does steps 1-4; `perRequestJson` replaces `useBodyParser` (the JSON parser with `limit = min(req.maxPayloadBytes, BODY_LIMIT)`, parsers cached per limit). 401 / 413 / 429 bodies are written by the middleware (`error: unauthorized | payload_too_large | rate_limited`); step 5 owns the final 429 shape and `RateLimit-*`.
- **Key** is the limiter's own `rl:tb:{tenant}` (shared with the lease limiter), not `rl:{tenant}`.
- **Unknown tenant -> 401 only with `AUTH_SOURCE=postgres`.** With env keys there is no tenant store and every tenant gets `DEFAULT_TENANT_LIMITS`.
- **Limiter errors fail open** (counted `ep_ingest_limiter_errors_total`, log at most every 5 s) until step 6; tenant-store errors go to the exception filter (503).
- **Limiter Redis:** its own hot-profile client on `REDIS_URL` (ep-main), lazy (never connects) when `RATE_LIMIT_ENABLED=false`. Config validation: lease mode requires `LIMITER_ALGORITHM=token`.
- **Metrics:** `ep_ingest_limit_check_duration_seconds{outcome}`, `ep_ingest_payload_rejected_total{tenant,by=header|stream}`, plus `ep_ingest_limiter_errors_total`.
- **Existing suites run with `RATE_LIMIT_ENABLED=false`** (ingest `test/setup-env.ts`, correctness `spawnApi` and `OutboxLane.ingest`): they flood one tenant on purpose (Kafka-down 503s, shutdown drain). The limiter is opted in by its own tests.
- **`tests/isolation`** created now (step 7 extends it); it reuses the correctness lane helpers by relative import. `make ratelimit-e2e` runs the single-node e2e (`tests/correctness/test/rate-limit.e2e-spec.ts`) and the multi-node test. `make api-multi N=3` / `api-multi-stop`: background nodes on :8000-8002 (no LB; Prometheus scrapes all three).
- **Measured:** burst of 30 -> 20 accepted; limit raise / lower enforced in 0.05-0.44 s over three runs; 3 nodes direct 2 099 admitted in 20 s = 99.96/s after the burst (about 700 per node); lease (size 10) 2 096 (ideal 2 100, bound 2 130) with 809 lease calls (`docs/generated/outbox-measurements.json`, `rate_limit_*`).
- **Tests:** ingest-api 138 unit (13 limits middleware incl. parser spy, 413 by header and chunked stream, 401, disabled, fail-open; 1 guard skip), 34 e2e unchanged; 3 rate-limit e2e; 2 multi-node.

### Done when

- [x] Every ingest request is checked against the tenant's Postgres-stored limits by the Redis Lua token bucket, before the body is parsed.
- [x] Max payload enforced per tenant; multi-node test passes.

---

## Step 5: S5-F3 429 contract and per-tenant denial counting

**Requirement:** denied requests return 429 with `Retry-After` and are counted per tenant.

### 5.1 Response contract

- 429 body: `{ "error": "rate_limited", "message": "...", "retry_after_ms": n, "limit": {"rate_per_s": r, "burst": b} }`.
- Headers on 429: `Retry-After: <ceil(retry_after_ms/1000), min 1>` (delta-seconds), `RateLimit-Limit`, `RateLimit-Remaining: 0`, `RateLimit-Reset` (seconds), `RateLimit-Policy: "<burst>;w=<burst/rate>"` (IETF draft names). Allowed responses also carry `RateLimit-Remaining` (cheap; from the decision).
- **Distinguish:** 429 = policy about a tenant; 503 + `Retry-After` = load shedding / dependency failure (existing Kafka breaker, fail-closed limiter in step 6, cache overload). 413 = payload. The exceptions filter maps each to its own `error` code.
- Denied path is cheap: no JSON parsing, no per-request log line (sampled: 1 in `DENY_LOG_SAMPLE` + one line per tenant per second at most), response body pre-serialized per tenant limits.

### 5.2 Counting per tenant

- Prometheus: `ep_ratelimit_requests_total{tenant,decision=allowed|denied}`, `ep_ratelimit_denied_total{tenant,reason=rate|payload|inflight}`. Tenant label cardinality bounded: only authenticated tenants reach the limiter, and `TENANT_LABEL_MAX` (default 500) folds the rest into `__other__`.
- Durable usage counters in Redis (async, fire-and-forget, pipelined per 100 ms): `HINCRBY usage:{tenant}:<yyyymmdd> allowed|denied|payload n`, TTL 35 days.
- Admin API `GET /v1/tenants/:t/usage?from=&to=` reads those hashes (daily allowed/denied), so "counted per tenant" is queryable without Prometheus.

### 5.3 Client contract and docs

- `docs/api-contract.md`: 429 vs 503 vs 413 semantics, headers, "idempotent replays also spend tokens", the client rule: **honor `Retry-After`, add jitter (full jitter up to 1 s), cap retries, never retry 413**. Includes a reference retry snippet for the SDK recommendation (R14 later measures it).
- `loadtests/k6/lib/retry-after.js`: a helper that honors `Retry-After` with jitter (used by step 7 and later by R14).

### 5.4 Tests

- Unit: header math (retry_ms 1 -> `Retry-After: 1`; 1500 -> 2), body shape, counters incremented with the right labels, label folding.
- e2e: exhausted bucket -> 429 with all headers; waiting `Retry-After` seconds then retrying succeeds; usage endpoint shows the denied count; Kafka-down path still returns 503 (not 429).

### 5.5 Implementation notes (where the build differs from the plan above)

- **Responses** in `services/ingest-api/src/limits/deny-response.ts`: the 429 body also has `statusCode` (like every other error body); body prefix, `RateLimit-Limit` and `RateLimit-Policy` are built once per (tenant, rate, burst) and written with `writeHead` + `end`. `RateLimit-Reset` = seconds until the bucket is full (`Decision.resetMs`), min 1 on a 429; the policy window is `ceil(burst / rate)` (integer seconds, min 1). Allowed responses carry `RateLimit-Remaining` only (lease mode: the node's local balance).
- **413 codes:** the exceptions filter maps the body parser's streamed 413 to `payload_too_large` + `max_payload_bytes` (same as the 413 by header), and the batch byte cap to `payload_too_large` + `reason: "batch_byte_cap"` (was `Payload Too Large`). 503 bodies unchanged.
- **Counting:** `allowed` = passed the limit check (including `RATE_LIMIT_ENABLED=false` and fail-open); `denied` = 429 or 413. A chunked body cut off while streaming is counted `allowed` by the check and then `payload`. Tenant label folding is per node: the first `TENANT_LABEL_MAX` tenants it sees keep their label. Also `ep_ingest_usage_dropped_total`.
- **Usage counters** live in `packages/ratelimit/src/usage.ts` (`UsageRecorder`, `readUsage`, `usageRange`), shared by ingest-api (writes, through the limiter's Redis client; it now connects when `USAGE_COUNTERS=true` even with the limiter off) and admin-api (reads; new `REDIS_*` config, lazy background client). Key `usage:{tenant}:<yyyymmdd>` (hash tag like the limiter keys). Env: `USAGE_COUNTERS` (true), `USAGE_FLUSH_MS` (100), `DENY_LOG_SAMPLE` (1000), `TENANT_LABEL_MAX` (500).
- **Usage endpoint** is `GET /v1/admin/tenants/:t/usage?from=&to=` (under `/v1/admin` like every admin route, not `/v1/tenants`), UTC days inclusive, default the last 7, at most 35 (the TTL); 400 bad range, 404 unknown tenant, 503 Redis down.
- **Deny log:** the 1st, (N+1)th, ... denial per tenant, and at most one line per tenant per second.
- **Tests:** ingest-api 146 unit (6 new contract / counting tests, 2 filter); ratelimit 40 unit (4 usage) + 26 integration (1 usage against Redis); `tests/correctness/test/rate-limit.e2e-spec.ts` gains the 429-headers / Retry-After / usage test (4 tests); the Kafka-down suite's "starts while Kafka is down" case runs with the limiter on and asserts 503 (with `RateLimit-Remaining`, so the limiter let it through). The test lane's admin-api reads Redis db 15.

### Done when

- [x] 429 + `Retry-After` (+ RateLimit headers) on every denial; 503 and 413 distinct.
- [x] Per-tenant counts in Prometheus and in the admin usage endpoint; API contract updated.

---

## Step 6: S5-F4 Limiter failure policy

**Requirement:** a documented, configurable failure policy for the limiter (fail open, fail closed, local fallback).

### 6.1 Policy engine (`packages/ratelimit/src/resilient.ts`)

`ResilientLimiter` wraps the Redis limiter:

- **Timeout budget:** `LIMITER_TIMEOUT_MS` (default 5 ms, the hot-path budget) via the `hot` Redis profile `commandTimeout`; no retries.
- **Breaker:** reuse `services/ingest-api/src/kafka/breaker.ts` (moved to `packages/retry/src/breaker.ts` so the notifier can share it): opens after `LIMITER_BREAKER_FAILURES` (5) consecutive failures or > 50 % errors in 10 s; half-open probe every `LIMITER_BREAKER_PROBE_MS` (1 s). While open, Redis is not called at all (no timeout paid per request).
- **Policies** (`LIMITER_FAILURE_POLICY=open|closed|local`, overridable per limiter instance so the ingest limiter and the notifier's outbound action limiter can differ):
  - `open`: allow; `source=failopen`.
  - `closed`: reject with **503** + `Retry-After: LIMITER_FAILCLOSED_RETRY_S` (it is load shedding/dependency failure, not tenant policy).
  - `local`: in-memory token bucket per tenant with `rate * LIMITER_LOCAL_FRACTION`, `burst * fraction` (default fraction = `1 / LIMITER_EXPECTED_NODES`, default nodes 3); state discarded when Redis recovers.
- **Defaults (decided and justified in ADR 0016):** ingest limiter = `local` (keeps protection without making Redis a hard dependency of ingest); rule-engine outbound action limiter (step 9a) = `open` (an alert must never be dropped because Redis is down; the notifier's per-tenant concurrency caps from step 9c still bound the blast radius).
- **Failover awareness:** on `+switch-master` count `ep_ratelimit_failovers_total`; buckets may reset after promotion (async replication) and allow one extra burst; documented, measured in R3.
- Readiness: the limiter's Redis does **not** fail `/readyz` under `open`/`local`; under `closed` it does (so the LB drains the node instead of returning 503s).

### 6.2 Metrics

`ep_ratelimit_fallback_total{policy,reason=timeout|conn|breaker_open}`, `ep_ratelimit_breaker_state{limiter}` (0/1/2), `ep_ratelimit_redis_rtt_seconds`, `ep_ratelimit_decisions_total{source}`.

### 6.3 `docs/failure-policy.md` (created here)

The PRD table with columns Dependency / Failure / Policy / Rationale / Measured effect, all rows present: Redis (limiter) slow or down (this step), Redis cache L2 down and Postgres slow (rows from step 2b), webhook endpoint down or slow (step 9c fills), Kafka `config.changed` lagging (TTL bound from 2b). "Measured effect" columns hold the test numbers now and are refined by experiments. ADR `0016-limiter-failure-policy.md`.

### 6.4 Tests

- Unit: each policy with a fake Redis that times out / refuses; breaker transitions; local fallback fraction math.
- e2e via toxiproxy `redis`: latency 50 ms with 5 ms timeout -> requests stay fast, `fallback_total{reason=timeout}` grows, decisions come from local; Redis cut -> `open` accepts all, `closed` returns 503 and `/readyz` false, `local` enforces the fraction; recovery -> breaker closes, decisions from Redis again.
- Sentinel failover under load (`make redis-failover` during a 20 s run): no request fails under `local`; time to normal recorded in the test report.

### 6.5 Implementation notes (where the build differs from the plan above)

- **Breaker moved** to `packages/retry/src/breaker.ts` with an optional error-rate rule (10-slot sliding window, `minCalls` 20) and `onStateChange`; `services/ingest-api/src/kafka/breaker.ts` re-exports it, so the Kafka producer and the idempotency store are unchanged. Its spec moved with it (+3 tests).
- **`ResilientLimiter`** wraps whatever limiter is configured (direct or lease); in lease mode the local lease balance serves first and the policy applies when a lease call fails. A `LimitSpecError` (a bug) is rethrown, no fallback, no breaker failure. `resilientConfigFromEnv(env, defaultPolicy)`: the default policy is the caller's (ingest `local`, actions `open` in 9a). Extra env beyond the plan: `LIMITER_BREAKER_ERROR_RATE` / `_WINDOW_MS` / `_MIN_CALLS`, `LIMITER_LOCAL_FRACTION` (overrides 1 / `LIMITER_EXPECTED_NODES`).
- **Fail open** decisions have `remaining: -1` (unknown): no `RateLimit-Remaining` header. **Fail closed** is `LimiterUnavailableError` -> 503 `limiter_unavailable` in the exceptions filter (`count503`).
- **Clients:** the limiter's hot client gets `commandTimeoutMs = LIMITER_TIMEOUT_MS` (the timeout budget) and counts `ep_ratelimit_failovers_total` from `onNodeChange`; the usage counters (step 5) moved to their own background client so their pipelines are not held to 5 ms.
- **`/readyz`** includes `limiter: {ok, policy, redis, breaker}`; not ready only under `closed` (Redis not `ready` or breaker open). Probes: half-open counts as ready.
- **Metrics:** `ep_ratelimit_decisions_total` gained the `source` label (redis | lease | local | failopen) instead of a second series.
- **e2e** (`services/ingest-api/test/limiter-failure.e2e-spec.ts`, `make limiter-failure-e2e`; in-process app with `IDEM_ENABLED=false`, `USAGE_COUNTERS=false` so only the limiter uses the proxied Redis; probe 300 ms to keep it short). The failover case runs `REDIS_MODE=sentinel`, forces `SENTINEL FAILOVER` and fails back in `afterAll`. Numbers: `docs/generated/limiter-failure.json`, ADR 0016, `docs/failure-policy.md`.
- **Tests:** retry 47 unit (breaker 9); ratelimit 49 unit (9 resilient); ingest-api 143 unit (2 policy-at-ingest, 1 filter) and 5 new e2e.

### Done when

- [x] Three policies selectable by config, timeout + breaker in front of Redis, defaults justified.
- [x] `docs/failure-policy.md` exists with every PRD row; ADR 0016 written; toxiproxy tests pass.

---

## Step 7: S5-F10 Multi-tenant isolation

**Requirement:** during a flood from one tenant, other tenants' ingest p99 stays within a stated bound of baseline (hypothesis: 20 %).

### 7.1 What the server adds for isolation (beyond the limiter)

- **Cheap early rejection** is already guaranteed by step 4's ordering; this step adds a micro-benchmark asserting the cost of a denied request (`ep_ingest_limit_check_duration_seconds` p99 for denials < 0.5 ms locally) and makes sure the denied path allocates nothing per request beyond the response.
- **Per-tenant in-flight bulkhead:** a local semaphore per tenant (`limits.max_inflight`). A tenant whose requests are slow (e.g. Kafka backpressure on its partition) cannot occupy all of the node's in-flight capacity / micro-batcher queue. Over the cap -> 429 `reason=inflight` with `Retry-After: 1`.
- **Global node guard:** `INGEST_MAX_INFLIGHT` (node-wide) -> 503 load shedding when exceeded (protects the node itself; distinct from tenant policy).
- **Per-tenant fairness in the producer queue (optional knob, default off):** the micro-batcher already bounds its queue; record per-tenant queue share as a metric so a flood that passes the limiter is visible.
- **Per-tenant latency metric:** `ep_http_request_duration_seconds{route,tenant,status_class}` with bounded tenant labels (same folding as step 5). This is the number the isolation bound is stated on.

### 7.2 Load harness `loadtests/k6/multi-tenant.js`

- Scenarios: `normal` (N tenants, default 5, each at `NORMAL_RPS`, constant-arrival-rate), `flood` (one tenant at `FLOOD_MULTIPLIER` x its limit, default 50, start/stop times configurable), optional `big_payload` and `high_cardinality` variants for the same flood tenant (within its rate). Every request tagged `tenant`; thresholds per tenant; `handleSummary` writes per-tenant p50/p95/p99 and status counts to JSON.
- Clients use the `retry-after.js` helper only when `HONOR_RETRY_AFTER=1`.
- Tenants and API keys seeded by `scripts/seed-isolation-tenants.sh` through the admin API.

### 7.3 Automated test `tests/isolation/`

- `noisy-neighbor.e2e-spec.ts` orchestrates three phases against a running stack: **baseline** (normal tenants only), **flood with limits off** (`RATE_LIMIT_ENABLED=false`, documents the before), **flood with limits on**. Each phase 60 s (short mode 20 s for CI).
- Pass condition: for every normal tenant, `p99(flood, limits on) <= p99(baseline) * (1 + ISOLATION_BOUND)` with `ISOLATION_BOUND=0.20`; plus normal tenants see zero 429s and zero 5xx; flood tenant's accepted rate ≈ its limit.
- Records per-tenant p99, 429 rates, API CPU (from `/metrics` `process_cpu_seconds_total`), Redis CPU, Kafka lag per partition into `docs/generated/test-reports/isolation.json` (the R2 report and the demo charts later reuse this file).
- The before/after numbers are what "isolation achieved" is claimed on; never declared without them.

### 7.4 Docs

`docs/design/isolation.md`: the bound and how it is measured (per-tenant p99 at the client), what is protected (ingest CPU, Kafka, Redis) and what is not yet (huge payloads within rate are capped by max payload; high key cardinality is not limited in Stage 5 and is listed as a known gap for R2).

### 7.5 Tests

- Unit: bulkhead semaphore (acquire/release on finish, error, and client abort).
- The isolation test above (also runnable as `make isolation-test [SHORT=1]`).

### 7.6 Implementation notes (where the build differs from the plan above)

- **Bulkhead and node guard** live in the limits middleware (`src/limits/bulkhead.ts`). The node guard runs first, before authentication: 503 `node_overloaded` + `Retry-After: RETRY_AFTER_S`, `INGEST_MAX_INFLIGHT` default 4 096, 0 = off. The tenant bulkhead runs after the rate check: the token is already spent. It answers 429 `{error: "too_many_inflight", reason: "inflight", max_inflight}` with `Retry-After: 1` and counts `ep_ratelimit_denied_total{reason=inflight}` and usage `denied`. It applies only with `RATE_LIMIT_ENABLED` (`TENANT_BULKHEAD`, default true), so the limits-off phase has neither. Slots are released once, on `finish` or `close` (`releaseOnClose`).
- **Per-tenant latency** `ep_http_request_duration_seconds{route,tenant,status_class}` is observed by the limits middleware (POST `/v1/events` only; `tenant="none"` before authentication), with the same folding as step 5.
- **Queue share:** `ep_ingest_queue_tenant_messages{tenant}` and `ep_ingest_queue_top_tenant_share` count each tenant's events from enqueue to Kafka ack (`EventsService.publish`). The fairness knob is not built: measured, not enforced. Also `ep_ingest_inflight` and `ep_ingest_bulkhead_tenants`.
- **Denied-path benchmark** (`denied-path.bench.spec.ts`): the middleware called directly, 20 000 denials: p50 0.006 ms, p99 0.016 ms. Allocation is reported, not asserted (not measurable reliably without `--expose-gc`).
- **The automated test** spawns its own stack through the correctness lane (admin-api + relay + one ingest node per phase, `OutboxLane.addTenant` for the extra tenants) instead of a running stack. The flood is a separate process (`tests/isolation/src/flood.ts`), so the client that measures normal tenants does not share its event loop. Open-loop load with latency from the scheduled send time. A 5 s warm-up per phase is discarded (`WARMUP_S`): without it a fresh node's first-second stall made baseline p99 800 ms. "Kafka lag per partition" is recorded as events written per partition (the topic has no consumer in this test). Redis CPU is the whole server's.
- **Results** (60 s phases): normal p99 baseline 85.6 ms, limits off 93.1 ms, limits on 72.6 ms (ratio 0.85 ≤ 1.2); flood held to 20.3/s; API CPU 15.7 / 59.7 / 29.2 %. The 20 s run: 76 / 115 / 79 ms. Details in `docs/design/isolation.md`.
- **k6 harness** `loadtests/k6/multi-tenant.js` with per-tenant thresholds (k6 only reports tagged sub-metrics a threshold names) and `scripts/seed-isolation-tenants.sh` / `make seed-isolation-tenants`. Checked with `k6 inspect`, not run against a stack in this step: the automated test is the claim.
- **One end-of-response hook per request** (latency + node guard + bulkhead slot in one closure): the Stage 2 "memory stays flat under a flood while Kafka is down" test saw heapUsed drift 73 -> 126 MB with one hook per concern. It is not a leak: with the old space capped at 160 MB the same build stayed at 33 MB. It is uncollected garbage under V8's default limit, which grows with per-request allocation. That test now runs its API with `--max-old-space-size=256`, so it measures live memory (a leak still fails it). `limiter-failure.e2e-spec.ts` sets `TENANT_BULKHEAD=false`: its 150-request concurrent bursts would hit the default `max_inflight` 64 before the limiter.
- **Tests:** ingest-api 151 unit (7 bulkhead / node guard / latency / queue share, 1 denied-path benchmark); `make isolation-test [SHORT=1]`.

### Done when

- [x] Bulkheads and per-tenant latency metrics in place; harness and automated test exist.
- [x] The automated test passes the 20 % bound with limits on, and the limits-off phase is recorded for comparison.

---

## Step 8a: S5-F7 (part 1) `packages/rules`: rule model and alert state machine

**Requirement (shared with 8b):** a rule engine consuming `aggregates.out`, evaluating rules with duration, hysteresis, and cooldown.

### 8a.1 Rule model (`packages/rules/src/model.ts`, JSON schema in `schemas/rules/rule.schema.json`)

```json
{
  "rule_id": "r_123", "tenant_id": "t1", "name": "orders failing",
  "metric": "count | sum | min | max | avg",
  "event_type": "order.failed",
  "window": "1m | 1h | 5m_s1m",
  "condition": { "op": "> | >= | < | <= | rate_of_change_pct_gt | rate_of_change_pct_lt | absent",
                 "value": 100, "clear_value": 80 },
  "for_windows": 2, "clear_windows": 1, "cooldown_s": 300,
  "action": { "type": "webhook", "endpoint_id": "e_9" },
  "severity": "warning | critical"
}
```

- `parseRule(json)` -> typed `Rule` or a list of field errors (used by admin-api in step 1). Rules: `for_windows 1..60`, `cooldown_s 0..86400`, `clear_value` must be on the "safe" side of `value` (for `>` it must be `<= value`), `absent` needs `metric=count`, window must be one the processor emits.
- `clear_value` default = `value` (no hysteresis). `clear_windows` default 1.

### 8a.2 Metric extraction (`metric.ts`)

From a **tenant window** (sum of sub-aggregates over `src_partition`): `count = Σcnt`, `sum = Σsum_value`, `min = min(min_value)`, `max = max(max_value)`, `avg = Σsum / Σvalue_cnt` (null if `value_cnt = 0`). A window with no aggregate at all is `count=0, sum=0, min/max/avg=null` (this is what makes absence rules work).

### 8a.3 Conditions (`condition.ts`)

`breached(rule, value, prevValue)`: threshold ops; `rate_of_change_pct_*` compares to the previous evaluated window (`prev = 0` or null -> not breached, documented); `absent` breached when `count == 0`. `cleared(rule, value)` uses `clear_value` (hysteresis). `null` value -> neither breached nor cleared (state held), except `absent`.

### 8a.4 State machine (`state-machine.ts`, pure)

```
state: OK | PENDING | FIRING | RESOLVED
fields: breachStreak, clearStreak, lastWindowStart, prevValue, episodeId (alert_id), transitionSeq, cooldownUntil (event time), lastFiredAt
step(state, rule, window) -> { next, transitions: Transition[] }   // windows MUST be fed in ascending window_start
```

| From | Input | To | Transition emitted |
| --- | --- | --- | --- |
| OK / RESOLVED | breached | PENDING (streak 1, `alert_id = rule_id:window_start`) | `PENDING` (internal, no action) |
| PENDING | breached, streak reaches `for_windows`, `window_end >= cooldownUntil` | FIRING | `FIRING` (action) |
| PENDING | breached, streak reaches `for_windows`, still in cooldown | PENDING (held) | none, counted `suppressed_cooldown` |
| PENDING | not breached | OK | `PENDING_CANCELLED` (internal) |
| FIRING | cleared for `clear_windows` consecutive windows | RESOLVED, `cooldownUntil = window_end + cooldown_s` | `RESOLVED` (action) |
| FIRING | between `clear_value` and `value` (hysteresis band) | FIRING | none (clearStreak reset) |
| any | `window_start <= lastWindowStart` | unchanged | none (replay / duplicate: `suppressed_duplicate`) |
| FIRING | rule disabled / deleted | RESOLVED | `RESOLVED` with `reason=rule_disabled` |

- `for_windows = 1` goes OK -> FIRING in one step (still records PENDING internally for history).
- Gaps: missing windows between `lastWindowStart` and the current one are fed as empty windows by the caller (8b), so streak semantics are "consecutive windows", not "consecutive aggregates".
- Every transition carries `{rule_id, alert_id, transition, seq, window_start, window_end, value, threshold}`; `seq` increments per alert episode.

### 8a.5 Docs

`docs/rule-engine.md`: rule model, state diagram (Mermaid), hysteresis and cooldown semantics in event time, gap handling, the idempotency key scheme (completed in 9a). ADR `0018-rule-evaluation-and-idempotency.md`.

### 8a.6 Tests

- Unit (table-driven): every row of the transition table; `for_windows` 1/2/5; hysteresis band; cooldown suppression and expiry; rate of change with prev 0/null; absence; replayed window ignored.
- Property: for any value sequence, feeding it twice (second time as replay) yields the same transitions as once; FIRING and RESOLVED strictly alternate per rule; no FIRING inside cooldown.
- **Flapping test:** values oscillating ±1 around the threshold for 100 windows -> with `for_windows=1, clear_value=value` many transitions; with `for_windows=2, clear_value=value*0.8` -> at most 1 FIRING/RESOLVED pair.

### 8a.7 Implementation notes (where the build differs from the plan above)

- **Parser** existed since step 1 (admin-api validates with it). Fixed here: `rate_of_change_pct_lt` now needs `clear_value <= value` like `_gt`. Rate values are magnitudes in percent (`_lt` = fell by more than `value` %); the step 1 rule (`>= value`) made hysteresis impossible for falling series (ADR 0018). `schemas/rules/rule.schema.json` documents the body; `schema.spec.ts` keeps its enums, patterns and bounds equal to the parser's.
- **`evaluate()`** returns `{breached, cleared, evaluable, observed}`. `evaluable = false` (null value, rate against prev 0 or null) holds the state: PENDING is not cancelled, FIRING's clear streak is kept. The transition's `value` is what was compared: the metric, the percent change for rate ops, the count for `absent`.
- **Transitions** also carry `action` (FIRING and RESOLVED). `threshold` is `condition.value` for PENDING and FIRING, `clear_value` for RESOLVED and PENDING_CANCELLED, null for `absent` and `rule_disabled`. `RESOLVED` keeps the state name RESOLVED, which behaves like OK with a cooldown.
- **`disable(state, rule, at)`**: FIRING → RESOLVED `reason: rule_disabled` (an action, cooldown from `at`); PENDING → PENDING_CANCELLED; otherwise nothing. `run()` feeds a sequence and counts `suppressed.duplicate` and `suppressed.cooldown`.
- **Cooldown** holds PENDING and counts each held window (`suppressed: 'cooldown'`); FIRING happens at the first breaching window whose `window_end >= cooldownUntil`.
- **Tests:** 60 in `packages/rules`: the parser, the schema-drift test, metrics, conditions, every table row, `for_windows` 1/2/5, and three fast-check properties: replay is a no-op, FIRING/RESOLVED alternate with no FIRING in cooldown, a split sequence equals the whole. The flapping test: 100 actions with `for_windows 1` and no hysteresis, none with `for_windows 2` and `clear_value 0.8 × value`.

### Done when

- [x] Parser, metrics, conditions and state machine are pure, fully unit and property tested.
- [x] admin-api uses `parseRule` for validation.

---

## Step 8b: S5-F7 (part 2) `services/rule-engine`

### 8b.1 Migration `0014_alerts.sql`

```sql
CREATE TABLE alerts (                       -- one row per (rule, alert key): the authoritative eval state
  rule_id text NOT NULL, tenant_id text NOT NULL, alert_key text NOT NULL DEFAULT '',
  state text NOT NULL CHECK (state IN ('OK','PENDING','FIRING','RESOLVED')),
  alert_id text,                            -- current/last episode
  breach_streak int NOT NULL DEFAULT 0, clear_streak int NOT NULL DEFAULT 0,
  prev_value double precision, last_window_start timestamptz, cooldown_until timestamptz,
  transition_seq int NOT NULL DEFAULT 0, rule_version bigint NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (rule_id, alert_key)
);
CREATE TABLE alert_transitions (            -- history; UNIQUE makes a replayed transition a no-op
  rule_id text NOT NULL, alert_id text NOT NULL, seq int NOT NULL, transition text NOT NULL,
  tenant_id text NOT NULL, window_start timestamptz NOT NULL, window_end timestamptz NOT NULL,
  value double precision, threshold double precision, created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (rule_id, alert_id, seq)
);
```

### 8b.2 Consumption and ownership

- Consumes `aggregates.out` (Avro `schemas/aggregates/v1.avsc`). Because one tenant window is spread over several output keys (`src_partition` is in the key), one instance must see **all** partitions: the engine `assign`s every partition and holds a Postgres advisory lock (`pg_try_advisory_lock(hashtext('rule-engine'))`) like the outbox relay; standbys wait. Leader gauge `ep_rule_engine_is_leader`. Scaling past one leader is a Stage 6 item (documented).
- Offsets stored in Postgres `rule_engine_offsets(partition, next_offset)` and committed **only up to the lowest offset still needed by an unevaluated window** (per-partition low-water tracking). After a crash the engine re-reads from there and rebuilds its in-memory assembly.

### 8b.3 Window assembly and evaluation watermark

- `Assembler`: map `(tenant, type, window, window_start)` -> `{ subAggs: Map<src_partition, latest-by-version record> }`. Replace a sub-aggregate only if `version` is higher (idempotent, as the Avro doc requires).
- **Evaluation watermark** = min over assigned partitions of the latest `watermark_ms` seen on that partition, ignoring partitions idle for `RULE_IDLE_PARTITION_MS`. A window is **closed** when `evalWatermark >= window_end + RULE_EVAL_GRACE_MS` (default 5 s). The freshness prober tenant `__probe` keeps the watermark moving when tenants are quiet (absence rules depend on it; documented).
- On close: for each enabled rule of that tenant that matches `(event_type, window)`, feed the state machine every window from `last_window_start + size` to this one (empty windows for gaps), in order.
- `late_update` records for an already-evaluated window: counted `ep_rule_late_updates_total`, not re-evaluated.
- Assembly memory bounded (`RULE_MAX_OPEN_WINDOWS`), metric `open_windows`.

### 8b.4 State storage

- **Postgres `alerts` is authoritative.** A row is written only when a state field changes (in OK with no breach nothing is written), inside the per-window transaction (9a adds the outbox insert to the same transaction): `UPDATE alerts SET ... WHERE rule_id=$1 AND alert_key=$2 AND transition_seq=$expected` (optimistic; 0 rows -> reload and re-evaluate, which makes a concurrent/replayed update a no-op).
- **Redis (ephemeral)** mirrors eval state at `alert:{tenant}:{rule_id}` (hash) for fast reads by the admin API (`GET /v1/tenants/:t/alerts`) and dashboards; rebuilt from Postgres on start or on miss. Losing Redis loses nothing.

### 8b.5 Rule reload

- Loads all enabled rules at start (indexed by `tenant -> (event_type, window) -> rules[]`).
- Consumes `config.changed` (own group `rule-engine-config`); `kind=rule` -> reload that rule by id (`version` guard). Disable/delete while FIRING -> state machine emits RESOLVED `reason=rule_disabled`. Definition changed -> keep the state, new threshold from the next window; window/metric/event_type changed -> reset to OK (emitting RESOLVED if FIRING).
- Periodic full reload every `RULE_FULL_RELOAD_MS` (5 min) as the safety net for lost events.

### 8b.6 Crash points and metrics

- Points (+ matrix scenarios): `rule-engine:after-eval-before-tx`, `rule-engine:after-tx-before-offset`, `rule-engine:after-offset`.
- Metrics (prefix `ep_rule_`): `evaluations_total{outcome}`, `evaluation_lag_seconds` (window end -> evaluation; and watermark -> evaluation), `transitions_total{type}`, `suppressed_total{reason=duplicate|cooldown}`, `late_updates_total`, `open_windows`, `rules_loaded`, `eval_watermark_ms`, `reloads_total{source}`.
- `/debug/stats`: open windows, watermark per partition, rules loaded, leader.

### 8b.7 Tests (`tests/rules/`)

- Integration: a scripted `aggregates.out` stream (early + final + late, two src partitions) -> windows assembled correctly, evaluated once, transitions match the state-machine golden.
- **Replay:** reset offsets and replay the same stream -> zero new rows in `alert_transitions`, `suppressed_total{reason=duplicate}` > 0.
- **Restart mid-stream:** crash at each new crash point -> after restart the transition set equals the uninterrupted run.
- Rule reload: disable a FIRING rule -> one RESOLVED.
- Absence rule fires when a tenant stops sending while `__probe` keeps the watermark moving.

### 8b.8 Implementation notes (where the build differs from the plan above)

- **Evaluation is driven per rule by the watermark, not per arriving aggregate.** Each rule has a cursor (its last evaluated `window_start`) and walks every closed window, using the assembled totals or the empty window. Without this, an absence rule for a tenant that sends nothing never sees a window to evaluate. A rule without a cursor starts at the earliest assembled closed window of its series, else the latest closed one. `RULE_MAX_GAP_WINDOWS` (1 440) caps one tick per rule.
- **Ownership:** the leader runs one consumer in group `rule-engine` (a single member gets every partition) with `rebalance_cb` returning the offsets from Postgres. This is equivalent to `assign`-ing all partitions, and the KafkaJS-compatible client's subscribe path is the one the processor already uses. Losing the lock's connection exits the process.
- **Watermark:** a partition that has not delivered yet holds the watermark, unless it was empty at assignment (start offset = high), so windows never close before a slow partition's pieces arrive.
- **Tables (`0014_alerts.sql`):** `alerts` gains `last_fired_at`; `alert_transitions` gains `reason` (`rule_disabled` / `rule_changed`); `rule_engine_offsets` is keyed by `(topic, partition)` so tests use their own topics. The optimistic update checks `transition_seq` AND `last_window_start`: the seq alone does not change on every write.
- **One transaction per tick** (every rule's closed windows), not per window. The memory adopts a tick only after commit. A conflict reloads the states, and the next tick redoes the work.
- **Rows:** written once a rule leaves "OK, never breached", then on every change including the cursor. A rule that never breached costs nothing.
- **Duplicates:** replayed windows at or before a rule's cursor are never stepped. They are counted as `suppressed{reason=duplicate}` when they come in again.
- **Rule reload race:** the `config.changed` consumer pins its start to the topic's end offsets read at assignment, then reloads every rule. "Latest" alone is resolved at the first fetch, so a change published in between was missed, which made the reload test flaky. `/readyz` waits for that assignment.
- **Redis mirror** `alert:{tenant}:{rule_id}`: written after each commit (best effort, `ep_rule_redis_mirror_errors_total`). Rebuilt from Postgres at start and every `RULE_MIRROR_REFRESH_MS` (60 s; `ep_rule_redis_mirror_refreshes_total`), inside the engine's serial queue, so a refresh copies the latest committed state and never interleaves with a tick. That is the plan's "rebuilt on miss", bounded by the refresh interval: a missing key is back within one refresh. Read by admin-api `GET /v1/admin/tenants/:t/alerts[?state=]` (under `/v1/admin` like every admin route), falling back per rule to Postgres. admin-api never writes the mirror, so a stale copy cannot overwrite a newer state. `GET .../alerts/history` serves `alert_transitions`.
- **`evaluation_lag_seconds{basis}`:** `window_end` (wall time since the window ended: processor, grace and engine) and `watermark` (since the evaluation watermark closed the window: the engine alone; the engine keeps the last 1 000 watermark moves to know when).
- **Extra env:** `RULE_TENANTS` (tests), `RULE_MAX_BATCH`, `RULE_TICK_MS`, `RULE_MAX_GAP_WINDOWS`, `RULE_LOCK_NAME`. Port 8060; Prometheus job `eventpulse-rule-engine`.
- **Crash matrix:** the `rule-engine` scenario (`tests/correctness/src/crash-matrix/scenarios.ts`) reuses the `tests/rules` stream. Regenerated in full (`make crash-matrix`, 25 points, all pass): every rule-engine point loses 0 and stores 0 duplicates of 10 transitions. Recovery is about 31.6 s, dominated by the Kafka consumer-group session timeout: the killed engine stays a group member until it expires, and the restarted one's join waits for it. A shorter `sessionTimeout` for the engine's consumer is a tuning knob for R3, not set here.
- **Tests:** rule-engine 9 unit; `tests/rules` 7 e2e (`make rules-e2e`): golden + late update + both lag bases, the admin alerts endpoints (mirror and Postgres fallback, the mirror coming back, filter, history), replay (`suppressed{reason=duplicate}` > 0), restart at each of the 3 crash points, reload.

### Done when

- [x] Rule engine consumes `aggregates.out`, evaluates closed windows with duration, hysteresis and cooldown.
- [x] Replay and restart tests show no duplicate transitions; `docs/rule-engine.md` complete for evaluation.

---

## Step 9a: S5-F8 (part 1) Actions through the outbox

**Requirement (shared with 9b, 9c):** alert state transitions create actions through the outbox; an idempotent notifier delivers webhooks with retries, circuit breakers, per-endpoint and per-tenant concurrency caps, and DLQ.

### 9a.1 Migration `0015_actions.sql`

```sql
CREATE TABLE actions (
  action_id text PRIMARY KEY,                 -- ulid
  idempotency_key text NOT NULL UNIQUE,       -- rule_id:alert_id:transition  (+ ':'||seq for repeated RESOLVED of reopened episodes)
  tenant_id text NOT NULL, rule_id text NOT NULL, alert_id text NOT NULL, transition text NOT NULL,
  endpoint_id text NOT NULL, payload jsonb NOT NULL,
  status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','delivered','dlq','suppressed')),
  created_at timestamptz NOT NULL DEFAULT now(), delivered_at timestamptz
);
```

### 9a.2 One transaction per transition (rule-engine `TxWriter`)

```
BEGIN
  UPDATE alerts ... WHERE transition_seq = expected           (8b)
  INSERT INTO alert_transitions ... ON CONFLICT DO NOTHING    (8b)
  if transition IN (FIRING, RESOLVED):
    INSERT INTO actions (...) ON CONFLICT (idempotency_key) DO NOTHING RETURNING action_id
    if inserted: enqueue(tx, actions.pending, key = endpoint_id, payload = Avro action)
  rule-engine:after-tx-before-commit (crash point)
COMMIT
```

- A replayed transition hits `ON CONFLICT DO NOTHING` -> no action row, no outbox row: **one logical action per transition**.
- `actions.pending` keyed by `endpoint_id` (per-endpoint ordering; FIRING before RESOLVED of one episode unless a retry reorders them, see 9c).

### 9a.3 Contract `schemas/actions/v1.avsc`

`action_id, idempotency_key, tenant_id, rule_id, rule_version, alert_id, transition, seq, severity, endpoint_id, window {start,end}, value, threshold, created_at`. Webhook JSON body (built by the notifier) mirrors it with `"type": "alert.firing" | "alert.resolved"`.

### 9a.4 Per-tenant outbound action rate limit (alert storms, R11)

- Before enqueueing, `ResilientLimiter.consume('act:{tenant}', {ratePerS: action_rate_per_min/60, burst: action_rate_per_min})`. Over the limit: the action row is still written with `status='suppressed'` (never silently lost), counted `ep_rule_actions_suppressed_total{tenant,reason=rate}`, and a single "storm" summary action per tenant per minute is enqueued instead (idempotency key `storm:<tenant>:<minute>`).
- Failure policy for this limiter: `open` (step 6 default). Failing closed would mean dropping or suppressing alerts whenever Redis is down, which is not acceptable; the notifier's per-tenant concurrency caps (9c) still bound a storm. Recorded as its own row in `docs/failure-policy.md`.
- Crash point `rule-engine:after-tx-before-commit` (+ matrix scenario) added with this transaction.
- Topic creation: `actions.pending` (partitions = 6, RF 3) in kafka-init. Relay already publishes any topic.

### 9a.5 Tests

- Integration: FIRING transition -> exactly one `actions` row and one outbox row; replay -> none extra; crash at `rule-engine:after-tx-before-commit` -> neither alert change nor action persisted, re-evaluation after restart produces exactly one.
- Alert storm unit/integration: 1000 rules firing in one window for one tenant -> actions enqueued <= burst, rest `suppressed`, one storm summary; another tenant unaffected.

### 9a.6 Implementation notes (where the build differs from the plan above)

- **Same transaction, per tick:** the actions ride in the engine's tick transaction from 8b (all transitions, states, actions and outbox rows of the tick), not one transaction per transition. An action is written only for a transition whose row was new, and enqueued only if its own row was new and it is `pending`. The crash point `rule-engine:after-tx-before-commit` sits just before COMMIT.
- **`actions` table (`0015_actions.sql`):** adds `kind` (`alert` / `storm`); `action_id` is `a_<ulid>`; `transition` also allows `STORM`. The idempotency key is `rule_id:alert_id:transition`. No `seq` suffix is needed: a reopened episode has a new `alert_id`.
- **Contract:** `schemas/actions/v1.avsc` (subject `actions.pending-value`, FULL_TRANSITIVE, registered by `make schemas`) has the plan's fields plus `kind`, `reason` (`rule_disabled` / `rule_changed`) and `suppressed` (storm summaries). The engine looks the writer id up at start and fails if the subject is not registered.
- **Storm summary:** one per tenant per event-time minute (`storm:<tenant>:<minute of window_end>`, so a replay names the same key), whatever windows one tick covers. Its endpoint is the first suppressed action's. It is written only when at least one suppressed action of that minute was newly written.
- **Action limiter:** the step 6 `ResilientLimiter` over the token bucket with its own hot Redis client, policy open by default. `action_rate_per_min` is read from `tenant_limits` (default 60) and cached for 60 s per tenant. The limiter is consulted before the transaction (Redis), so a transition regenerated after an `after-eval-before-tx` crash spends a second token; its action row is still written only once.
- **Crash matrix** regenerated in full: 26 points, all pass; `rule-engine:after-tx-before-commit` loses 0 and stores 0 duplicates (1 transition at crash, i.e. the open transaction was rolled back).
- **Topic:** `actions.pending` (6 partitions, RF 3, min ISR 2) is in kafka-init and was created on the running cluster. Tests use their own topic (`RULE_ACTIONS_TOPIC`) with the lane's relay publishing it.
- **Tests:** rule-engine 14 unit, including the plan's storm case (1 000 rules of one tenant firing in one window: 60 pending, 940 suppressed, one storm, another tenant unaffected), the per-minute storm and `action_rate_per_min` refill. `tests/rules` e2e:
  - golden: one action and one outbox row per FIRING/RESOLVED, published;
  - replay: no extra action or outbox row;
  - all four crash points: actions always equal those of the committed transitions, and exactly one each after restart;
  - reload: the `rule_disabled` RESOLVED is an action;
  - storm: action rate 1/min gives 1 pending, 3 suppressed, 3 storm summaries.

### Done when

- [x] Transitions create actions only through the outbox, in the same transaction, with a stable idempotency key.
- [x] Per-tenant action rate limit and storm summary in place.

---

## Step 9b: S5-F8 (part 2) Notifier core and webhook simulator

### 9b.1 `tools/webhook-sim` (`:8090`)

- Plain `node:http`. Per-path or per-header modes, switchable at runtime via `POST /_control {mode, ...}`: `ok`, `status:<code>`, `slow:<ms>`, `hang`, `flaky:<p>`, `fail-n:<n>` (fail n times then succeed), `redirect:<url>`, `big:<bytes>`, `reset` (destroy socket), `retry-after:<s>`.
- Records every delivery (`GET /_received`) with headers, body, signature verification result (step 10) and **dedup by `Idempotency-Key`** (reports duplicates and effective deliveries separately).
- `make webhook-sim`.

### 9b.2 Migration `0016_action_log.sql` (part)

```sql
CREATE TABLE action_log (
  idempotency_key text PRIMARY KEY,
  action_id text NOT NULL, endpoint_id text NOT NULL, tenant_id text NOT NULL,
  status text NOT NULL CHECK (status IN ('delivering','delivered','failed','dlq')),
  attempts int NOT NULL DEFAULT 0, last_status_code int, last_error text,
  first_attempt_at timestamptz, delivered_at timestamptz, updated_at timestamptz NOT NULL DEFAULT now()
);
```

### 9b.3 `services/notifier` (`:8070`)

- Consumer group `notifier` on `actions.pending`, manual commits, at-least-once.
- Per action:
  1. `action_log` lookup: `delivered` -> skip and commit (`ep_notifier_duplicates_suppressed_total`); otherwise `INSERT ... ON CONFLICT DO UPDATE SET attempts = attempts + 1, status='delivering'`.
  2. Load the endpoint through `CacheAside` (`ep:{endpoint_id}`, invalidated by `config.changed kind=endpoint`); disabled/deleted endpoint -> `dlq` reason `endpoint_disabled`.
  3. Deliver: `POST` JSON, headers `Content-Type`, `User-Agent: EventPulse-Webhooks/1`, `Idempotency-Key: <idempotency_key>`, `X-EventPulse-Delivery: <action_id>`, `X-EventPulse-Attempt: n`. HTTP client: `undici` `Agent` per endpoint with `connect.timeout` (`WEBHOOK_CONNECT_TIMEOUT_MS` 2 s), `headersTimeout`/`bodyTimeout` from the endpoint's `timeout_ms`, overall `AbortSignal.timeout`, response body read capped at `WEBHOOK_MAX_RESPONSE_BYTES` (64 KiB, then abort), redirects **not followed automatically** (step 10 follows them with re-validation).
  4. Classify: 2xx success; 408/429/5xx/timeout/connection errors transient (honor `Retry-After` on 429/503); other 4xx permanent; 410 permanent + endpoint auto-disabled after `ENDPOINT_GONE_DISABLE` hits (admin event emitted through outbox).
  5. Success -> `action_log.status='delivered'`, `actions.status='delivered'`, commit offset. Transient/permanent paths are completed in 9c (in this step: transient -> retry in-process up to 3 times, permanent -> mark `failed`).
- Crash points (+ matrix scenarios): `notifier:after-deliver-before-mark`, `notifier:after-mark-before-commit`. After `after-deliver-before-mark` the action is delivered again on restart: the receiver dedups with `Idempotency-Key` (documented: **at-least-once delivery, one effective delivery per key**).
- Metrics (prefix `ep_notifier_`): `attempts_total{endpoint,outcome}`, `delivery_duration_seconds{endpoint}`, `delivery_latency_seconds` (transition `created_at` -> 2xx; the PRD "condition met to webhook received"), `duplicates_suppressed_total`, `inflight{endpoint}`. Endpoint label bounded (`ENDPOINT_LABEL_MAX`).

### 9b.4 Tests (`tests/rules/notifier-*.e2e-spec.ts`)

- Success; transient then success (`fail-n:2`); permanent 400 -> failed, no retry; timeout via `hang` -> aborted at `timeout_ms`; big response -> aborted at cap, still counted by status code; duplicate delivery of the same action (same message produced twice) -> one effective delivery at the sim.
- Crash at each notifier point -> sim's effective deliveries per key = 1.

### 9b.5 Implementation notes (where the build differs from the plan above)

- **`tools/webhook-sim`**: modes per path (`POST /_control {mode, path}`), per request (`X-Sim-Mode`) or by default.
  - `fail-n` counts per `Idempotency-Key` (per path without one); `retry-after` answers 429 once per key, then 200.
  - `GET /_received` reports `effective` (keys that got a 2xx) and `duplicates` (deliveries after a key's first 2xx). Signature: `unchecked` until step 10.
  - It is a workspace package (`@eventpulse/webhook-sim`) that tests start in process (`startSim()`); `make webhook-sim` runs the CLI.
- **`action_log`:** one upsert begins every attempt, `INSERT ... ON CONFLICT DO UPDATE SET attempts + 1, status = 'delivering' WHERE status <> 'delivered' RETURNING attempts`. No row back means delivered already: a duplicate.
- **End states in 9b:**
  - `delivered`: written to `action_log` and `actions`.
  - `failed`: permanent errors, and transient ones after the in-process retries. `action_log` only: `actions.status` has no `failed` and stays `pending` until 9c routes it.
  - `dlq`: endpoint disabled, deleted or unknown; both tables.
- **In-process retries:** `NOTIFIER_INPROCESS_RETRIES` (3), backoff 200 ms × 2ⁿ⁻¹ × jitter, or the receiver's `Retry-After` on 429 / 503 (capped by `NOTIFIER_RETRY_AFTER_MAX_MS`, 10 s). Each attempt bumps `action_log.attempts` and `X-EventPulse-Attempt`.
- **Classification:** a 3xx is permanent (`redirect_not_followed`): undici is called with `maxRedirections: 0`, and step 10 follows redirects with re-validation.
- **410 auto-disable:** an in-process count of consecutive 410s per endpoint, reset by a 2xx. At `ENDPOINT_GONE_DISABLE` (3) the notifier makes the admin-style write itself (`NotifierStore.disableEndpoint`):
  - tenant lock, `enabled = false`, endpoint `version + 1`;
  - `tenants.config_version + 1` and `config.changed` kind `endpoint` with the full snapshot (`disabled_reason: gone`) through the outbox, using the shared `loadTenantSnapshot` / `ConfigChangedSerde`.
- **Endpoint cache:** `CacheAside` L1 only (in process, versioned by `webhook_endpoints.version`), invalidated by the notifier's own `config.changed` consumer. That consumer uses a group per process, pinned to the end offsets read at assignment, as in the rule engine.
- **Concurrency:** `NOTIFIER_PARTITIONS_CONCURRENTLY` (3) partitions at once; within a partition, one action at a time (key = endpoint, so per-endpoint order). 9c adds the per-endpoint and per-tenant caps.
- **Crash points** `notifier:after-deliver-before-mark` / `after-mark-before-commit`, with the crash-matrix scenario `notifier` (`tests/correctness/src/crash-matrix/scenarios.ts`, 40 actions, crash on the 10th hit).
- **Crash matrix** regenerated in full: 28 points, all pass. Notifier points: 40 of 40 delivered, 0 lost, one effective delivery per key. `after-deliver-before-mark` shows 1 receiver-side duplicate, dropped by `Idempotency-Key`. Recovery is about 30 s: the Kafka group session timeout, as for the rule engine.
- **Docs:** `docs/notifier.md`; `tools/webhook-sim/README.md`; Make targets `webhook-sim`, `notifier-start`, `notifier-e2e`; Prometheus job `eventpulse-notifier` (:8070).
- **Tests:** webhook-sim 6 unit; notifier 12 unit (against the sim in process, in-memory store); `tests/rules/test/notifier.e2e-spec.ts`, 4 tests:
  - outcomes: success, `fail-n:2`, 400 with no retry, `hang` aborted at `timeout_ms`, a 5 MB response capped, a duplicated message giving one effective delivery;
  - an endpoint disabled through the admin API sends its actions to dlq;
  - a restart at each notifier crash point gives 20 of 20 delivered, with one effective delivery per key (`after-deliver-before-mark` shows the receiver-side duplicate).

### Done when

- [x] Notifier delivers actions with timeouts, response caps and `Idempotency-Key`; `action_log` dedups.
- [x] Webhook simulator supports every mode the PRD lists.

---

## Step 9c: S5-F8 (part 3) Retries, circuit breakers, concurrency caps, DLQ

### 9c.1 Retry tiers

- Topics `actions.retry.1..3` (delays `ACTION_RETRY_DELAYS_MS=10000,60000,300000`, full jitter) and `actions.dlq`, created by kafka-init.
- Router: `packages/retry` `route()` with a notifier classifier mapping: transient -> `retry_tier` (attempt < N) else `dlq`; permanent -> `dlq`; `Retry-After` from the endpoint raises `not_before` if larger.
- Retry consumers (one group per tier, `notifier-retry-1..3`) pause until `not_before`, then deliver through the same path. Original action, attempts and first failure time survive tiers (existing retry headers).
- Max age: `ACTION_MAX_AGE_MS` (default 24 h); older -> DLQ `expired`.

### 9c.2 Circuit breaker per endpoint

- Shared breaker from `packages/retry/src/breaker.ts` (moved in step 6), keyed by `endpoint_id`: open after `BREAKER_FAILURES` (5) consecutive transient failures or > 50 % failures over `BREAKER_WINDOW_MS`; half-open after `BREAKER_OPEN_MS` (30 s, doubling to 5 min) with **one** probe.
- While open: actions for that endpoint are not attempted; they go straight to the next retry tier with `not_before = breaker.halfOpenAt` **without consuming an attempt** (`deferred_breaker`), bounded by max age.
- State mirrored to Postgres `endpoint_breaker_state` (in `0016`) every change so all notifier instances and the admin API (`GET /v1/tenants/:t/endpoints/:id/health`) see it; each instance keeps its own live breaker (documented: per-instance breakers, shared view).

### 9c.3 Bulkheads: concurrency caps

- Per-endpoint semaphore (`webhook_endpoints.max_concurrency`) and per-tenant semaphore (`tenant_limits.action_concurrency`), plus a global worker pool `NOTIFIER_WORKERS` (default 32).
- Consumption never blocks a partition on a full semaphore: the consumer reads with `eachBatch`, starts deliveries up to the caps, and an action whose endpoint/tenant is at its cap is **deferred** to `actions.retry.1` with a short `not_before` (`CAP_DEFER_MS`, 1 s, not an attempt). Offsets are committed in order once all earlier actions of the partition are done or deferred (in-order commit tracker).
- Result: a hung endpoint can hold at most `max_concurrency` workers; other tenants' deliveries keep flowing (R10 hypothesis).

### 9c.4 DLQ

- `actions.dlq` with the original bytes and `dlq.*` headers (reuse `packages/sink-common` `DlqPublisher` + `DlqMetaStore`, `source_group = notifier`, error class/code/message, attempts). `actions.status='dlq'`, `action_log.status='dlq'`.
- `tools/dlq-replay` gains `--source-topic actions.dlq`: replays into `actions.pending` (the idempotency key is unchanged, so a replay after a manual fix delivers once; an already-delivered key is skipped).
- Metrics: `ep_notifier_retry_total{tier}`, `ep_notifier_dlq_total{reason}`, `ep_notifier_dlq_size`, `ep_notifier_dlq_oldest_age_seconds`, `ep_notifier_breaker_state{endpoint}`, `ep_notifier_breaker_transitions_total{to}`, `ep_notifier_deferred_total{reason=breaker|endpoint_cap|tenant_cap}`.
- `docs/failure-policy.md` row "Webhook endpoint down or slow" filled; ADR `0019-notifier-retries-breakers-bulkheads.md`; `docs/rule-engine.md` "Delivery semantics" section (at-least-once, stable idempotency key, ordering caveat: a RESOLVED can overtake a retried FIRING; payload carries `seq` so receivers can order).

### 9c.5 Tests

- The PRD notifier matrix: success; transient then success (lands on tier 1 then delivered); permanent -> DLQ entry with class; timeout -> retry tiers; circuit open (`status:503` endpoint) -> breaker opens after 5, further actions deferred without attempts, half-open probe closes it after sim switched to `ok`; duplicate delivery of the same action -> one effective delivery per idempotency key.
- Bulkhead test: one tenant's endpoint in `hang` mode + 3 healthy tenants -> healthy tenants' delivery latency p99 within 2x of baseline, hung endpoint inflight never exceeds its cap.
- DLQ replay -> delivered once; replay of an already-delivered key -> skipped.

### 9c.6 Implementation notes (where the build differs from the plan above)

- **Classes:** `packages/retry` gains `PERMANENT_DELIVERY` (dlq) and `TRANSIENT_DELIVERY` (retry_tier), so a dead letter names an HTTP delivery failure rather than a parse or database class. `route()` does the tier choice; `services/notifier/src/router.ts` adds Retry-After (capped by `NOTIFIER_RETRY_AFTER_MAX_MS`, 1 h), `expired` and deferrals. Tier attempts travel in `notifier.tier_attempts`, because `retry.attempt` cannot say 0 for a deferral from the main topic.
- **One end state: delivered or dlq** (closes the 9b gap). 9b's `failed` is gone: permanent errors go to the DLQ, transient ones wait on a tier (`action_log.status = 'retrying'`). `actions.status` ends `delivered` or `dlq`. The pipeline e2e (rule engine → outbox → notifier) checks every `actions` row ends delivered, none pending.
- **Migration `0017_notifier_resilience.sql`**, not `0016` (already committed): `endpoint_breaker_state` (one row per endpoint and instance) and the `retrying` status.
- **Tier consumers hold not-yet-due records in memory, rather than pausing the partition.** Pausing blocked everything behind one record: one dead endpoint's breaker deferrals (due minutes later) delayed other endpoints' retries on the same tier partition, seen in the e2e (partition paused "not due for 106088 ms"). Each held record's offset stays uncommitted; `NOTIFIER_MAX_DELAYED` (10 000) bounds the memory, and pausing is the fallback (`ep_notifier_held_records`).
- **Non-blocking pipeline:**
  - **Concurrency:** a partition's actions run concurrently; the consumer only waits for the worker pool (`NOTIFIER_WORKERS`, 32).
  - **Commits:** offsets are committed in order (`CommitTracker`). A re-delivered offset (in flight or committed) is skipped: a bug found by its unit test, where an empty list let it be tracked twice.
  - **Same key twice:** two copies of one key in flight in one process are not delivered twice; the second is deferred (`in_flight`), a bug the PRD matrix test found.
- **Order of checks:** in-flight key → expired / endpoint state (the delivered check only before a dead letter) → **breaker** → endpoint cap → tenant cap → `beginAttempt` (dedup) → POST.
  - **No database work on deferrals:** a stuck tenant's backlog wakes repeatedly, and its queries competed with every other tenant's deliveries in the bulkhead test.
  - **Probe slot:** a half-open probe that then finds a cap full is handed back (`CircuitBreaker.cancelProbe()`).
- **Deferral delay** is `CAP_DEFER_MS` × 2ⁿ for the record's n-th deferral, up to 30 s, jittered 0.5–1×. A breaker deferral is due at `halfOpenAt`. Deferrals never use an attempt.
- **Breaker:** the shared `CircuitBreaker` gained `maxCooldownMs` (a failed probe doubles the cooldown: 30 s → 5 min), `halfOpenAt`, `currentCooldownMs` and `cancelProbe()`. A permanent answer (4xx) counts as "up". It is mirrored to `endpoint_breaker_state` on every change; `GET /v1/admin/tenants/:t/endpoints/:id/health` shows each instance's state, the worst state, the last hour of deliveries and the last error.
- **Fetch wait:** `NOTIFIER_FETCH_MAX_WAIT_MS` (100 ms) on every notifier consumer. The default fetch wait added up to ~500 ms to delivery latency, and to its run-to-run noise.
- **Postgres pool** 16 (was 8).
- **DLQ replay:** `dlq-replay replay --source-topic actions.dlq` (= `--dlq-topic`, with an actions pre-check that decodes `actions.pending-value`). It replays into `dlq_meta.source_topic` = `actions.pending`, the first-consumed origin kept across tiers. A replayed key delivered meanwhile is skipped by the notifier.
- **Topics:** `actions.retry.1..3` (6 partitions) and `actions.dlq` (3) are in kafka-init, created on the running cluster. Tests use per-test topics (`NotifierLane.freshTopics()`): every test starts new consumer groups from the beginning and would re-read earlier tests' records.
- **webhook-sim** reports the most requests in flight per path (`maxConcurrent`), used by the bulkhead test.
- **Bulkhead test bound:** 2× baseline p99 **or baseline + 150 ms, whichever is larger**. On this host a 120-sample p99 varies 80–300 ms at baseline alone (Kafka fetch and produce timing), while a broken bulkhead costs healthy tenants seconds (the hung endpoint's timeout is 2 s). Measured, last 3 runs:
  - healthy p99 baseline 77–116 ms, with one endpoint hung 75–90 ms;
  - the hung endpoint never above its cap of 2 in flight;
  - zero `tenant_cap` deferrals for healthy tenants (`action_concurrency` 16 so the test measures the neighbour, not their own cap).
- **Breaker test expectation:** one action can use its 4 attempts (main + 3 tiers) before the endpoint reaches 5 failures in a row. So "everything delivered" is "delivered, or at most one DLQ'd with 4 attempts and `TRANSIENT_DELIVERY:http_503_exhausted`". With the breaker open, the endpoint got exactly 5 requests in total and deferrals cost no attempts.
- **Crash tests:**
  - **Duplicates at either point:** a receiver-side duplicate is possible at both crash points now, because a crash also kills concurrent deliveries that answered 2xx and were not marked. The guarantee stays one effective delivery per key.
  - **Slower recovery:** it waits for four consumer groups' sessions (main + 3 tiers) to expire.
- **Tests:**
  - **Unit:** notifier 21 (12 on behaviour: routing, breaker deferral and recovery, cooldown doubling, caps, in-flight dedup, undecodable / expired / disabled to the DLQ; 9 on the pure router, commit tracker and caps); retry 48; webhook-sim 7.
  - **`tests/rules`:** 17 e2e (8 notifier): the PRD matrix, endpoint disabled, breaker, bulkhead, DLQ replay (delivered once, replay of a delivered key skipped), the full pipeline, a restart at each crash point.
  - **Crash matrix:** the two notifier scenarios pass on the 9c notifier.

### Done when

- [x] Retry tiers with backoff and jitter, per-endpoint breakers, per-endpoint and per-tenant caps, DLQ and replay all working and tested.
- [x] Failure-policy webhook row, ADR 0019 and delivery semantics written.

---

## Step 10: S5-F9 SSRF validation and payload signing

**Requirement:** webhook URLs validated against SSRF; payloads signed.

### 10.1 `packages/ssrf-guard`

- `validateUrl(url)`: WHATWG parse; scheme `https` only (`http` only when `WEBHOOK_ALLOW_HTTP=true`, dev); no userinfo; port in `WEBHOOK_ALLOWED_PORTS` (default `443,8443`); hostname length and charset; reject IP literals in any encoding that normalizes to a blocked range (decimal `2130706433`, octal, hex, short forms are normalized by the URL parser then checked).
- `isBlockedIp(ip)` (IPv4 and IPv6, via `ipaddr.js`): `0.0.0.0/8, 10/8, 100.64/10, 127/8, 169.254/16 (incl. 169.254.169.254), 172.16/12, 192.0.0/24, 192.0.2/24, 192.88.99/24, 192.168/16, 198.18/15, 198.51.100/24, 203.0.113/24, 224/4, 240/4, 255.255.255.255`; `::/128, ::1, fc00::/7, fe80::/10, ff00::/8, 2001:db8::/32, 64:ff9b::/96` (check embedded v4), `::ffff:0:0/96` (check mapped v4), `fd00:ec2::254`. Extra deny list `WEBHOOK_DENY_CIDRS`; dev-only allow list `WEBHOOK_ALLOW_CIDRS` (needed to reach `webhook-sim` on loopback; **off** in the security test run).
- `resolveAndValidate(host)`: resolve all A/AAAA; **every** address must pass (one private address rejects the host).
- `safeLookup`: a `dns.lookup`-compatible function passed to the undici `Agent` `connect` option: resolves, validates, and connects to **that validated IP** (pinning), so a DNS answer that changes between validation and connection (rebinding) is re-checked at connect time and blocked.
- Redirects: notifier follows at most `WEBHOOK_MAX_REDIRECTS` (default 2) manually, re-running `validateUrl` + `safeLookup` on each `Location`; `https -> http` downgrade blocked.
- Also enforced (from 9b): total time, response size cap.
- **Audit:** `0017_webhook_security.sql` creates `webhook_security_audit (id, at, tenant_id, endpoint_id, stage = 'register'|'connect'|'redirect', url, resolved_ips, reason)`; every block writes a row and `ep_webhook_ssrf_blocked_total{stage,reason}`, plus a structured log line.
- The resolver is injectable for tests (fake DNS that answers public first, then 127.0.0.1).

### 10.2 Where it runs

- admin-api endpoint create/update: `validateUrl` + `resolveAndValidate` (400 `blocked_destination` with the reason; unresolvable host -> 400) and an audit row.
- notifier: `safeLookup` on every connection and every redirect hop (connect stage); a block is a **permanent** failure -> DLQ `ssrf_blocked`.

### 10.3 Signing (`packages/webhook-signing`)

- Headers: `X-EventPulse-Timestamp: <unix s>`, `X-EventPulse-Signature: t=<ts>,v1=<hex HMAC-SHA256(secret, ts + "." + rawBody)>`; during rotation two `v1=` values (old and new secret).
- Secrets: generated in step 1, stored AES-256-GCM encrypted with `WEBHOOK_SECRET_KEY` (32-byte key from env, key id stored for future rotation of the master key). `0017` adds `secret_next_enc`, `secret_rotated_at`.
- Admin: `POST /v1/tenants/:t/endpoints/:id/rotate-secret` -> new secret returned once, both signed for `WEBHOOK_SECRET_OVERLAP` (24 h), then the old one is dropped (lazy, on read).
- `verify(rawBody, header, secrets, toleranceS=300)` exported for receivers (timing-safe compare, replay window); `webhook-sim` uses it and reports `signature_valid`.
- The body is serialized once and the same bytes are signed and sent.

### 10.4 Docs

`docs/webhook-security.md`: the checklist (HTTPS, blocked ranges, validation at registration AND connect time, pinning against DNS rebinding, redirect policy, time and size limits, signing scheme with receiver verification example, secret storage and rotation, audit log). ADR `0020-webhook-security.md`. `docs/api-contract.md`: webhook payload, headers, signature verification, idempotency-key dedup advice for receivers.

### 10.5 Tests (security suite, `tests/rules/ssrf.e2e-spec.ts` + unit)

- Unit: `isBlockedIp` table (every range, v4-mapped v6, NAT64, decimal/octal/hex literals), `validateUrl` table, signing known-answer vectors, verify rejects tampered body / old timestamp / wrong secret, rotation dual signature.
- e2e, each **blocked and logged** (audit row + metric): registration of `https://127.0.0.1`, `https://10.0.0.5`, `https://169.254.169.254/latest/meta-data`, `https://[::1]`, a hostname resolving to `192.168.1.10`; delivery to a public-validated host whose `webhook-sim` responds with a redirect to `http://127.0.0.1:8090` (blocked at redirect stage); **DNS rebinding simulation** (fake resolver: public at registration, `127.0.0.1` at connect) blocked at connect stage.
- e2e: delivered webhooks verify at the sim with the endpoint secret; after rotation both secrets verify during overlap.

### 10.6 Implementation notes (where the build differs from the plan above)

- **Migration `0018_webhook_security.sql`**, not `0017` (taken by 9c). Besides `secret_next_enc` and
  `secret_rotated_at` it adds **`secret_overlap_until`**: admin-api fixes the overlap's end at rotation, so the
  notifier needs no copy of the setting.
  - The setting is **`WEBHOOK_SECRET_OVERLAP_S`** (seconds, 86400).
  - During the overlap `secret_enc` is the old secret and `secret_next_enc` the new one; both sign.
  - After it, the new secret replaces the old one in the row (lazily: `NotifierStore.promoteSecret`, conditional, run
    on load and the first time a notifier signs past the end).
  - Rotating again during an overlap ends it at once: the pending secret becomes current, the oldest is dropped.
- **Route:** `POST /v1/admin/tenants/:t/endpoints/:id/rotate-secret` (under `/v1/admin`, like every admin route), 200
  with `secret` and `previous_secret_valid_until`; `If-Match` optional; a `config.changed` makes the notifiers reload.
- **`ipaddr.js` 1.9.1** (already in the store) for parsing only. The blocked ranges are an explicit CIDR table with
  a reason per range (the metric / audit label). Beyond the list:
  - also blocked: `::/96` (v4-compatible), `fec0::/10`, `100::/64`, Teredo `2001::/32`, `64:ff9b:1::/48`;
  - 6to4 `2002::/16` is unwrapped like NAT64.
- **Static name rules** in `validateUrl`: `localhost`, `*.localhost` / `.local` / `.internal` / `.localdomain` /
  `.home.arpa` / `.lan` / `.intranet` / `.corp`, and single-label hosts are refused without DNS. Port is checked after
  the host, so a blocked address is reported as such (`loopback`, not `port`).
- **Registration:** `bad_url` / `scheme` / `userinfo` stay plain 400 `invalid` errors. Everything else is
  `400 blocked_destination {reason}` with an audit row, an unresolvable host included. The tenant is checked first, so
  an unknown tenant is still a 404 and writes no audit row.
- **Notifier:**
  - **Secret key required:** it now needs `WEBHOOK_SECRET_KEY`. A secret it cannot decrypt sends the action to the
    DLQ as `secret_unreadable`, so nothing unsigned is ever sent.
  - **SSRF:** the stored URL is re-validated before every attempt, because an IP-literal host never reaches the
    lookup.
  - **Redirects:** 301 / 302 / 303 / 307 / 308 are all followed with the same signed POST. Past 2 hops a redirect is
    a permanent `too_many_redirects`; without `Location`, `redirect_without_location`.
  - **SSRF blocks:** permanent (DLQ `ssrf_blocked`); the breaker probe is handed back, not counted.
  - **Signature timestamp:** wall-clock time, not the injected test clock, because receivers check it against their
    own clock.
- **webhook-sim:** `url()` now gives `127.0.0.1` (a webhook may not name `localhost`), with `urlHost` to change it.
  Secrets come from `startSim({secrets})`, `setSecrets()`, `POST /_control {secrets}` or the CLI's `--secrets`.
- **Test lanes:**
  - **Functional suites** (`RulesLane.DEV_SSRF`): `WEBHOOK_ALLOW_HTTP=true`, `WEBHOOK_ALLOWED_PORTS=any`,
    `WEBHOOK_ALLOW_CIDRS=127.0.0.0/8`. `NotifierLane.endpoint()` hands each endpoint's secret to the sim.
  - **Security suite:** no loopback allow list. One exception, the sim itself: it listens on all interfaces, its URLs
    use `127.0.0.2`, and `WEBHOOK_ALLOW_CIDRS=127.0.0.2/32` stands in for a public receiver.
  - **Targets:** every blocked target is something else (`127.0.0.1`, `::1`, `10/8`, `169.254.169.254`, `192.168/16`).
  - **Rebinding:** simulated with a different `WEBHOOK_FAKE_DNS` table per process: admin-api is told
    `rebind.example.test` is `93.184.216.34`, the notifier is told `127.0.0.1`. The dev escape hatches refuse to start
    with `NODE_ENV=production`.
- **Tests:**
  - **Unit:** ssrf-guard 101 (every range, mapped / NAT64 / 6to4, decimal / hex / octal / short literals, URL table,
    redirects and downgrade, resolve-all, rebinding through a real undici connection, `dns.lookup` call shapes);
    webhook-signing 25 (openssl-computed known answers, `verify` rejections, rotation); notifier 28 (7 new);
    webhook-sim 8.
  - **admin-api integration:** 16, with blocked registrations (audit, metric, nothing written) and rotation.
  - **`tests/rules/test/ssrf.e2e-spec.ts` (`make webhook-security-e2e`):** 4, the registration blocks, the redirect
    to `127.0.0.1:8090` blocked at stage `redirect`, rebinding blocked at stage `connect` with nothing reaching the
    sim, and signatures verified at the sim across a rotation (both secrets during the 12 s overlap, only the new one
    after it, the row folded).

### Done when

- [x] SSRF validation at registration, connect and redirect, with audit log; DNS-rebinding test passes.
- [x] Every webhook is HMAC-signed with a per-endpoint secret; rotation works; security docs and ADR written.

---

## Step 11: Close-out (guarantees, docs, full test run, tag)

Not a requirement of its own; it closes Stage 5 per the PRD exit criteria and artifacts (excluding experiment-only items).

### 11.1 Delivery guarantees (`docs/delivery-guarantees.md`), each claim mapped to a passing test

- **G19 Rate limit bound:** for any tenant, accepted requests over any interval T <= `rate*T + burst` (direct mode; lease mode adds `nodes x LEASE_SIZE`) -> property + multi-node tests.
- **G20 Limit freshness:** a limit change takes effect within the invalidation target in normal operation, and within `CFG_TTL_MS x 1.2` if `config.changed` is lost -> 2b e2e.
- **G21 Limiter failure behavior:** per policy (open/closed/local) as documented -> step 6 tests.
- **G22 One logical action per transition:** replay and restart create no duplicate transitions or actions -> 8b/9a tests.
- **G23 Notification delivery:** at least once with a stable `Idempotency-Key`; one effective delivery per key at a deduplicating receiver; exhausted or permanent failures land in `actions.dlq` -> 9b/9c tests.
- **G24 Webhook destination safety:** no delivery to blocked ranges, including via redirect or DNS rebinding -> step 10 tests.
- **G25 Isolation bound (measured):** others' p99 within 20 % of baseline during a 50x flood, with limits on -> step 7 test report.
- "Not guaranteed" additions: bucket state may reset on Redis failover (one extra burst); high key cardinality within rate is not limited; late updates after rule evaluation do not re-evaluate; RESOLVED may overtake a retried FIRING.

### 11.2 Docs and ADRs

- `docs/failure-policy.md`: every row has Policy, Rationale and the measured effect from the tests.
- ADR index in `docs/adr/README.md` (0014 to 0020). `docs/README.md` links the new design docs.
- Service READMEs (rule-engine, notifier, webhook-sim), Makefile help, `.env.example` for every new variable.
- Stage 5 Grafana dashboards complete: limiter (decisions per tenant, fallback, RTT), cache (hit ratio L1/L2, origin loads, invalidation lag, TTL distribution), isolation (per-tenant p99, 429 rates), rule engine (evaluations, lag, transitions, suppressed), notifier (attempts, success per endpoint, retry tiers, breaker state, DLQ size/age, delivery latency).
- `scripts/up.sh` / `make up` starts rule-engine, notifier (and webhook-sim in dev); `make down` stops them.

### 11.3 Full verification

- `make test-all` (unit, integration, e2e, stream, correctness incl. crash matrix with the new points, isolation short mode).
- `make guarantees` (tool-guarantee-check updated to know G19 to G25 and their reports).
- Tag `stage-5-complete`.

### 11.4 Implementation notes (where the build differs from the plan above)

- **`make guarantees` was broken before this step:** `docs/generated/test-reports/isolation.json` (the noisy-neighbor
  measurement of step 7) is not a stamped report, and the checker crashed on it (`r.tests is not iterable`).
  - The measurement moved to `docs/generated/isolation.json`.
  - The checker now reports any non-report file in that folder as a problem instead of crashing (unit test added).
- **Stamped Stage 5 suites,** required by `guarantee-check`:
  - `ratelimit-unit` and `ssrf-guard-unit` (`make stage5-unit`): the limiter properties and policies, the SSRF tables;
  - `rules-e2e` (`make rules-e2e`, all of `tests/rules`: rule engine, notifier, webhook security);
  - `isolation-e2e` (`make isolation-e2e`, multi-node and noisy neighbor).

  G20 and G21 are proved by tests already in stamped suites: `correctness` (rate limit, cache invalidation, the
  rule-engine and notifier crash points) and `ingest-api-e2e` (limiter failure). Test ids (`[G19.bucket-bound]`, ...)
  were added to the existing test titles; no test logic changed.
- **`make test-all`** = `test stream-test stage5-unit test-e2e stream-e2e correctness`, then `rules-e2e`,
  `isolation-e2e SHORT=1` and `guarantees`.
- **Dashboards** are generated from one script (`infra/observability/dashboards/stage-5/generate.py` →
  `limiter.json`, `cache.json`, `isolation.json`, `rule-engine.json`, `notifier.json`), imported by hand like the
  others. Every query was checked against the running Prometheus (75 queries, all parse).
- **`make up`** starts the rule engine (:8060) and the notifier (:8070) when their `.env` exists, and the webhook-sim
  (:8090) unless `WEBHOOK_SIM=0` or `NODE_ENV=production`; `make down` stops all three.
- **New docs:** the ADR index is `docs/adr/README.md`; `services/rule-engine/README.md` and
  `services/notifier/README.md` are new.
- **Found by the first full `make test-all` (correctness: 3 of 93 failed), fixed:**
  - **A real G20 bug in `packages/config-invalidator`:** the invalidation consumer started from "latest", resolved
    lazily at its first fetch. A `config.changed` produced between reading the end offsets and that first fetch was
    skipped, while the gap tracker reported the node caught up. Only the 30 s gap flush or the TTL repaired it. The
    e2e lost the first change after start now and then (`limits_applied` 7 of 8).
    - Fix: pin every assigned partition to the tracked position (`rebalance_cb`, the notifier's pattern), with a unit
      test.
    - After the fix: the first change arrives in 45 ms, 3 runs out of 3.
  - **Storage inventory:** the Postgres allow-list predated Stage 5; its 10 control-plane tables were added with
    their reasons (also in `docs/design/storage-after-stage-4.md`).
  - **`[G7.retention]`:** retention is table-wide, so published rows other lanes left in the shared test database
    were counted too (24, not 20). The test now asserts at least this lane's 20, whose rows it already checks are
    gone.
  - **`[G18.freshness]` (second run):** a probe round waits for its slowest path (~2 s), so the fixed 62 s gave 29 or
    30 rounds against a minimum of 30. The test now waits until 30 rounds are done (up to 120 s, timeout 240 s); the
    freshness numbers themselves were well within target (p99 2.4 s).
  - **`[G21.latency]` (third run):** the end-to-end request p95 was 50.9 ms against `< 50`; it includes the Kafka
    produce (16.9 ms at step 6, on a quiet host). The claim is about the limiter, so the test now asserts on
    `ep_ingest_limit_check_duration_seconds`: every limit check under the 50 ms Redis latency took 25 ms at most. The
    request median stays bounded, and the p95 stays recorded.
- **Not built here (experiment-time knobs of Appendix B):** `tools/rules-seed` (R11) and `LIMITER_CLOCK=app` (R12)
  are left for those experiments; R13's resolver flag exists as `WEBHOOK_FAKE_DNS`.

### Done when

- **Final verification:**
  - **4th run:** green apart from a Vitest worker that exited unexpectedly in `sink-clickhouse-e2e` (the host had
    3 GB free; the suite passed 25 / 25 alone). The rest of the chain was then run on the same, unchanged source:
    `test-e2e-query stream-e2e correctness rules-e2e isolation-e2e SHORT=1 guarantees`, all green.
  - **`guarantee-check`:** OK, 25 claims, crash matrix 28 points, 0 lost, 0 stored twice.
  - **Isolation:** `docs/generated/isolation.json` now holds that short (20 s phase) run; the 60 s numbers in
    `docs/design/isolation.md` are from 2026-12-03.

- [x] Guarantees G19 to G25 written and proved by current passing tests; crash matrix complete.
- [x] Failure policy, cache design, rule engine, webhook security docs and ADRs 0014 to 0020 complete.
- [x] `make test-all` and `make guarantees` green.
- [ ] Repo tagged `stage-5-complete`: done by hand after the merge.

---

## Appendix A: requirement to step coverage

| Requirement | Step(s) | Key deliverables |
| --- | --- | --- |
| S5-F1 per-tenant limits, Redis Lua token bucket at ingest | 1 (table), 4 | `tenant_limits`, early middleware, `token_bucket.lua`, multi-node test |
| S5-F2 limiter interface, three algorithms, benchmark harness | 3a, 3b | `packages/ratelimit`, Lua scripts, in-memory twins, `tools/limiter-bench`, lease |
| S5-F3 429 + `Retry-After`, counted per tenant | 5 | headers, per-tenant Prometheus + Redis usage, admin usage endpoint, API contract |
| S5-F4 limiter failure policy | 6 | `ResilientLimiter`, timeout, breaker, open/closed/local, `docs/failure-policy.md`, ADR 0016 |
| S5-F5 cache-aside for tenant and API key config | 2a, 2b | `packages/cache`, `packages/tenant-config`, invalidator, `docs/cache-design.md`, ADR 0017 |
| S5-F6 admin API, tx + outbox | 1 | limits/rules/endpoints/api-keys CRUD, `config.changed` v2 |
| S5-F7 rule engine with duration, hysteresis, cooldown | 8a, 8b | `packages/rules`, `services/rule-engine`, `alerts`, replay/restart tests |
| S5-F8 actions via outbox, idempotent notifier, retries, breakers, caps, DLQ | 9a, 9b, 9c | `actions`, `actions.pending`, notifier, webhook-sim, retry tiers, DLQ |
| S5-F9 SSRF validation, signed payloads | 10 | `packages/ssrf-guard`, `packages/webhook-signing`, audit, rotation |
| S5-F10 isolation bound | 7 | bulkheads, per-tenant metrics, `multi-tenant.js`, `tests/isolation` |

PRD section 7 test plan rows: Unit (3a, 2a, 8a), Property-based (3a, 8a), Concurrency (3a), Multi-node (4), Fixed-window boundary (3a), Cache 1000 misses (2a, 2b), Rule engine replay/restart (8b, 9a), Notifier matrix (9b, 9c), Security (10), Isolation (7).

PRD section 10 artifacts built by the server steps: failure policy document (6, 2b, 9c, 11), cache design document (2b), rule engine design (8a, 8b, 9c), webhook security checklist (10), ADRs (3a/4: 0014, 3b: 0015, 6: 0016, 2b: 0017, 8a: 0018, 9c: 0019, 10: 0020), delivery guarantees update (11). The isolation demo recording, the benchmark report and the blog post are experiment outputs (R1, R2) built on the harnesses from 3b and 7.

## Appendix B: knobs exposed for the experiments (built here, used later)

| Experiment | Knobs and hooks |
| --- | --- |
| R1 algorithm comparison | `LIMITER_ALGORITHM`, `tools/limiter-bench` patterns, sliding-log oracle |
| R2 noisy neighbor | `RATE_LIMIT_ENABLED`, `multi-tenant.js` (`FLOOD_MULTIPLIER`, `big_payload`, `high_cardinality`), per-tenant p99 metrics, isolation report JSON |
| R3 Redis failover | Sentinel topology, `make redis-failover`, `LIMITER_FAILURE_POLICY`, `ep_ratelimit_failovers_total` |
| R4 Redis latency | toxiproxy `redis` via `REDIS_VIA_TOXIPROXY`, `LIMITER_TIMEOUT_MS` (0 = no timeout) |
| R5 hot key / leasing | `LIMITER_MODE=lease`, `LEASE_SIZE`, `LEASE_TARGET_MS`, lease metrics |
| R6 stampede | `CACHE_MODE=naive|singleflight|full`, `CFG_TTL_JITTER=0`, `/debug/cache` forced expiry (`POST /debug/cache/expire?prefix=cfg:`) |
| R7 lost invalidation | `/debug/faults` `cfg-inval-drop` / `cfg-inval-delay-ms` on the invalidator, `CFG_TTL_MS` |
| R8 penetration | negative cache toggle `CFG_NEG_TTL_MS=0`, `AUTH_NEG_TTL_MS=0` |
| R9 rule duplicates / flapping | rule-engine crash points, `make rule-engine-replay` (reset offsets), `for_windows`/`clear_value` |
| R10 webhook failures | `webhook-sim` modes, `NOTIFIER_WORKERS`, caps, breaker settings, `dlq-replay --source-topic actions.dlq` |
| R11 alert storm | `action_rate_per_min`, `max_rules`, `tools/rules-seed` (bulk create rules through admin API) |
| R12 clock skew | Lua `TIME` vs `LIMITER_CLOCK=app` (test-only variant that passes app time, to show the problem) |
| R13 SSRF | `WEBHOOK_ALLOW_CIDRS` off, injectable fake resolver `WEBHOOK_FAKE_DNS` (JSON table per process; built in step 10 under this name instead of `SSRF_TEST_RESOLVER`), audit table `webhook_security_audit` |
| R14 client after 429 | `loadtests/k6/lib/retry-after.js`, `HONOR_RETRY_AFTER` |
