# Stage 9 Server Build Plan: Frontend and Real-Time (server side)

*Source: `PRDs/EventPulse Stage 9 Frontend and Real-Time.md`. Scope: build the **server side** of Stage 9 so that all ten functional requirements, S9-F1 to S9-F10, are delivered from the backend: a realtime gateway (`services/realtime-gateway`) with WebSocket and SSE endpoints, tenant-scoped short-lived tickets, throttling and per-key conflation, a per-connection backpressure policy, sequence numbers with resume and resync, data-age and pipeline-status signals, the server APIs the three dashboard views need (Overview, Alerts, Explore), two gateway instances behind a load balancer with a documented fan-out choice, a measured server performance budget, and scripted demo scenarios. The break-it experiments U1 to U12 are out of scope. This plan only makes sure the server exposes the knobs and metrics those experiments will need (Appendix B).*

*Base: the Stage 6 server (current `main` line). Stage 7 (Kubernetes, Envoy edge, images, SLOs) and Stage 8 are **not built yet**. Everything here runs locally (services as host processes, infrastructure in compose), and is written so that Stage 7 can lift it into the cluster without code changes (section 0.4, "Cloud readiness rules").*

*The React dashboard (`apps/dashboard`) is a separate plan. Every step below ends with a **"Frontend hand-off"** list: exactly what the dashboard plan consumes from this step. S9-F7, S9-F8 and S9-F9 are owned here for everything the server must provide; their browser half is owned by the dashboard plan.*

---

## 0. How to use this plan

- There are **ten requirements and ten build steps** (plus Step 0 for shared foundations and a close-out step). Each requirement is owned by **exactly one** step. The owning step delivers the requirement *completely* on the server: code, config, metrics, tests and docs. A later step may *reuse* or *extend* something built earlier; when it does, that is listed in its own "Extends" line.
- Steps are **ordered by dependency, not by requirement number**. The order follows PRD section 6 (skeleton and auth, data path, both transports, throttle, backpressure, sequencing), then data age, then the dashboard APIs, then the second instance, then the performance pass, then the demo.
- Every step ends with a **"Done when"** checklist. Don't start the next step until every box is ticked.
- Every step gets an **"Implementation notes"** section, filled in while building: where the build differs from the plan, and why.
- Commit only when you say so (project rule), at the end of a step, same style as before (for example `S9 step 3: throttling and per-key conflation (S9-F2)`).
- Run the step's own unit, integration and e2e suites per step. Run `make test-all` and `make guarantees` **once, in the close-out step**, not per step.
- Never write a guarantee before the test that proves it passes. The close-out step writes the Stage 9 guarantees last, only from passing tests.

| Step | Requirement | One-line summary |
| --- | --- | --- |
| 0 | (foundations) | Service scaffold `services/realtime-gateway`, `packages/realtime-protocol`, new topic name `alerts.changed`, ports, Make targets, test package `tests/realtime`, Prometheus job, Stage 9 dashboard folder, cloud-readiness rules |
| 1 | S9-F5 | `POST /v1/realtime/ticket` in query-api (HMAC-signed, 30 s, tenant-scoped, single-use); gateway handshake auth on WS and SSE; subscription authorization (tenant only from the ticket); limits on connections, subscriptions, message size and rate, connect attempts; revocation closes live connections |
| 2 | S9-F1 | Aggregate consumption of `aggregates.out`, merge of per-partition partials into tenant windows, bounded in-memory series state, warm-up by replay; subscribe -> snapshot -> updates; one transport-neutral core serving both WebSocket and SSE |
| 3 | S9-F2 | Throttling with a configurable maximum update rate per subscription (default 4/s) on a timing wheel, per-key conflation (latest version wins), shared subscription groups, conflation counters |
| 4 | S9-F3 | Per-connection backpressure: high/low buffer watermarks, keep conflating while paused, disconnect persistently slow clients with reason `slow`, hard cap, node-wide buffer guard, dead-peer detection; same policy on SSE |
| 5 | S9-F4 | Per-subscription sequence numbers, resume after reconnect (WS `resume`, SSE `Last-Event-ID` via a signed session cookie), resync on gap (client-requested and server-initiated), resume buffers bounded in time and bytes |
| 6 | S9-F8 | Data-age and connection-status signals: `status` frames (pipeline live/stalled from `__probe` aggregates, watermark, server time), per-update `data_ts`, heartbeats on both transports, `GET /v1/realtime/status`; the server never presents stale data as live |
| 7 | S9-F7 | Server support for the three views: `alerts.changed` topic from the rule engine (outbox, same transaction), gateway `alerts` channel, Overview `types:"*"` + top-N, Query API `GET /v1/alerts`, `/v1/alerts/history`, `/v1/types`, CORS; Explore over the existing Query API |
| 8 | S9-F6 | Two gateway instances behind a local Envoy edge (WebSocket upgrade, SSE without buffering, idle timeouts, health checks), own consumer identity per instance (fan-out choice + ADR), graceful drain with staggered reconnect hints |
| 9 | S9-F9 | Server performance budget: bounded update rate at 100x input, serialize-once fan-out, optional permessage-deflate, payload caps, `tools/agg-flood` synthetic input, k6 WebSocket load and 1 h soak, per-connection memory and the limiting resource measured; `docs/perf-budget.md` (server half) |
| 10 | S9-F10 | `tools/demo`: seeded demo tenants, rules and endpoints; scripted scenarios steady / spike / noisy tenant / chaos; gateway `usage` channel (accepted vs 429 per second); `docs/demo-script.md` |
| 11 | (close-out) | Guarantees G34+, `docs/realtime-protocol.md` final, ADRs, runbooks, `make test-all`, `make guarantees` (tag `stage-9-complete` only after the dashboard plan is done) |

### Target repo layout after the server part of Stage 9

```
services/realtime-gateway/                  # plain node:http + ws (:8120, second instance :8121)
  src/main.ts  config.ts  metrics.ts         #   lifecycle, env, ep_gw_* metrics
  src/auth/      (ticket verify, replay guard, session cookie, revocation)            (1, 5)
  src/limits/    (per-node / per-tenant / per-connection caps, connect-rate buckets)    (1)
  src/source/    (aggregates.out + alerts.changed consumers, warm-up, merge)          (2, 7, 8)
  src/state/     (series store, alert store, pipeline status)                          (2, 6, 7)
  src/core/      (session, subscription, group, scheduler, conflation, backpressure)   (2, 3, 4, 5)
  src/transport/ (ws.ts, sse.ts: the only transport-specific code)                     (2)
  Dockerfile                                                                            (0)
packages/realtime-protocol/                 # frame types, zod schemas, codes, seq helpers, shared with the dashboard (0, 1, 5)
packages/realtime-ticket/                   # sign / verify tickets (query-api issues, gateway verifies) (1)
services/query-api/src/realtime/            # POST /v1/realtime/ticket (1)
services/query-api/src/alerts/              # GET /v1/alerts, /v1/alerts/history (7)
services/query-api/src/types/               # GET /v1/types (7)
services/rule-engine/src/store.ts           # + alerts.changed outbox row per new transition (7)
schemas/alerts/v1.avsc                       # alerts.changed-value (7)
infra/compose/docker-compose.edge.yml        # Envoy edge :8080 (8)
infra/compose/envoy/edge.yaml                # routes: /v1/realtime/* -> gateways, /v1/* -> query-api, / -> dashboard (8)
deploy/observability/rules/stage-9.yml   # recording rules and alerts (4, 6, 8, 9)
infra/observability/dashboards/stage-9/      # gateway, fan-out, backpressure, demo (per step)
tools/agg-flood/                             # synthetic high-rate aggregates for perf and demo (9)
tools/demo/                                  # seed + scenarios + chaos triggers (10)
tests/realtime/                              # integration, security, e2e (Vitest)
tests/ws-load/                               # k6 WebSocket scenarios and soak (9)
docs/realtime-protocol.md  docs/perf-budget.md  docs/demo-script.md
docs/runbooks/realtime-gateway.md
docs/adr/0034..0037-*.md
```

Notes:

- The gateway follows the `outbox-relay` / `processor` shape, **not** NestJS: plain `node:http`, the `ws` library, `/healthz`, `/readyz`, `/metrics`, `/debug/stats`. The HTTP server that serves `/metrics` also serves the upgrade and SSE routes (one port per instance).
- Ports: `realtime-gateway` `:8120` (second instance `:8121`), Envoy edge `:8080` (admin `:9901`), dashboard dev server `:5173` (dashboard plan). All checked free in step 0 (`8081` is the schema registry).
- All new topic, group and header names go in `packages/kafka-config/src/topics.ts`.
- Next free numbers: core migration `0022`, shard migration `0007`, ADR `0028`, guarantee `G34`. (After merging Stage 7, which took ADRs 0028-0033 and shard migration 0007, the Stage 9 ADRs are 0034-0037 and its shard migration is 0008.)
- **Reserved tenant `__probe`** (freshness prober) is never subscribable by a tenant, but the gateway uses its aggregates as the pipeline heartbeat (step 6).

### Cross-cutting decisions made up front (each recorded in the step that owns it)

| Decision | Choice | Why | Owner |
| --- | --- | --- | --- |
| Gateway stack | Plain `node:http` + `ws` (no framework); SSE is plain HTTP streaming on the same server | PRD; full control over `bufferedAmount`, upgrade handling and write backpressure; matches the repo's non-API services | 0 |
| Who issues tickets | **query-api** (`POST /v1/realtime/ticket`, tenant API key) | It already authenticates tenant keys through `packages/tenant-auth` (cache + shard router) and is the browser's read API; the gateway then needs no Postgres access at all | 1 |
| Ticket format | `rt1.<base64url(JSON payload)>.<base64url(HMAC-SHA256)>`, payload `{v, tid, jti, kh, iat, exp, aud:"realtime", kid}`, TTL 30 s, key ring with `kid` (current + previous) | Stateless verification on any gateway instance; rotation without downtime; `kh` (key-hash prefix) lets a key revocation close the connections it opened | 1 |
| Single use | `SET rt:jti:{<jti>} 1 NX PX <ttl>` on the main Redis (`ep-main`, Sentinel). Policy when Redis is down: `TICKET_REPLAY_POLICY=closed` (default: refuse new connections, 503) | A replayed ticket is exactly what U9 tries; failing closed only blocks *new* connections, live ones are unaffected | 1 |
| Tenant source | The ticket, always. A `tenant`/`tenant_id` field in any client frame is a protocol error (`forbidden`), never ignored silently | PRD S9-F5; makes the test for "client-supplied tenant" a positive assertion | 1 |
| SSE auth across reconnects | First SSE request carries `?ticket=`; the gateway answers with a signed, HttpOnly, `SameSite=Strict`, `Path=/v1/realtime` session cookie (`ep_rt`, 15 min, same secret ring). `EventSource`'s automatic reconnect then works with the cookie + `Last-Event-ID` header | `EventSource` reuses the original URL on reconnect, and a single-use ticket in that URL would fail; this needs the dashboard and gateway on one origin (the edge, step 8) | 5 |
| Fan-out | **Each gateway instance reads every partition of `aggregates.out` and `alerts.changed` itself** (manual assignment, identity `gw-<GW_INSTANCE_ID>`, no committed offsets; warm-up by timestamp replay). Redis pub/sub is documented as the rejected alternative | No new moving part, state rebuildable from the log, instances fully independent; cost = N x topic egress and N x state, measured in step 8 | 8 (consumption code in 2) |
| State model | Per (tenant, window spec): per type a ring of the last `RETAIN` windows; each cell keeps the per-`src_partition` partials (highest version wins) and their merged total | `aggregates.out` carries partials per source partition (and per salt bucket, S6-F7); only the merge is a tenant value; same rule as the rule engine's assembler | 2 |
| Snapshot source | Gateway memory only (warm-up replays `aggregates.out` from `now - max horizon`); history beyond the retained windows is the Query API's job (Explore) | A reconnect storm then never touches ClickHouse; readiness waits for warm-up | 2 |
| Throttle mechanism | One timing wheel (25 ms slots) per process; each subscription *group* has a rate and a random phase; per-group dirty map; per-member pending map only while a member is paused | Thousands of subscriptions without thousands of timers; no synchronized bursts; slow members never slow the group | 3 |
| Slow client | Stop at `GW_BUFFER_HIGH` (1 MB), resume below `GW_BUFFER_LOW` (256 KB), close with `4009 slow` after `GW_SLOW_GRACE_MS` (10 s) paused, terminate at `GW_BUFFER_HARD` (4 MB) | PRD S9-F3: conflate, stop, disconnect with a reason; hysteresis avoids flapping | 4 |
| Resume scope | Same instance (`boot` id) and session held <= `GW_RESUME_TTL_MS` (30 s): replay buffered frames; otherwise snapshot with `resumed:false` | With round-robin load balancing a reconnect often lands on the other instance; a snapshot is always correct, resume is an optimization | 5 |
| Pipeline liveness | The freshness prober's `__probe` events flow through the processor every few seconds, so the newest `__probe` aggregate `emitted_at` is a heartbeat of the whole pipeline; no input for a tenant is then distinguishable from a stalled processor | PRD S9-F8: "marks data as stale when updates stop, instead of showing a flat line" | 6 |
| Alerts to the gateway | New compacted topic `alerts.changed`, key `tenant|rule_id`, one record per **new** transition, written through the shard outbox **in the rule engine's existing transaction** | Exactly the alert state the database committed; compaction makes a replay from the beginning equal to the current state of every alert | 7 |
| Edge | Envoy in compose (`:8080`) in front of both gateways, query-api and the dashboard; same origin for the browser | Stage 7 PRD picks Nginx or Envoy for the edge (S7-F6); the config is written to be reused there | 8 |

### 0.4 Cloud readiness rules (apply to every step)

Stage 7 will run this in Kubernetes. Everything built here must already satisfy:

1. **Config only from env**, parsed and validated once in `config.ts` (fail fast with a clear message). Secrets (`REALTIME_TICKET_KEYS`, Redis/Kafka credentials) only from env, never committed, never logged.
2. **Stateless instances.** All gateway state is rebuildable from Kafka; no local disk; any instance can serve any tenant; no sticky sessions required (resume is an optimization that falls back to a snapshot).
3. **Identity from env:** `GW_INSTANCE_ID` (defaults to `hostname`; a pod name in Kubernetes).
4. **Health:** `/healthz` (process alive, event loop not blocked > 5 s), `/readyz` (warm-up done, Kafka assigned, Redis reachable for tickets, not draining). Readiness never depends on connected clients.
5. **Graceful shutdown on SIGTERM:** readiness 503, stop accepting upgrades, send `goaway` with a jittered `reconnect_after_ms`, close connections spread over `GW_DRAIN_MS`, then exit within `GW_SHUTDOWN_TIMEOUT_MS` (below a pod's `terminationGracePeriodSeconds`).
6. **Ports and URLs configurable:** `PORT`, `GW_PUBLIC_WS_URL`, `GW_PUBLIC_SSE_URL`, `CORS_ORIGINS`; nothing assumes `localhost`.
7. **Container image:** `services/realtime-gateway/Dockerfile` (multi-stage, `node:24-alpine`, non-root user, `tini` as PID 1, `NODE_OPTIONS=--max-old-space-size` from env, `EXPOSE 8120`, `HEALTHCHECK` for local `docker run`). Stage 7 builds the images of the other services; this one is ready first.
8. **Resource facts documented** for the Kubernetes manifests: memory per connection, file descriptors (`ulimit -n`), CPU per 1k connections at 4 Hz (measured in step 9).
9. **Structured JSON logs** with `service`, `instance`, `tenant` (never ticket or key material), and `/metrics` in Prometheus format with the `ep_gw_` prefix.

---

## Step 0: Foundations

**Purpose:** everything shared by the later steps. No requirement is delivered here.

### 0.1 New workspace packages

- `services/realtime-gateway` (`@eventpulse/realtime-gateway`): `package.json` (deps: `ws`, `@confluentinc/kafka-javascript` through `@eventpulse/kafka-config`, `@eventpulse/schema`, `@eventpulse/redis`, `@eventpulse/realtime-protocol`, `@eventpulse/realtime-ticket`, `@prometheus-io/client`), `tsconfig.json`, `vitest.config.ts`, `src/main.ts` with the lifecycle only (HTTP server, `/healthz`, `/readyz`, `/metrics`, `/debug/stats`, SIGTERM handling, JSON logger), `src/config.ts` with the full env table (filled per step), `Dockerfile`, `README.md`.
- `packages/realtime-protocol`: frame types and runtime validation (zod, already used in the repo; otherwise a hand-written validator) for every client and server frame, close codes, error codes, `MAX_CLIENT_FRAME_BYTES`. Pure TypeScript, no Node APIs, so the dashboard imports the same file. Filled in steps 1-7.
- `packages/realtime-ticket`: sign/verify with a key ring. Filled in step 1.
- `tests/realtime` (`@eventpulse/realtime-tests`): Vitest configs for `*.int-spec.ts` (needs Kafka, Redis, query-api) and `*.e2e-spec.ts` (needs `make up` + gateways); helpers `wsClient()`, `sseClient()` (a minimal SSE parser over `fetch` streaming so tests can read raw frames and set headers), `issueTicket(apiKey)`, `publishAggregate()` (writes Avro records to `aggregates.out`).

### 0.2 Names, ports, Makefile, scripts

- `packages/kafka-config/src/topics.ts`: `TOPIC_ALERTS_CHANGED = 'alerts.changed'` (created in step 7), `GATEWAY_IDENTITY_PREFIX = 'gw-'`, `TOPIC_AGGREGATES_SYNTHETIC = 'aggregates.synthetic'` (created in step 9, dev only).
- `scripts/up.sh` / `down.sh`: start `realtime-gateway` on `:8120` after query-api (a second instance on `:8121` is added in step 8). `make up` keeps working with `GW=0` to skip it.
- Makefile section `# --- Stage 9 ---`: `gw-up`, `gw-down`, `gw-logs N=1`, `gw-stats`, `realtime-test`, `realtime-int-test`, `realtime-e2e`, plus per-step targets added later.
- Prometheus: scrape job `realtime-gateway` (targets `host.docker.internal:8120`, `:8121`, label `instance`), rule file `deploy/observability/rules/stage-9.yml` (empty groups now; `make prom-rules-check` loads it).
- Grafana folder `infra/observability/dashboards/stage-9/` with an empty "Realtime gateway" dashboard (filled per step).

### 0.3 Protocol document skeleton

`docs/realtime-protocol.md` created with the section headings (transports, auth, frames, codes, sequencing, throttling, backpressure, status, limits). Each step fills its section; step 11 checks it against the code.

### 0.4 Tests

- Gateway starts, `/healthz` 200, `/readyz` 503 until warm-up (warm-up is a no-op until step 2), `/metrics` exposes `process_*` and `ep_gw_build_info`.
- SIGTERM exits 0 within `GW_SHUTDOWN_TIMEOUT_MS`.
- `docker build services/realtime-gateway` succeeds and the container answers `/healthz` (cloud-readiness rule 7).
- Config: unit test that every documented variable parses, bad values fail fast with the variable name.

### 0.5 Implementation notes

- **No zod.** The repo has no zod dependency; `packages/realtime-protocol` will validate frames with hand-written
  validators (step 1) to keep it dependency-free and browser-safe. Step 0 holds the codes, limits and paths only.
- **`realtime-ticket` in step 0:** claim types and the key-ring parser (both services validate `REALTIME_TICKET_KEYS`
  at startup, secrets >= 32 bytes, never echoed in errors); sign/verify come in step 1.
- **Close-code helper:** `closeAction(code)` in the protocol package maps every close code to one client action
  (`reconnect`, `reconnect_new_ticket`, `backoff_then_reconnect`, `stop`), so the dashboard and the test clients
  share one table.
- **Image base:** `node:24-bookworm-slim`, not Alpine. The Kafka client ships a prebuilt librdkafka binding for glibc;
  on musl it would compile from source. `tini` from apt, runs as `node`, about 270 MB.
- **`pnpm deploy` and `.gitignore`:** deploy packs workspace dependencies with npm's packlist rules, and
  `packages/kafka-config/.gitignore` (`dist/`) dropped every file except `main`: the container failed with
  `ERR_MODULE_NOT_FOUND .../kafka-config/dist/topics.js`. Fixed by `"files": ["dist"]` in `hashring`, `kafka-config`,
  `realtime-protocol` and `realtime-ticket` (no effect on workspace links). `--legacy` deploy (pnpm 12 otherwise wants
  `inject-workspace-packages`). Build context filtered by `services/realtime-gateway/Dockerfile.dockerignore`, so the
  root context needs no `.dockerignore`.
- **Metric label `gateway`, not `instance`:** `ep_gw_build_info{instance=...}` collided with Prometheus' target label
  and was renamed `exported_instance` on scrape; the label is `gateway` (= `GW_INSTANCE_ID`). Same rule for every later
  `ep_gw_*` metric that needs the instance id.
- **Shutdown in step 0:** readiness 503 at once, `server.close()` + `closeIdleConnections()`, and
  `closeAllConnections()` when `GW_SHUTDOWN_TIMEOUT_MS` (min 1 s, default 25 s) passes; exit 0 either way. Tested with
  a connection held busy (exits after the timeout) and through `docker stop` (tini -> SIGTERM, exit 0 in ~0.2 s).
- **`/readyz` during drain** answers 503 with `connection: close`.
- **Test helpers (`tests/realtime/src`):** `wsConnect` (resolves with the HTTP status when an upgrade is refused, so
  security tests can assert 401/403/429), `sseConnect` (fetch-stream SSE client: custom headers such as `Cookie` and
  `Last-Event-ID`, `pause()` for stalled-reader tests; parser unit-tested incl. `\r\n` split at every position),
  `issueTicket`, `AggregateProducer` (Avro `aggregates.out-value`, processor key format). The integration config has
  `passWithNoTests` until step 1 adds the first suite (remove it then).
- **`make up`** builds and starts the gateway after the query API when `services/realtime-gateway/.env` exists;
  `GW=0` skips it. `make down` stops it first.
- **Grafana:** `infra/observability/dashboards/stage-9/generate.py` (Stage 5 helpers, like Stage 6) -> `gateway.json`,
  imported by hand like the other stage JSONs.
- Make targets added: `gw-up`, `gw-down`, `gw-logs`, `gw-stats`, `gw-image`, `realtime-test`, `realtime-int-test`,
  `realtime-e2e`.

### Done when

- [x] Gateway scaffold, protocol and ticket packages, test package exist and build in the workspace (unit tests: protocol 5, ticket 9, gateway 16, helpers 4).
- [x] The gateway starts on the host (`make gw-up`; `scripts/up.sh` / `down.sh` wired, syntax-checked, full `make up` not run in step 0); Prometheus scrapes it (`ep_gw_build_info{gateway="gw-1"}` queried; `:8121` down until step 8); the Stage 9 rule file loads (`make prom-rules-check`).
- [x] Docker image builds and runs (healthy, user `node`); SIGTERM test passes (in-process and `docker stop`, exit 0); e2e smoke `make realtime-e2e` 2 passed.

---

## Step 1: S9-F5 Authentication, authorization and limits

**Requirement:** authentication by short-lived ticket scoped to a tenant; subscription authorization; limits on connections and subscriptions.

**Extends:** query-api (new module), `packages/tenant-auth` (reused as is), `packages/ratelimit` (reused for ticket issuance), main Redis client, gateway skeleton (step 0).

### 1.1 Ticket issuance (query-api: `services/query-api/src/realtime/`)

`POST /v1/realtime/ticket`, `Authorization: Bearer <tenant API key>` (the existing `ApiKeyGuard`; the tenant comes from the key).

- Body: none, or `{ "transport": "ws" | "sse" }` (informational, logged).
- 201: `{ "ticket": "rt1....", "expires_at": "<ISO>", "ws_url": GW_PUBLIC_WS_URL, "sse_url": GW_PUBLIC_SSE_URL, "heartbeat_ms": 15000 }`.
- 401 unknown/revoked key; 429 + `Retry-After` when the tenant asks for tickets faster than `TICKET_RATE_PER_S` (2/s, burst 10) using `packages/ratelimit` (key `rl:tk:{tenant}`), so a reconnect loop cannot hammer the API; 503 when the limiter store is down and `LIMITER_FAILURE_POLICY=closed`.
- Payload: `{ v:1, tid:<tenant>, jti:<uuid v4>, kh:<first 16 hex of sha256(api key)>, iat, exp: iat + TICKET_TTL_S (30), aud:"realtime", kid }`.
- The reserved tenant `__probe` never gets a ticket (403).
- Metrics: `ep_rt_tickets_issued_total{result=ok|rate_limited|unauthorized|forbidden}`.

### 1.2 `packages/realtime-ticket`

- `signTicket(payload, keyRing)`, `verifyTicket(token, keyRing, now) -> { ok:true, claims } | { ok:false, reason: malformed|bad_signature|unknown_kid|expired|not_yet_valid|wrong_audience }`.
- HMAC-SHA256, constant-time compare (`crypto.timingSafeEqual`), max token length 1024, allowed clock skew `TICKET_SKEW_S` (5 s) on `iat` only.
- Key ring from env `REALTIME_TICKET_KEYS=kid1:base64secret,kid0:base64secret` (first = signing key, others verify only). Secrets >= 32 bytes, enforced at startup in both services.
- The same ring signs the SSE session cookie in step 5 (`aud:"realtime-session"`), so one secret set covers both.

### 1.3 Gateway handshake

- **WS:** `GET /v1/realtime/ws?ticket=...` (the browser cannot set headers on the handshake; the ticket is in the URL and is single-use and 30 s, so a logged URL is useless). Authentication runs in the HTTP `upgrade` handler **before** `handleUpgrade`: a rejected request gets a plain HTTP response (`401`/`403`/`429`/`503`) and the socket is destroyed; no WebSocket is opened.
- **SSE:** `GET /v1/realtime/sse?ticket=...&subs=...` (same checks; the cookie path is added in step 5).
- Order of checks (cheapest first): node connection cap -> `Origin` in `CORS_ORIGINS` (WS has no CORS, so the origin is checked by hand) -> per-IP connect rate -> ticket signature/expiry -> single-use (`SET NX`) -> per-tenant connect rate -> per-tenant connection cap.
- A verified ticket creates a `Session { id, tenant, kh, boot, openedAt, transport }`. The ticket string is dropped from memory.
- `Session` has a max age `GW_MAX_SESSION_AGE_MS` (1 h): after it, the server sends `{"type":"error","code":"reauth"}` and closes with `4012`, so a long-lived connection is re-authorized at least hourly.

### 1.4 Protocol parser and subscription authorization

- Client frames are size-checked (`ws` option `maxPayload = GW_MAX_CLIENT_FRAME_BYTES`, 4 KB -> close `1009`), JSON-parsed, validated against `packages/realtime-protocol` (unknown `type`, unknown fields, wrong types -> `{"type":"error","code":"bad_request"}`; 5 bad frames -> close `4400`).
- `subscribe`: `{ type, id (1-32 chars [A-Za-z0-9_-]), channel: "aggregates" (default) | "alerts" | "usage", metric, window, types }`. Validation: `window` in the configured window specs (`1m`, `5m_s1m`, `1h`), `metric` in `count|value_count|sum|avg|min|max`, `types` 1-50 names or `"*"` (step 7), `max_hz` optional (step 3).
- **Any `tenant`, `tenant_id` or `tid` field in any frame** -> `error forbidden` + metric `ep_gw_forbidden_total{reason="client_tenant"}`, connection kept (the frame is just refused). The data scope of every subscription is `session.tenant`, which is the only tenant the state store is ever queried with.
- `unsubscribe {id}`, `ping` (answered with `pong` + `server_time`).
- Duplicate subscription `id` on one session -> `error bad_request`.

### 1.5 Limits

| Limit | Env (default) | On breach |
| --- | --- | --- |
| Connections per node | `GW_MAX_CONNECTIONS` (5000) | HTTP 503 `node_full` at the handshake |
| Connections per tenant per node | `GW_MAX_CONN_PER_TENANT` (50) | HTTP 429 `tenant_connections` |
| Connect attempts per tenant | `GW_CONNECT_RATE_PER_TENANT` (5/s, burst 20), in-process token bucket | HTTP 429 + `Retry-After` |
| Connect attempts per IP | `GW_CONNECT_RATE_PER_IP` (10/s, burst 30) | HTTP 429 |
| Subscriptions per connection | `GW_MAX_SUBS_PER_CONN` (20) | `error limit` on that subscribe |
| Types per subscription | 50 | `error bad_request` |
| Client frame size | `GW_MAX_CLIENT_FRAME_BYTES` (4096) | close `1009` |
| Client frame rate | `GW_CLIENT_MSG_RATE` (20/s, burst 40) per connection | `error limit`; 3 breaches in 10 s -> close `4008` |
| Resync requests | 1 per `GW_RESYNC_MIN_INTERVAL_MS` (2 s) per subscription | `error limit` (step 5 uses it) |

Per-tenant counts are per node; the global per-tenant bound is `nodes x GW_MAX_CONN_PER_TENANT` plus the ticket issuance rate in query-api (documented in `realtime-protocol.md`).

### 1.6 Revocation

- The gateway consumes `config.changed` with its own per-node group (`configInvalidationGroup('realtime-gateway', host, pid)`, the Stage 5 pattern). On `kind = api_key` with `deleted`/revoked, it closes every session whose `kh` matches with `4010 revoked`.
- On a tenant being disabled/removed (if the config event says so), close every session of that tenant with `4003 forbidden`.

### 1.7 Close codes and error codes (in `packages/realtime-protocol`)

`1000` normal, `1001` going away (drain), `1009` too big, `1012` service restart, `4001` unauthorized, `4003` forbidden, `4008` policy/limit, `4009` slow (step 4), `4010` revoked, `4012` reauth, `4400` protocol errors. Error frame codes: `bad_request | forbidden | limit | slow | reauth | resync_limited | internal`.

### 1.8 Metrics

`ep_gw_connections{transport}`, `ep_gw_handshakes_total{transport,result}` (`ok|bad_ticket|expired|replayed|origin|node_full|tenant_conn|rate_ip|rate_tenant|redis_down`), `ep_gw_subscriptions{channel}`, `ep_gw_client_frames_total{type,result}`, `ep_gw_closes_total{code}`, `ep_gw_forbidden_total{reason}`. Tenant labels only via the existing `TENANT_LABEL_MAX` guard (`__other__` beyond it).

### 1.9 Docs

- `docs/realtime-protocol.md`: auth and limits sections, the ticket flow diagram, why the ticket is in the URL and why that is acceptable.
- ADR `0034-realtime-auth-tickets.md` (written as 0028, renumbered after the Stage 7 merge): signed stateless ticket + Redis single use vs opaque ticket in Redis vs cookie-only; failure policy.
- `docs/api-contract.md`: the ticket endpoint.

### 1.10 Tests

- Unit (`packages/realtime-ticket`): round trip; tampered payload, tampered signature, unknown `kid`, expired, future `iat` beyond skew, wrong `aud`, oversize token; rotation (old `kid` verifies, new signs); timing-safe compare used.
- Unit (gateway): limit buckets; frame validator rejects every malformed shape and every tenant field; close-code mapping.
- Integration (`tests/realtime/auth.int-spec.ts`, query-api + gateway + Redis):
  - valid ticket -> WS opens, `hello` received; same ticket a second time -> 401 `replayed`;
  - expired ticket (issued with `TICKET_TTL_S=1`, used after 2 s) -> 401;
  - ticket signed with an unknown key -> 401; bad `Origin` -> 403;
  - Redis stopped (toxiproxy or `docker stop`) -> new handshakes 503, an open connection keeps working;
  - subscribe frame with `tenant: "other"` -> `error forbidden`, and data never contains another tenant's series (two tenants publishing the same type);
  - 21st subscription -> `error limit`; 5 KB frame -> close 1009; frame flood -> close 4008;
  - 51st connection of a tenant -> 429; connection attempt flood from one IP -> 429s, other tenants unaffected;
  - revoking the API key in admin-api closes the tenant's open connection with 4010 within the invalidation lag;
  - ticket issuance above the rate -> 429 + `Retry-After`; `__probe` -> 403.

### 1.11 Frontend hand-off

Ticket call, URL shape, close codes and what the UI does with each (401/4010/4012: fetch a new ticket; 4003: show "no access"; 4008/429: back off), `hello` frame.

### 1.12 Implementation notes

What was built, and where it differs from the plan above:

- **Where things live.** Ticket: `packages/realtime-ticket/src/ticket.ts` (`signTicket`, `verifyTicket`,
  `keyHashPrefix`). Endpoint: `services/query-api/src/realtime/` (`TicketIssuer` is framework-free and unit-tested;
  the controller is the HTTP layer; `TicketIssuerHolder` owns the limiter's Redis client). Frames:
  `packages/realtime-protocol/src/frames.ts` (`parseClientFrame`, frame types incl. `CloseFrame`). Gateway:
  `auth/` (handshake, replay guard, revocation listener), `core/` (session, registry, frame handler),
  `limits/buckets.ts`, `transport/` (WS, SSE, the `Transport` interface steps 2-8 build on).
- **Check order.** The per-tenant rate and cap run *before* the Redis `SET NX` (the plan listed single use before
  them): every local refusal then costs no Redis call and does not spend the ticket. Caps count admissions in flight,
  so concurrent handshakes cannot overshoot while Redis is awaited.
- **A 503 `redis_down` may still spend the ticket.** Found by the integration test: a `SET NX` that timed out at the
  client (paused Redis) ran once Redis came back. Fail-closed is correct; the contract says "after a 503, fetch a new
  ticket" instead of promising the ticket survives.
- **Revocation listener is the gateway's own** (`auth/revocation.ts`), not `packages/config-invalidator`: that package
  would bring Postgres, the caches and the shard router into the gateway image. It reads the `kind` header and decodes
  only `api_key` events (plain `RecordSerde` on the `config.changed` schema). Readiness check `revocation` = the group
  has its partitions. Revoke -> `4010` on WS and SSE is well under a second locally.
- **Tenant disabled -> 4003:** no such event exists in Stage 6 (only key revocation). Documented in ADR 0034; the
  listener is where it goes once it exists.
- **SSE close:** a final `close` event `{type, code, reason}` (not an `error` frame): `CloseFrame` in the package.
- **Metric names:** `tenant_conn` became `tenant_connections`; extra results `draining`, `forbidden` (reserved tenant)
  and `bad_request` (SSE `subs`). Added `ep_gw_tenant_connections{tenant}` (via `TenantLabels`, `TENANT_LABEL_MAX`),
  `ep_gw_revocations_total{result}`, `ep_gw_replay_open_total`; query-api: `ep_rt_tickets_issued_total{result}`.
- **Reserved tenants** are copied into the gateway (`RESERVED_TENANTS` in `auth/handshake.ts`) because
  `packages/tenant-auth` depends on Postgres; a unit test fails if the lists differ.
- **Ticket limiter** (query-api) uses the main Redis through `SingleRedis` + `ResilientLimiter`; failure policy
  `TICKET_LIMITER_FAILURE_POLICY`, default `local` (a per-node bucket), not `closed`: a Redis outage should not stop
  dashboards from reconnecting to streams that still work. `TICKET_LIMITER=false` turns it off.
- **Tests vs plan.** Expired tickets are crafted with the stack's key ring (read from the local `.env`) instead of a
  second query-api with `TICKET_TTL_S=1`; same check, no extra process. Redis down = `docker pause ep-redis` for about
  a second. "Data never contains another tenant's series" needs the data path: it moves to step 2's tests (the frames
  half, a tenant field refused, is here).
- **Packaging.** `packages/redis` and `packages/schema` got `"files": ["dist"]` (same `pnpm deploy` packlist issue as
  step 0); the gateway image ships `schemas/` with `SCHEMAS_DIR=/app/schemas`. The integration suite passes against the
  image too (`GW_URL=http://localhost:8122`).
- **Dev key ring.** `make up` needs `REALTIME_TICKET_KEYS` in both `services/query-api/.env` and
  `services/realtime-gateway/.env` (the same value; generate with `echo "dev1:$(openssl rand -base64 32)"`). The
  `.env.example` files document every new variable.
- `GW_RESYNC_MIN_INTERVAL_MS` is documented in the protocol doc but added to the config by step 5, which uses it.

### Done when

- [x] Ticket endpoint live in query-api with rate limit and metrics.
- [x] Every handshake check and limit enforced and covered by an integration test (`tests/realtime/test/auth.int-spec.ts`, 17 tests; the per-node caps also in-process in `services/realtime-gateway/src/realtime.spec.ts`).
- [x] No code path reads a tenant from a client frame (test + grep test in `tests/realtime/src/no-client-tenant.spec.ts`).
- [x] ADR 0034 (first numbered 0028) and the protocol sections written.

---

## Step 2: S9-F1 Gateway data path, snapshot then updates, over WebSocket and SSE

**Requirement:** a realtime gateway service with WebSocket and SSE endpoints; clients subscribe to (tenant, metric, window) and receive a snapshot, then updates.

**Extends:** step 1 (sessions, parser), `@eventpulse/schema` (Avro decode of `aggregates.out-value`), `@eventpulse/rules` `combine` (the same merge as the rule engine's assembler), `@eventpulse/windowing` (window specs).

### 2.1 Source: `src/source/aggregates.ts`

- One consumer per instance on `aggregates.out`, **manual assignment of every partition** (no group membership, no offset commits; identity `gw-<GW_INSTANCE_ID>` used as `client.id`). Step 8 owns the fan-out decision and its documentation; this step just builds it so.
- Decode with the registry-aware `RecordSerde` (Avro, `aggregates.out-value`); a record that fails to decode is counted (`ep_gw_decode_errors_total`) and skipped (the gateway is a reader; the DLQ belongs to the producers).
- Skip records of reserved tenants for the tenant state (they go to the pipeline status in step 6).

### 2.2 Warm-up

- On start: for every partition, `offsetsForTimes(now - GW_WARMUP_HORIZON_MS)` (default: the longest retained span = 24 h for `1h` x 24; configurable per spec), seek, read until the high watermark captured at start.
- Readiness stays 503 until every partition reached its start high watermark (`ep_gw_warmup_seconds`, `ep_gw_warmup_records_total`). Updates are not emitted to anyone during warm-up (nobody can connect yet).
- `aggregates.out` is `compact,delete`, so the replay is bounded by distinct window keys inside the horizon; the measured warm-up time and memory go in the README.

### 2.3 State: `src/state/series-store.ts`

```
store[(tenant, spec)] -> Map<type, SeriesRing>
SeriesRing: last RETAIN windows by window_start (1m: 60, 5m_s1m: 60, 1h: 24; GW_RETAIN_<SPEC>)
Cell: { start, end, partials: Map<src_partition, {version, cnt, value_cnt, sum, min, max, is_final, watermark_ms, emitted_at}>,
        merged: {cnt, value_cnt, sum, min, max, avg}, final (all partials final), version (sum of partial versions,
        monotonic), data_ts (max emitted_at), updated_at }
```

- **Apply rule:** a record replaces the partial of its `src_partition` only if its `version` is higher (replays, duplicates and reorders are harmless). `merged` is recomputed from the partials with `combine`.
- A record whose `window_start` is older than the ring's oldest retained window is dropped (`ep_gw_records_dropped_total{reason="beyond_retention"}`); it never resurrects an evicted window.
- New windows push the oldest out (eviction is reported to subscribers as a `remove` key in the next update, so a client ring buffer stays aligned with the server's).
- Cardinality guard: `GW_MAX_TYPES_PER_TENANT` (200) per (tenant, spec); beyond it new types are dropped and counted (`ep_gw_types_dropped_total`), and snapshots carry `truncated: true`.
- Every applied change emits an internal `CellChanged { tenant, spec, type, start }` to the subscription index (2.4).
- Memory: `ep_gw_state_cells`, `ep_gw_state_tenants`, rough bytes estimate in `/debug/stats`.

### 2.4 Core: sessions, subscriptions, the subscription index (`src/core/`)

- `Subscription { id, session, channel, spec, metric, types (Set or "*"), seq }`.
- `SubscriptionIndex`: `(tenant, spec) -> Set<Subscription>`, so a `CellChanged` reaches only the subscriptions that can see it (type filter checked).
- **Snapshot** on subscribe: for every type in the filter, every retained cell of the ring, projected to the subscription's metric:
  `{"type":"snapshot","sub":"s1","seq":1,"window":"1m","metric":"count","data":[{"key":"order.created|1765447200000","t":"order.created","ws":1765447200000,"v":42,"f":true}], "truncated":false}`
- **Update**: changed cells only, same cell shape, plus `"remove":[keys]` for evicted windows.
- The value projection lives in one function `project(cell, metric)` (`avg = sum/value_cnt`, `null` when `value_cnt = 0`).
- In this step updates are delivered by an `ImmediateScheduler` (one update per change). Step 3 replaces it with the throttled scheduler; the interface (`Scheduler.markDirty(sub, key, cell)`) is final here so steps 3-5 never touch the transports.

### 2.5 Transports: the only transport-specific code (`src/transport/`)

```ts
interface Transport {
  kind: 'ws' | 'sse';
  send(frame: string): void;           // already-serialized frame
  bufferedBytes(): number;             // ws.bufferedAmount | res.writableLength
  close(code: number, reason: string): void;
  onClientFrame?(cb: (raw: Buffer) => void): void;   // ws only
}
```

- **WS** (`ws.ts`): `WebSocketServer({ noServer: true, maxPayload, perMessageDeflate: false })` (deflate is a step 9 knob). Server frames as text JSON. WS ping frames every `GW_HEARTBEAT_MS` (15 s); no pong within 2 x heartbeat -> terminate (dead peer). `hello` first: `{type:"hello", session, boot, heartbeat_ms, max_hz, limits}`.
- **SSE** (`sse.ts`): `GET /v1/realtime/sse?ticket=..&subs=<url-encoded JSON array of subscribe specs>` (SSE is one-way, so subscriptions are fixed per connection; changing them = new connection). Headers: `Content-Type: text/event-stream`, `Cache-Control: no-cache, no-transform`, `X-Accel-Buffering: no`, `Connection: keep-alive`; `res.flushHeaders()`; `retry: 3000`. Every protocol frame is one SSE event: `event: <frame.type>`, `data: <same JSON as WS>`; `id:` is filled in step 5. Comment heartbeat `: hb <server_time>` every `GW_HEARTBEAT_MS`. `req.on('close')` ends the session.
- WS and SSE build frames with the **same** functions; the transport only writes strings. That is what makes the "identical data" test meaningful.

### 2.6 Metrics

`ep_gw_records_in_total{topic}`, `ep_gw_cells_changed_total`, `ep_gw_frames_out_total{transport,type}`, `ep_gw_bytes_out_total{transport}`, `ep_gw_snapshot_cells` (histogram), `ep_gw_snapshot_seconds` (histogram), `ep_gw_consumer_lag{partition}` (high watermark - position), `ep_gw_event_loop_delay_seconds` (`perf_hooks.monitorEventLoopDelay`).

### 2.7 Docs

`docs/realtime-protocol.md`: frames `hello`, `subscribe`, `snapshot`, `update`, `unsubscribe`, `ping/pong`, the cell shape, the SSE mapping (event name = frame type), what "snapshot then updates" guarantees. Gateway README: state model, warm-up, memory per cell.

### 2.8 Tests

- Unit: apply rule (higher version wins, lower ignored, duplicate ignored, reorder-safe), merge over partials equals the sum (property test: random partition split and arrival order of the same events -> same merged cell), salted tenant partials (K buckets) merge to the same totals, ring eviction and `remove`, beyond-retention drop, type cap, `project()` for every metric (incl. `avg` with `value_cnt = 0`), subscription index filters by tenant, spec and type.
- Integration (`tests/realtime/datapath.int-spec.ts`, real Kafka): publish partials for two source partitions -> subscriber sees the merged value; snapshot after a gateway restart equals the snapshot before (warm-up); readiness 503 during warm-up.
- **Integration (PRD test plan): WS and SSE deliver identical data** for the same subscription: same snapshot `data`, same sequence of update `data` (compare normalized frames while publishing a fixed script of aggregates).
- E2E (`tests/realtime/pipeline.e2e-spec.ts`, `make up`): ingest events through ingest-api -> processor -> gateway -> a WS client sees the count rise; after quiet time, the gateway's final cells equal `GET /v1/aggregates?source=processor` for the same windows (PRD "Consistency" test).

### 2.9 Frontend hand-off

Frame shapes, cell key format, `remove` semantics, SSE event names, the snapshot-then-update contract, `hello`.

### 2.10 Implementation notes

What was built, and where it differs from the plan above:

- **Where things live.** `src/source/aggregates.ts` (reader + warm-up), `src/state/series-store.ts` (cells, apply
  rule, retention, type cap, `project()`, `cellKey()`), `src/core/subscriptions.ts` (`Subscription`,
  `SubscriptionIndex`, `Scheduler` + `ImmediateScheduler`). Frame types `SnapshotFrame`, `UpdateFrame`, `WireCell` are
  in `packages/realtime-protocol`.
- **Reader.** The low-level `KafkaConsumer` of `@confluentinc/kafka-javascript` (the KafkaJS-compatible one has no
  manual assign), the same pattern as `packages/kafka-config` `scanTopic`. librdkafka requires a `group.id`: a random
  one, never joined, nothing committed.
- **Bug found while testing: `partition.eof` arrives before the batch.** The client emits EOF events synchronously
  while it walks a consume batch, before the callback gets the batch's messages. Handling them at once marked
  partitions warm, so readiness turned true with the last batch still unapplied (seen as warm-up "complete" after 500
  of 946 records). EOF events are now queued and applied after the batch; warm-up reads all of them.
- **Scheduler interface** is `markDirty(sub, key, cell)`, `markRemoved(sub, key)`, `forget(sub)` (the plan named only
  the first; eviction and unsubscribe need the others). Evictions are sent before the change that caused them.
- **Retention is by time, not count:** a type keeps windows in `[newest - (RETAIN - 1) x slide, newest]`, so a gap in
  traffic does not keep stale windows around.
- **Warm-up horizon default** is computed: the longest `RETAIN x slide + size` of the configured specs (25 h with the
  defaults), so the replay always covers what a snapshot shows.
- **Transport interface** kept from step 1 (`send`, `bufferedBytes`, `close`, `terminate`, `heartbeat`); client
  frames reach the core through `FrameHandler`, so no `onClientFrame` was needed.
- **Metrics names:** as planned, plus `ep_gw_records_dropped_total{reason}` (`stale`, `beyond_retention`,
  `type_cap`, `unknown_window`, `reserved_tenant`), which replaces a separate `ep_gw_types_dropped_total`;
  `ep_gw_event_loop_delay_seconds{quantile}` (0.5, 0.99, 1).
- **Integration tests isolate themselves:** `datapath.int-spec.ts` creates its own topic and spawns its own gateway
  process (`tests/realtime/src/gateway-process.ts`, port 8125) reading it, so test aggregates never reach the real
  aggregates.out (ClickHouse sink, rule engine) and the restart test does not disturb `make up`'s gateway.
- **Step 1 carry-over done:** "data never contains another tenant's series" is tested in `datapath.int-spec.ts` (two
  tenants on the same type over real Kafka) and in-process.
- **E2E tenant:** in dev, ingest-api authenticates with its static `API_KEYS` (`AUTH_SOURCE=env`), so
  `pipeline.e2e-spec.ts` uses the first real tenant of that list with a unique event type per run.
- **Memory measured** (README): about 490 B per cell + 135 B per partial.
- **Packaging.** `packages/windowing` and `packages/rules` got `"files": ["dist"]`; the image includes them.
  Integration and E2E pass against the image too.

### Done when

- [x] Gateway consumes, merges and keeps bounded state; warm-up gates readiness.
- [x] Subscribe -> snapshot -> updates works on WS and SSE from one core; the identical-data test passes (in-process and against real Kafka).
- [x] Consistency with the Query API proven end to end (`tests/realtime/test/pipeline.e2e-spec.ts`: count and sum per window).

---

## Step 3: S9-F2 Throttling and per-key conflation

**Requirement:** server-side throttling and per-key conflation with a configurable maximum update rate per subscription (default 4 per second).

**Extends:** step 2 `Scheduler` interface (replaces `ImmediateScheduler`), subscription index.

### 3.1 Subscription groups

- Subscriptions with the same canonical key `(tenant, channel, spec, metric, types-sorted | "*", top, rate)` share one `Group`. A group holds the **dirty map** `Map<cellKey, Cell>` and one schedule slot. Members hold their own `seq`.
- On `CellChanged`, the cell is put in each matching group's dirty map: **latest wins per key** (a later change of the same window overwrites the earlier one before it is ever sent). Cells carry their version, and the map never replaces a higher version with a lower one.

### 3.2 Rate

- `RATE_HZ` (env `GW_RATE_HZ`, default **4**) is the server maximum. A client may ask for less with `max_hz` in `subscribe` (0.2-`RATE_HZ`); more is clamped and reported back in the `snapshot` frame as `rate_hz`.
- `GW_RATE_HZ=0` means "no throttle" (immediate per change): **dev/experiment only**, refused when `NODE_ENV=production` (U1 needs it).

### 3.3 Timing wheel (`src/core/scheduler.ts`)

- One `setInterval` at `GW_TICK_MS` (25 ms). Each group has `nextDueAt` and a random initial phase in `[0, 1000/rate)`, so 10k groups at 4 Hz spread evenly instead of all firing together.
- On its tick a group with a non-empty dirty map builds **one** update and hands it to each member (step 4 decides per member whether it is sent now or kept as pending). The dirty map is cleared.
- Tick overrun (processing > slot) is measured (`ep_gw_tick_seconds`, `ep_gw_tick_overruns_total`); groups that missed their slot run on the next one (never twice in a row to "catch up").
- A snapshot resets nothing in the group: a new member gets a snapshot from the store and then follows the group's updates.

### 3.4 Metrics (the conflation ratio, PRD)

`ep_gw_updates_in_total` (cell changes routed to groups), `ep_gw_cells_sent_total`, `ep_gw_updates_sent_total` (frames), `ep_gw_conflated_total` (overwritten before send). Recording rule `ep_gw:conflation_ratio:rate1m = rate(updates_in) / rate(cells_sent)`. Per-subscription max rate observed: `ep_gw_sub_send_interval_seconds` histogram.

### 3.5 Docs

- `realtime-protocol.md` "Throttling": rate, clamp, what conflation drops and why it is correct for a dashboard (only the current value of a window matters) and wrong for an audit log (every transition matters; the alerts channel in step 7 is therefore **not** conflated per window but per alert, which keeps the latest state of each alert, and history comes from the Query API).
- ADR `0035-throttle-rate-and-conflation.md` (written as 0029): 4 Hz default (human perception vs browser render budget vs bytes), per-key latest-wins, timing wheel vs per-subscription timers.

### 3.6 Tests

- Unit (fake timers): 1000 changes of one key in 1 s -> 4 frames, each with the latest value at its tick; changes of 3 keys between ticks -> one frame with 3 cells; a lower version arriving after a higher one never reaches a frame; `max_hz=1` -> 1 frame/s; clamp above `RATE_HZ`; phases spread (histogram of due times over 10k groups is flat within tolerance); `GW_RATE_HZ=0` delivers per change.
- Unit: group sharing: two subscriptions with the same canonical key share a group, different `types` do not.
- Integration: publish 2,000 aggregate records/s for one tenant for 10 s -> each subscriber receives <= `4 x 10 + 1` update frames, the final frame equals the store's state, conflation ratio metric > 1.

### 3.7 Frontend hand-off

`rate_hz` in the snapshot frame; the guarantee "at most `rate_hz` update frames per subscription per second, each carrying the latest state of every key changed since the previous frame".

### 3.8 Implementation notes

What was built, and where it differs from the plan above:

- **Where things live.** `src/core/scheduler.ts` (`GroupScheduler`, `Group`, `groupKey`, `effectiveRate`, `toWire`);
  `SubscriptionIndex` (`src/core/subscriptions.ts`) now keeps sessions and snapshots and hands routing to the
  scheduler. The step 2 `Scheduler` interface and `ImmediateScheduler` are gone: rate 0 is a group mode
  ("flush on every change"), so both paths share one code path.
- **Routing moved into the scheduler:** `(tenant, spec) -> groups`, not subscriptions, so a change is written once
  per group however many members it has. The canonical key has no `top` yet (step 7 adds it).
- **Only dirty groups are scheduled.** Instead of every group having a `nextDueAt` checked on every tick, a group
  enters the wheel (`Map<tickNumber, Set<Group>>`) when it becomes dirty, at the first slot of its phase grid not
  before now and after its last slot. Idle groups cost nothing per tick.
- **Removes and data share a frame.** Step 2 sent an eviction as its own update before the new window; now both go in
  one frame (`remove` and `data`), and a key that comes back before the frame is only in `data`.
- **max_hz below 0.2** is clamped up rather than refused (the snapshot says what was granted). `GW_RATE_HZ` between
  0 and 0.2 is a config error.
- **Extra metric:** `ep_gw_sub_groups` (gauge, set on scrape).
- **Bug found in the step 2 source:** `consume(500)` waited up to 1 s to fill its batch, so live records came in
  bursts and a 4 Hz subscriber got 23 to 39 frames in 10 s instead of 40. Fixed with
  `setDefaultIsTimeoutOnlyForFirstMessage(true)` and a 250 ms consume timeout. The throttle test now also has a lower
  bound (>= 3 x seconds frames) so this cannot come back silently.
- **Tests changed with the semantics:** the step 2 WS = SSE tests (in-process and real Kafka) now space their records
  by one period and compare whatever frames came, instead of expecting one frame per record.
- **Measured** (integration, dev stack): 2,000 records/s for 10 s: 40 frames per 4 Hz subscriber, 11 at 1 Hz,
  conflation ratio 6.6; tick time about 4 µs on average, no overruns.
- **Not related to this step:** twice during step 2 and 3 testing a service started by `make up` (the processor, then
  sink-clickhouse) exited without any log line or kernel OOM entry; restarting it fixed the run. Not yet explained.

### Done when

- [x] Throttled, conflating scheduler replaces the immediate one; default 4/s, configurable, clamped.
- [x] Bounded frame rate proven at a high input rate; conflation ratio exported (`ep_gw:conflation_ratio:rate1m`, promtool-tested).
- [x] ADR 0035 (first numbered 0029) written.

---

## Step 4: S9-F3 Backpressure and slow-client policy

**Requirement:** per-connection backpressure policy: conflate, stop sending when the buffer is above a limit, disconnect persistently slow clients with a reason.

**Extends:** step 3 (group tick hands frames to members), step 2 transports.

### 4.1 Per-member state machine

```
SENDING --buffered > HIGH--> PAUSED --buffered < LOW--> SENDING (flush pending as ONE update)
PAUSED  --paused > SLOW_GRACE_MS--> CLOSING_SLOW (error slow, close 4009, terminate after 2 s)
any     --buffered > HARD--> TERMINATED (no close handshake: the buffer is already full)
```

- While `PAUSED`, the group's updates are merged into the member's **pending map** (latest per key, the same conflation rule). Its size is bounded by the subscription's key space (types x retained windows), never by time: a client paused for an hour costs the same as one paused for a second.
- If the pending map would exceed `GW_PENDING_MAX_CELLS` (for example after an eviction storm), it is dropped and the member gets a `resync` on resume (step 5 defines it; here it is a fresh snapshot).
- The check uses the transport's `bufferedBytes()` **per connection** (all subscriptions of a connection share the socket): `GW_BUFFER_HIGH` 1 MB, `GW_BUFFER_LOW` 256 KB, `GW_BUFFER_HARD` 4 MB, `GW_SLOW_GRACE_MS` 10 s.
- **SSE:** `res.write()` returning `false` sets `PAUSED` immediately; the `'drain'` event resumes; the same grace and hard cap (`res.writableLength`).
- `GW_BACKPRESSURE=off` (dev/experiment only, refused in production): always send, never pause or close. U2 needs it.

### 4.2 Node-wide guard

- Total buffered bytes over all connections (`sum bufferedBytes`) above `GW_TOTAL_BUFFER_MAX` (256 MB, or a fraction of the container memory limit) -> close the slowest connections first (largest buffer) with `4009 slow` until under the limit. Prevents many medium-slow clients from taking the node down.
- Snapshots are sent only if the connection is `SENDING`; a subscribe on a paused connection is answered after it resumes.

### 4.3 Isolation

- Sending never awaits a client: the tick loop only calls `send()` (non-blocking) or updates the pending map, so one stalled client cannot delay another.
- Measure it: `ep_gw_send_delay_seconds` = time from a group's tick to the member's `send()`; healthy members must stay flat while a slow one exists.

### 4.4 Metrics and alerts

`ep_gw_conn_buffered_bytes` (histogram, sampled each tick), `ep_gw_total_buffered_bytes`, `ep_gw_paused_connections`, `ep_gw_slow_disconnects_total{transport,reason=grace|hard|node_guard}`, `ep_gw_pending_cells`, `ep_gw_pending_overflow_total`. Alerts in `stage-9.yml`: `GatewaySlowDisconnectsHigh` (rate > 1/s for 5 m), `GatewayBufferedBytesHigh` (> 50% of `GW_TOTAL_BUFFER_MAX` for 2 m), with `promtool` rule tests.

### 4.5 Docs

`realtime-protocol.md` "Backpressure": the state machine, numbers, what the client sees (`error slow` then close `4009`: reconnect with backoff, no faster). Runbook `docs/runbooks/realtime-gateway.md`: "slow disconnects rising", "gateway memory rising".

### 4.6 Tests

- Unit: the state machine with a fake transport (buffer above HIGH -> pending accumulates, latest wins; below LOW -> exactly one flush frame with the merged pending; grace exceeded -> close 4009 with `error slow`; above HARD -> terminate; hysteresis: oscillating between LOW and HIGH does not flap).
- Unit: pending overflow -> resync on resume; node guard closes the largest buffers first.
- Integration (`tests/realtime/backpressure.int-spec.ts`):
  - **a client that does not read**: raw TCP socket does the WS handshake and then `socket.pause()`; with a high input rate its `bufferedAmount` climbs to HIGH, stays bounded, and it is closed with 4009 after the grace; gateway RSS stays within a bound (measured before/after);
  - the same with `GW_BACKPRESSURE=off`: the buffer grows without bound (asserted to exceed HARD) -> proves the policy is what bounds it;
  - **other clients unaffected**: 50 healthy clients on the same tenant keep receiving 4 Hz updates with `send_delay` p99 under 50 ms while the stalled one exists;
  - SSE stalled reader (paused fetch stream) -> same policy;
  - a slow but alive client (reads at a trickle) recovers: receives one merged update after resuming, values equal the store.

### 4.7 Frontend hand-off

Close `4009` / `error slow` meaning; the client must not reconnect faster than its backoff after a slow close.

### 4.8 Implementation notes

What was built, and where it differs from the plan above:

- **Where things live.** `src/core/backpressure.ts` (`Backpressure`: `admit`, `queue`, `check`, `guard`);
  `SubscriptionIndex.sendUpdate` asks `admit()` before every update and `resume()` flushes pending maps; the gateway's
  `slowClose()` sends `error slow`, closes 4009 and terminates 2 s later (or terminates at once for `hard`).
- **State per connection, pending per subscription.** `Session.paused/pausedAt`; `Subscription.pending`
  (`Map<key, WireCell>`), `pendingRemove`, `needsSnapshot`. Removes and data merge like the group's dirty map.
- **SSE uses the same thresholds as WS** (`res.writableLength`), not "pause when `write()` returns false": that
  happens at Node's 16 KB `highWaterMark`, so a single large snapshot would pause a healthy SSE client. Resume is by
  the periodic check (every 25 ms), not the `'drain'` event; the effect is the same within one check.
- **Timers:** one 25 ms check over paused connections only (resume, grace, hard), and the node guard plus metric
  sampling every 10th check (250 ms). With the policy off the sampling still runs, so U2 sees the growth.
- **`ep_gw_send_delay_seconds`** is measured from the start of the scheduler tick (or of the flush when unthrottled)
  to each member's `send()`. **Extra metric:** `ep_gw_pauses_total`.
- **Test thresholds:** the integration suite runs its gateway with HIGH 256 KB, LOW 64 KB, grace 3 s to stay quick;
  the logic is the same at the defaults. A paused socket fills the kernel buffers first (several hundred KB on
  localhost) before `bufferedAmount` grows, so the "slow but alive" test waits for the gateway to report the pause
  instead of pausing for a fixed time.
- **Measured** (dev stack): stalled WS paused with at most ~300 KB queued, closed after the grace, RSS +6 MB; policy
  off: 8.7 MB queued after 4 s and growing; 50 healthy clients exactly 10 frames in 2.5 s and send delay p99 <= 5 ms
  while one client was paused; stalled SSE closed after the grace too.
- **Still unexplained (not this step):** sink-clickhouse exited silently once more during the integration run (no log
  line, no kernel or systemd-oomd OOM kill, no crash report). Third such exit across steps 2-4; each time after suites
  that create and delete Kafka topics.

### Done when

- [x] Pause, conflate-while-paused, slow disconnect with reason, hard cap and node guard implemented on WS and SSE.
- [x] Stalled-client and isolation tests pass; "policy off" test shows the unbounded growth.
- [x] Alerts with rule tests; runbook written.

---

## Step 5: S9-F4 Sequence numbers, resume and resync

**Requirement:** sequence numbers, resume after reconnect, and a resync (fresh snapshot) when a gap is detected.

**Extends:** steps 2-4 (frames, groups, pending), step 1 key ring (session cookie).

### 5.1 Sequence numbers

- Per subscription, `seq` starts at 1 with the snapshot and increases by exactly 1 per frame the subscription receives (`snapshot`, `update`, `resync`, `alerts` frames alike). Every server frame for a subscription carries `sub` and `seq`.
- Client rule (documented): accept `seq = last + 1`; `seq <= last` is a duplicate (ignore); `seq > last + 1` is a gap -> send `{"type":"resync","sub":"s1"}` and show the series as "resyncing" until the new snapshot arrives.

### 5.2 Resync

- **Client-requested:** `resync {sub}` -> a fresh `snapshot` with the next `seq` and `"reason":"client"`. Rate-limited per subscription (`GW_RESYNC_MIN_INTERVAL_MS`, 2 s) -> `error resync_limited`.
- **Server-initiated:** the server sends `{"type":"resync","sub","seq","reason"}` immediately followed by a snapshot when it cannot guarantee that the client's state is a correct base: pending overflow (step 4), type cap changes, a warm-up after a Kafka reassignment, a resume that cannot be honored. Counted `ep_gw_resyncs_total{reason}`.

### 5.3 Resume after reconnect (WS)

- `hello` carries `session` (random 128-bit) and `boot` (instance boot id).
- On disconnect, the session's subscriptions are kept **detached** for `GW_RESUME_TTL_MS` (30 s) with a ring of the last `GW_RESUME_FRAMES` (64) serialized frames per subscription; while detached, new group updates are merged into the pending map (the step 4 mechanism) instead of being buffered as frames.
- The reconnecting client (new ticket, any instance) sends `{"type":"subscribe", ..., "resume":{"session":"...","boot":"...","seq":N}}` per subscription.
  - same `boot`, session held, **session tenant == new ticket tenant** (a stolen session id never crosses tenants), and `N` within the ring or equal to the last sent: replay frames `> N`, then one update with the pending map -> `{"type":"resumed","sub","from":N}` first. No snapshot.
  - otherwise: `snapshot` with `"resumed":false` and reason (`other_instance | expired | gap_too_old | tenant_mismatch`).
- Memory bound: total detached bytes `GW_RESUME_MAX_BYTES` (64 MB); above it the oldest detached sessions are dropped (their clients get a snapshot).

### 5.4 Resume for SSE (`Last-Event-ID`)

- First SSE request: `?ticket=` + `subs`. The response sets cookie `ep_rt` = signed `{aud:"realtime-session", tid, kh, session, exp: now + 15 min}` (HttpOnly, `Secure` when `GW_COOKIE_SECURE=1`, `SameSite=Strict`, `Path=/v1/realtime`).
- Every SSE event has `id: <boot>.<session>.<seq1>,<seq2>,...` (the seq vector in `subs` order), so `Last-Event-ID` describes every subscription of the connection.
- `EventSource` auto-reconnect sends the same URL (with the used ticket) + the cookie + `Last-Event-ID`. The gateway then **ignores the used ticket when a valid `ep_rt` cookie for the same session is present**, authenticates by the cookie, and resumes from `Last-Event-ID` with the 5.3 rules. No cookie or expired cookie -> 401 (the client then gets a new ticket and opens a new `EventSource`, with `last_event_id` in the query string as the fallback).
- The cookie is re-issued (sliding) on each successful SSE connect, never beyond `GW_MAX_SESSION_AGE_MS` from the original ticket.

### 5.5 Docs

`realtime-protocol.md` "Sequencing, resume and resync", with sequence diagrams for: normal, gap -> resync, reconnect same instance (resume), reconnect other instance (snapshot), SSE auto-reconnect with cookie.

### 5.6 Tests

- Unit: seq increments by one per frame type; client-gap detector (shared code in `packages/realtime-protocol`, so the dashboard uses the tested one); resume decision table (every branch, including tenant mismatch); detached pending merges; resume byte cap eviction.
- Integration (`tests/realtime/test/resume.int-spec.ts`):
  - WS drop and reconnect within 30 s to the **same** instance -> `resumed`, no snapshot, no missing or duplicated update; final client state equals the store;
  - reconnect after the TTL -> snapshot `resumed:false, reason:"expired"`;
  - reconnect with another tenant's ticket and the first session id -> snapshot `tenant_mismatch`, no data of the first tenant;
  - a test proxy (in-process TCP proxy in `tests/realtime/src/drop-proxy.ts`) drops one frame -> the client helper detects the gap, sends `resync`, gets a snapshot, ends equal to the store; resync flood -> `resync_limited`;
  - **SSE**: kill the TCP connection; the SSE client helper (behaving like `EventSource`: same URL + cookie + `Last-Event-ID`) reconnects and resumes; without the cookie -> 401; with `last_event_id` query fallback and a new ticket -> resume.
- Property test: random interleavings of drops, delays and reconnects through the drop proxy (fixed seed corpus + random) -> the client's final state always equals the store after quiet time; the client never applies an update on a wrong base.

### 5.7 Frontend hand-off

The gap detector function from `packages/realtime-protocol`, resume fields to send, `resumed`/`resync` handling, the SSE cookie requirement (same origin through the edge or the Vite proxy).

### 5.8 Implementation notes

- **Serialize once:** every subscription frame (snapshot, update, resync) is stringified once in `SubscriptionIndex.emit`, sent with `Session.sendText`, and the same text kept in the subscription's ring (`GW_RESUME_FRAMES`, and `GW_RESUME_RING_BYTES` per subscription), so a replay is byte for byte what was first sent.
- **Detach keeps the group membership:** a detached subscription stays in its scheduler group; `sendUpdate` merges into its pending map (`mergePending`, shared with backpressure, which moved from `Backpressure.queue` to the index). A resume moves the same `Subscription` object to the new session; no re-subscribe, no new snapshot work.
- **Decision order** (§6.3 of the protocol doc): boot, session held (`ResumeStore.get` evicts on TTL lazily, plus a sweep every min(1 s, TTL)), tenant (before anything about the subscription is revealed), spec, overflow, seq in ring (`ring` contains `seq + 1`, or `seq` equals the last sent). A tenant mismatch leaves the detached session for its owner.
- **Not detached** after 4010 / 4001 / 4008 / 4400 or while draining. A server close for 4009 slow or 4012 reauth does detach: the client resumes right away with a new ticket.
- **Server resync** is only `overflow` for now; the other reasons named in 5.2 (type-cap change, warm-up after a reassignment) have no trigger in the code yet and are left for when those paths exist.
- **SSE cookie:** signed with the ticket key ring (`signTicket`, aud `realtime-session`, jti = session id, iat = the first ticket's connect time so the max session age carries over). With a valid cookie the handshake skips ticket verification and the single-use claim (the cookie exists only because a ticket passed both), but every other check (origin, rates, tenant caps) still runs. `Last-Event-ID` is used only when its session equals the cookie's; with a new ticket and `last_event_id` in the query, the index's tenant check guards it.
- **`SeqTracker.onResumed(from)`:** a gap that was open when the connection dropped is closed by the replay when `from` is the client's own last seq, so the client leaves the resyncing state without a resync.
- **Client retry for `resync_limited`:** the test client asks again after the interval while the gap is still open; the dashboard should do the same (frontend hand-off).
- **Measured:** the seeded property run (8 rounds under load, 3 resets and 5 lost frames, 4 resyncs, 6 resumed subscriptions) converged to the state; no gap or duplicate was applied in the plain resume test.

### Done when

- [x] Sequence numbers on every subscription frame; client gap detector shared.
- [x] Resume (WS and SSE) and resync (client and server initiated) implemented with bounded memory.
- [x] Drop-proxy and property tests pass.

---

## Step 6: S9-F8 Data age, connection status and stale-data signals (server side)

**Requirement:** a visible data-age indicator and connection status; the UI marks data as stale when updates stop, instead of showing a flat line. The server owns everything the UI needs to tell "live", "no new data", "pipeline stalled" and "gateway offline" apart.

**Extends:** step 2 source (reserved-tenant records), heartbeats (step 2), query-api freshness prober (S4-F8, reused).

### 6.1 Pipeline status (`src/state/pipeline-status.ts`)

- From `__probe` aggregates (the prober posts a marker every `PROBE_INTERVAL_MS`): `last_probe_emitted_at`, `watermark_ms` (min over partitions of the newest stamped watermark), `last_record_at` (any tenant).
- From the consumer: `consumer_lag` (sum over partitions) and whether the gateway is caught up.
- Status: `live` (a probe aggregate within `GW_PIPELINE_STALE_MS`, default 15 s, and lag < threshold) | `stalled` (no probe aggregate for longer: processor or Kafka stopped) | `lagging` (gateway itself behind) | `unknown` (no probe seen since start, e.g. prober disabled).
- **Dev note:** the query-api prober must run for this to work (`PROBE_INTERVAL_MS` > 0 in `make up`); if it is off, status is `unknown`, never `live`.

### 6.2 Frames

- `status` frame (connection-level, no `sub`), sent on connect, on every change of `pipeline`, and every `GW_STATUS_INTERVAL_MS` (5 s): `{"type":"status","server_time":ms,"pipeline":"live","watermark_ms":...,"last_probe_at":...,"gateway":{"instance","draining":false},"freshness":{"p50_s":...,"p99_s":...}}`. Freshness p50/p99 are fetched by the gateway from query-api `GET /v1/freshness` every 10 s (service key `GW_QUERY_API_KEY`, a dedicated internal tenant key) and cached; on failure the field is `null`, never a stale number presented as current.
- Every `snapshot`/`update` cell carries `dts` (data timestamp = the cell's `max emitted_at` from the processor) so the client computes **data age = server_time-corrected now - dts**; every frame carries `ts` (gateway send time) for clock-offset estimation.
- Heartbeats (both transports, step 2) keep running when there is no data, so "connected, no new data" is distinguishable from "connection dead". The client rule (documented): no frame of any kind for `2 x heartbeat_ms` -> offline.
- Each subscription gets `{"type":"idle","sub","since":ms}` once when no cell of it changed for `GW_SUB_IDLE_MS` (30 s) while the pipeline is `live` (meaning: the tenant really has no new events, not a failure), cleared by the next update.

### 6.3 `GET /v1/realtime/status`

On the gateway (no auth, no tenant data): `{instance, boot, ready, draining, pipeline, watermark_ms, connections, warmup_done_at}`. Used by the edge health checks (step 8), the demo script and the e2e tests.

### 6.4 Metrics and alerts

`ep_gw_pipeline_status{status}` (gauge 0/1), `ep_gw_data_age_seconds` (now - newest `emitted_at` of any tenant record), `ep_gw_probe_age_seconds`. Alert `GatewayPipelineStalled` (status stalled for 1 m) with a rule test.

### 6.5 Docs

`realtime-protocol.md` "Status and data age": the four states, how the client must derive "stale" (data age > the 5 s freshness SLO x 2 or pipeline `stalled`) and "offline", with a table of what the UI shows for each combination (input for the dashboard plan).

### 6.6 Tests

- Unit: status transitions with a fake clock (probe stops -> `stalled` after 15 s; resumes -> `live`; lag -> `lagging`; no probe ever -> `unknown`); `idle` emitted once and cleared.
- Integration: stop the processor (`make` target / kill) with a WS client connected -> within `GW_PIPELINE_STALE_MS + 5 s` the client receives `status pipeline:"stalled"`; heartbeats continue; restart the processor -> `live` again and updates resume. Same over SSE.
- Integration: query-api down -> `freshness: null` in `status`, gateway still `live` if the pipeline is.
- E2E: stop the gateway -> the client helper sees no frame for 2 x heartbeat (offline rule); start it -> reconnect, `status live`.

### 6.7 Frontend hand-off

`status`, `idle`, `dts`, `ts`, the stale/offline rules and the UI state table.

### 6.8 Implementation notes

- **Probe time:** `last_probe_at` is the probe aggregate's `emitted_at` (processor clock), not when the gateway read it, so a gateway that is behind does not look live; probes replayed at warm-up are old and give `stalled` until a new one arrives, `unknown` only when none is in the warm-up horizon.
- **`lagging` wins** over the probe check: warm-up not done, or own lag >= `GW_PIPELINE_LAG_MAX` (1000). Lag is the sum the source already measured every 5 s (`ep_gw_consumer_lag`); a unit-test gateway without a source is never lagging.
- **Watermark over active partitions only** (a record emitted in the last 5 min). Found on the dev stack: the plain min over partitions was 5.5 days old, held back by events.raw partitions without events (a watermark only moves with events).
- **Freshness:** `GW_QUERY_API_KEY` is any key query-api accepts; dev uses the `__probe` key (copied into the local gateway `.env`, never printed). The processor path's p50 / p99 (the path behind aggregates.out). A failed fetch nulls it at once; a value older than 3 polls is null.
- **One timer** (1 s) for status broadcasts, idle checks and the pipeline gauges (`src/core/status.ts`). Status is serialized once per broadcast and sent even to paused connections (about 300 bytes per 5 s). Shutdown sends one last status with `draining: true` before the closes.
- **`idle`** is a control frame without seq (like `resumed`), for attached subscriptions with nothing pending; `since` = the last data frame's time. Not sent unless the pipeline is `live`.
- **`ts`** on snapshot / update / resync (a frame replayed on resume keeps its first `ts`); `hello` and `pong` already had `server_time`. `dts` is the cell's existing `dataTs` (newest partial `emitted_at`).
- **Client rules in the package** (`uiState`, `dataAgeS`, `ClockOffset`, `packages/realtime-protocol/src/status.ts`), tested, so the dashboard uses the same table as the docs.
- **Stopping the processor in tests:** SIGSTOP / SIGCONT on the process `make up` started (`tests/realtime/src/pipeline-control.ts`, always resumed in `afterAll` and on exit): nothing lost, no state rebuilt. The gateway-offline e2e freezes a gateway of its own the same way (no close frame, like a dead host), then replaces it.
- **Also changed:** the step 4 isolation test now waits for `ep_gw_paused_connections = 1` instead of a fixed 1.5 s (it failed twice in full runs: the loopback buffers took longer to fill), then measures a 2 s window inside the 3 s grace.
- **Measured:** stalled 7.5 s after the freeze with a 10 s threshold (the last probe was 2.5 s old), live again 1 s after resume; offline called 4.05 s after the last frame with a 2 s heartbeat.

### Done when

- [x] Pipeline status derived from probe aggregates; `status`/`idle` frames, `dts`/`ts` on data.
- [x] Stopped processor shows `stalled` over WS and SSE; recovery shows `live` without reconnecting.
- [x] `/v1/realtime/status` live; alert with rule test.

---

## Step 7: S9-F7 Server support for the Overview, Alerts and Explore views

**Requirement:** a React dashboard with three views: Overview (live throughput by event type, top types, freshness), Alerts (active and recent from the rule engine), and Explore (historical queries with a time range picker over the Query API). This step builds **every server API the three views need**; the views themselves are the dashboard plan.

**Extends:** rule engine store (S5-F7), shard outboxes (S6-F5), query-api (shard router, tenant auth), gateway channels (steps 2-6).

### 7.1 Overview: live throughput and top types

- `types: "*"` with `top: N` (1-20) on an `aggregates` subscription: the group keeps the full type set but sends only the top N types by the metric of the **latest complete-or-current window**, plus a synthetic `__other__` series (sum of the rest, for `count`/`sum` only), and `"top_changed":true` with the new ordered list when the membership changes. Bounded payload whatever the tenant's type count.
- Total throughput series: a synthetic `__total__` type per window (sum over all types), maintained in the store at merge time (the dashboard's main "events per minute" chart).
- Freshness for the Overview comes from step 6 (`status.freshness`, `status.pipeline`).

### 7.2 Alerts to the gateway: `alerts.changed`

- Schema `schemas/alerts/v1.avsc` (`alerts.changed-value`, `FULL_TRANSITIVE`): `tenant_id, rule_id, rule_name, alert_id, seq, transition (PENDING|FIRING|RESOLVED|OK), state, window_start, window_end, value, threshold, reason, severity (from the rule if present), occurred_at`. Registered with `make schemas`.
- Topic `alerts.changed`, created by `kafka-init`: 6 partitions, RF 3, `min.insync.replicas=2`, `cleanup.policy=compact`, key `tenant|rule_id`. A deleted rule produces a tombstone (admin-api rule delete writes it through its outbox).
- **Rule engine:** in `AlertStore.persist`, for every **newly inserted** transition (`inserted`), `enqueue(c, { topic: 'alerts.changed', key: tenant|rule_id, ... })` in the same transaction as `alert_transitions` and `alerts` (shard outbox, relayed by the per-shard relay). A replayed transition (no row inserted) writes nothing, so the topic has exactly one record per committed transition. No new crash point: the existing `rule-engine:after-tx-before-commit` covers it; its crash-matrix scenario is extended to assert "no alerts.changed record without its transition row and vice versa".
- **Gateway:** a second source (`src/source/alerts.ts`) reads `alerts.changed` from the beginning (compacted: that is the current state of every alert) into `AlertStore { tenant -> Map<rule_id, AlertState> }` during warm-up.
- `channel: "alerts"` subscription: snapshot = the tenant's alerts in `PENDING|FIRING` plus those `RESOLVED` within `GW_ALERT_RECENT_MS` (1 h); updates on each transition, conflated **per alert** (latest state of each rule; no per-window conflation), same seq/resume/backpressure machinery.

### 7.3 Query API additions (all tenant-scoped through `ApiKeyGuard`)

| Endpoint | What | Source |
| --- | --- | --- |
| `GET /v1/alerts?state=` | current alert state of every rule of the tenant, with `counts` | the rule engine's Redis mirror, Postgres (through the shard router) when it misses; same logic as admin-api `alerts`, extracted into a shared module rather than copied |
| `GET /v1/alerts/history?rule_id=&from=&to=&limit=&cursor=` | transitions, newest first, cursor-paginated (max 500) | `alert_transitions` on the tenant's shard (partitioned by time, S6-F1: the range is required and bounded to 30 days) |
| `GET /v1/rules` | id, name, enabled, metric, window, threshold (read-only, for labels) | tenant shard |
| `GET /v1/types?from=&to=&window=` | distinct event types with counts in the range (for pickers) | ClickHouse, same range rules as `/v1/aggregates` |
| `POST /v1/realtime/ticket` | step 1 | - |

- **Explore** uses the existing `GET /v1/aggregates` and `GET /v1/aggregates/top-types`. Add `max_points` guard: a request whose `(to - from) / slide x types` exceeds `QUERY_MAX_POINTS` (20,000) is a 400 with `suggested_window` (so the time range picker can switch to a coarser window instead of the browser receiving a huge array).
- **CORS** on query-api: `CORS_ORIGINS` (default `http://localhost:5173,http://localhost:8080`), methods `GET, POST`, headers `authorization, content-type, x-request-id`, `max-age 600`; preflight cached. Through the edge (step 8) everything is same-origin and CORS is unused, but the dev server path needs it.
- Responses for these endpoints follow the existing `meta` convention.

### 7.4 Docs

`docs/api-contract.md` (new endpoints, `alerts.changed`), `docs/rule-engine.md` (the new outbox record), `realtime-protocol.md` (`alerts` channel, `top`, `__total__`, `__other__`).

### 7.5 Tests

- Unit: top-N selection and `__other__` sum; `top_changed`; `__total__` equals the sum of types (property test); alert store apply (seq ordering, tombstone removes).
- Rule engine: unit test that `persist` enqueues exactly one `alerts.changed` row per inserted transition and none for a replay; crash-matrix scenario extended (step 7.2).
- Integration (`tests/realtime/alerts.int-spec.ts`): create a rule through admin-api, push events over the threshold -> the WS `alerts` subscriber sees `PENDING` then `FIRING`, then `RESOLVED` when traffic stops; a gateway restart -> snapshot still lists the firing alert (replay of the compacted topic); `GET /v1/alerts` and `/v1/alerts/history` agree with what the channel showed; tenant B never sees tenant A's alerts on either path.
- Integration (query-api): `/v1/types`, `/v1/rules`, `max_points` 400 with `suggested_window`, CORS preflight from an allowed and a disallowed origin.
- `tests/correctness` storage inventory updated if a table/topic list is asserted there.

### 7.6 Frontend hand-off

Overview: `aggregates` subscription with `types:"*", top:8` on `1m` + `__total__`; Alerts: `alerts` channel + `/v1/alerts/history`; Explore: `/v1/aggregates`, `/v1/aggregates/top-types`, `/v1/types`, `max_points` handling; endpoint list with example responses.

### 7.7 Implementation notes

- **Record shape:** `transition` is the evaluator's (`PENDING | PENDING_CANCELLED | FIRING | RESOLVED`), `state` the state after it (PENDING_CANCELLED leaves `OK`); `rule_version` added. `reason` is the change reason (`rule_disabled`, `rule_changed`), `null` for a window.
- **Tombstones from two places:** admin-api's delete transaction writes one, and the rule engine writes one more after the deleted rule's final `rule_disabled` RESOLVED (it sees the delete later, through config.changed), so the RESOLVED never outlives the delete in the compacted topic. The shard outbox's `payload` became nullable (shard migration `0008_outbox_tombstones`); the relay publishes NULL as a tombstone.
- **Crash matrix:** the `rule-engine` scenario's lane writes its alerts.changed rows to a lane topic (`<actions topic>.alerts`, `RULE_ALERTS_TOPIC`, not relayed) and asserts after each restart that the outbox rows equal the `alert_transitions` rows (key `rule_id|alert_id|seq|transition`).
- **`__total__`** is kept per tenant and window spec in `SeriesStore` (`updateTotal` after each type cell change, emitted as a cell change of type `__total__`), not counted against `GW_MAX_TYPES_PER_TENANT`. A record whose type is `__total__` / `__other__` is dropped (`reserved_type`).
- **Top-N ranking:** by the newest **final** `__total__` window (the newest window when none is final yet), so a half-filled current minute does not reshuffle the list every flush; ties by name; a missing cell is 0 for additive metrics, last otherwise. `__other__` for `count`, `value_count`, `sum` only. The membership is recomputed per flush (`core/top.ts`); a membership change sends the entering types' cells and the leaving types' keys in `remove`.
- **Alerts in the gateway:** `AlertsSource` reads `alerts.changed` from the low watermark of each partition on every start (manual assignment, no group), `AlertStore` holds the latest alert per rule (ignores a lower seq of the same episode or an older episode). Groups of the alerts channel are per tenant; conflation per rule id.
- **Shared reads:** `packages/alert-reads` holds the alert/rule reads (`listAlerts`, `alertHistory`, `listRules`), used by admin-api and query-api through structural interfaces (no Nest dependency). query-api reads the main Redis mirror (lazy connection `alert-mirror`) and the tenant's shard through `TENANT_CACHES.tenantDb`.
- **History cursor:** signed (the existing cursor key) and bound to `from`, `to` and `rule_id`; keyset on `(window_start, rule_id, alert_id, seq)` descending, fetched `limit + 1`.
- **`max_points`:** windows (aligned) × max(1, types); `suggested_window` = the finest coarser spec in which the points fit AND the range is allowed, else `null`. `5m_s1m` has a 1-minute slide, so it is never suggested over `1m`.
- **Integration tests:** rules need an endpoint, and the stack's admin-api accepts public https destinations only, so `alerts.int-spec` registers the endpoints through an admin-api process of its own with the dev SSRF settings (webhook-sim on :8090) and stops it. The windows are written straight to `aggregates.out` (final, a few minutes old), so the stack's rule engine closes them at once.

### Done when

- [x] `alerts.changed` written transactionally by the rule engine and consumed by the gateway; `alerts` channel works with snapshot, updates, resume.
- [x] Top-N, `__total__`, `__other__` on the Overview subscription.
- [x] Query API alerts, history, rules, types endpoints, `max_points`, CORS; tests green.

---

## Step 8: S9-F6 Two gateway instances behind the load balancer, fan-out choice

**Requirement:** at least two gateway instances behind the load balancer, with a documented fan-out choice (own consumer group per instance, or Redis pub/sub).

**Extends:** step 2 source (already one reader per instance), step 6 status endpoint, cloud-readiness rule 5 (drain).

### 8.1 Second instance

- `scripts/up.sh`: `realtime-gateway` instances `gw-1` (`:8120`) and `gw-2` (`:8121`), each with `GW_INSTANCE_ID`, own log file, own metrics target. `GW_INSTANCES=1..4` knob for later scaling runs.
- Each instance reads all partitions of `aggregates.out` and `alerts.changed` independently (the fan-out choice); nothing is shared between instances except Redis (ticket single-use) and Kafka.

### 8.2 Envoy edge (`infra/compose/docker-compose.edge.yml`, `infra/compose/envoy/edge.yaml`)

- `ep-edge` (envoyproxy/envoy, pinned version) on `:8080`, admin `:9901` (bound to 127.0.0.1). Routes:
  - `/v1/realtime/` -> cluster `realtime_gateway` (both instances, `host.docker.internal:8120/8121`), `upgrade_configs: [{upgrade_type: websocket}]`, route `timeout: 0s` (streams), `idle_timeout: 120s` (> 2 x heartbeat 15 s, so heartbeats keep connections open; a test proves a shorter one cuts idle connections when heartbeats are disabled);
  - `/v1/` -> cluster `query_api` (`:8050`);
  - `/` -> cluster `dashboard` (Vite dev server `:5173` in dev; static build later).
- SSE through Envoy: no response buffering (Envoy streams by default; checked by a test that measures first-event latency through the edge), `stream_idle_timeout` above heartbeat.
- Load balancing `LEAST_REQUEST` for the gateway cluster (long-lived connections: round robin of *new* connections concentrates load after restarts); active health check `GET /readyz` every 2 s, unhealthy after 2 failures; outlier detection on 5xx.
- Circuit breakers: `max_connections` per gateway cluster sized to `2 x GW_MAX_CONNECTIONS`; per-connection buffer limit 1 MB (`per_connection_buffer_limit_bytes`).
- `x-forwarded-for` trusted from the edge only (`GW_TRUSTED_PROXIES`) so the per-IP limit of step 1 sees the real client IP.
- Prometheus scrapes Envoy (`/stats/prometheus`): active upstream connections per gateway, upgrade failures.
- Makefile: `edge-up`, `edge-down`, `edge-config-check` (`envoy --mode validate`).

### 8.3 Graceful drain and reconnect hints

- On SIGTERM: `/readyz` 503 (Envoy stops sending new connections within one health-check interval), wait `GW_DRAIN_GRACE_MS` (3 s), then send `{"type":"goaway","reconnect_after_ms": random(0, GW_DRAIN_MS)}` to every connection and close each with `1012` **spread over `GW_DRAIN_MS` (10 s)** in random order, so the remaining instance sees a ramp, not a wall. SSE: `event: goaway` then end.
- Clients must reconnect with backoff + jitter (dashboard plan), and the `reconnect_after_ms` is a floor.
- Metrics: `ep_gw_drain_closed_total`, `ep_gw_reconnects_total` (a handshake with `resume` or `Last-Event-ID` counts as a reconnect).

### 8.4 Fan-out cost measured

- Report in `docs/realtime-protocol.md` "Fan-out" (and the ADR): per instance, Kafka bytes in (`ep_gw_records_in_total` x size), state memory, warm-up time; with 1, 2 and 4 instances: total broker egress grows linearly, per-instance memory is the full state. When this stops being acceptable (many instances, large state) -> partition tenants across gateway pools or Redis pub/sub/streams per tenant (the alternative, with its own costs: an extra hop, at-most-once pub/sub, a hot Redis).

### 8.5 Docs

- ADR `0036-gateway-fan-out.md`: own reader per instance vs Redis pub/sub vs tenant-sharded gateways; decision, costs measured, when to revisit.
- ADR `0037-sse-vs-websocket.md` (initial decision, revisited by U10 later): WebSocket is the dashboard default (subscription changes without reconnecting, client `resync`, one connection for all views); SSE is supported and kept equivalent for read-only embeds and restrictive networks.
- Runbook: rolling restart of gateways, edge idle timeouts, "reconnect storm" symptoms.
- `infra/README.md`: edge container, ports, routes.

### 8.6 Tests

- Integration (`tests/realtime/multi-instance.int-spec.ts`, both instances + edge):
  - 200 WS clients through the edge are spread over both instances (each gets >= 30%);
  - a client on gw-1 and one on gw-2 with the same subscription receive equal data (same snapshot and final state);
  - **drain**: SIGTERM gw-1 -> its clients get `goaway`, closes are spread over >= 80% of `GW_DRAIN_MS`, all reconnect through the edge to gw-2 and end with a correct snapshot; no client sees wrong data; gw-1 exits 0;
  - restart gw-1 -> readiness only after warm-up; Envoy sends it new connections only then;
  - SSE through the edge: first event latency < 200 ms (no buffering), cookie-based auto-reconnect works through the edge;
  - idle timeout: with `GW_HEARTBEAT_MS` above the edge idle timeout (test override) connections are cut; with the default they survive 5 minutes idle.
- E2E: the whole pipeline through the edge (ticket from `:8080/v1/realtime/ticket`, WS on `:8080/v1/realtime/ws`).

### 8.7 Frontend hand-off

Single origin `http://localhost:8080` (or Vite proxy config mirroring the edge routes), `goaway` handling, backoff floor.

### 8.8 Implementation notes

- **The edge is Stage 7's Envoy**, not a new `ep-edge` container: Stage 7 (merged before this step) built one template
  for compose and Kubernetes (`deploy/envoy/envoy.yaml`, ADR 0031). Step 8 adds to it: the `realtime_gateway` upstream
  (compose: `host.docker.internal:8120-8122` and `8124`, as `8123` is ClickHouse's HTTP port; absent ports fail their health check), the `/v1/realtime/` route behind
  `realtime.enabled` (on in `values-compose.yaml`, off in the chart until the gateway has its own chart, part of the
  deferred Stage 7 adoption), the ticket route, and `GET /v1/types|alerts|rules` to query-api. `make envoy-validate`
  checks both renders; the chart's unit tests pass. No `edge-up` / `edge-down`: `make up` starts the edge (Stage 7).
  The `/` -> dashboard route comes with the dashboard plan (today `/` is Stage 7's 404, which its tests rely on).
- **The upstream cluster settings are Stage 7's shared ones**: least request with a 30 s slow start (a restarted
  instance is ramped, not flooded), `/readyz` every 2 s (2 failures down, 2 successes up), outlier detection, panic
  threshold 0. Breakers for the gateway: 10,000 connections and requests (2 x `GW_MAX_CONNECTIONS`); the listener's
  per-connection buffer is Stage 7's 1.06 MiB.
- **Retries of refused handshakes.** The gateway marks the refusals decided before the ticket is spent (`draining`,
  `node_full`) with `x-ep-retry-elsewhere: 1`; the route retries only those (`retriable-headers`, one retry, previous
  host excluded). So a handshake that reaches a draining instance in the 0-4 s before the edge's health check notices is
  served by another instance, and the client never sees it.
- **Drain: grace first, then goaway.** `/readyz` 503 and handshake refusals start at once; open connections are left
  alone for `GW_DRAIN_GRACE_MS` (5 s, not 3 s: the edge needs up to 2 x 2 s of failed checks), then `goaway` and the
  1012 closes spread over `GW_DRAIN_MS` (10 s). `reconnect_after_ms` in `goaway` is the moment of that connection's
  close, so the frame tells the client exactly when. The data path keeps running during the drain (the sources stop
  after the last close). Config refuses `GW_DRAIN_GRACE_MS + GW_DRAIN_MS + 1000 > GW_SHUTDOWN_TIMEOUT_MS`.
  `down.sh` drains every instance at once (up to 30 s), then stops the other services.
- **1001 vs 1012.** The protocol listed 1001 "after goaway" and 1012 "drain on SIGTERM"; the drain now uses 1012 only,
  and 1001 is documented as not sent by the gateway (proxies may send it).
- **Client IP: one trusted hop.** `GW_TRUSTED_PROXIES` (compose `172.16.0.0/12`): from such a peer the client IP is the
  LAST `X-Forwarded-For` entry, the one the edge appended. Not "the rightmost untrusted entry": in compose the edge sees
  every host client as the Docker bridge gateway (172.x.0.1), inside the trusted range, so that walk would end on an
  entry the client forged.
- **Reconnects counted once per connection**: WS on the first subscribe with `resume`, SSE on `Last-Event-ID` or the
  session cookie. `ep_gw_source_bytes_in_total{topic}` added for the fan-out measurement.
- **Instances**: `up.sh` starts `GW_INSTANCES` (1-4, default 2) one after the other with `PORT` / `GW_INSTANCE_ID` in
  the environment (they win over `.env`, checked); pid and log files are `.run/realtime-gateway-<n>.*`; `make gw-up N=`.
  The tests' own gateways (`GatewayProcess`) default to no drain, so suites stop them quickly.
- **Port 8123 is ClickHouse's HTTP port**: gw-3 is `:8122`, gw-4 `:8124` (found when the suite's gw-4 could not bind).
- **Found by the multi-instance test, fixed in the edge:**
  - *Closing WebSockets ejected healthy gateways.* A WebSocket ends with the gateway closing TCP after the close
    handshake; Envoy records that as a local-origin error, and Stage 7's outlier settings fold those into the 5xx count:
    the 200-client test's closes ejected gw-1 and gw-2 together, and the edge answered `no healthy upstream`. Stream
    upstreams (`streams: true` in the values) now split local-origin errors out and never eject on them.
  - *The retry of a draining refusal went back to the draining instance*: least request saw it with no requests
    through the edge. The gateway now sends `x-envoy-immediate-health-check-fail` on every response while draining
    (handshake refusals, `/readyz`): the edge drops it on the first one (traced: 120 ms after SIGTERM) and the retry
    lands elsewhere. A restarted instance is healthy again ~1.4 s after `/readyz` turns 200.
  - *Tickets in the access log*: `?ticket=` was logged with the path. The edge now logs paths without their query
    string (`%PATH(NQ)%`, the original path before a rewrite).
- **`max_connection_duration` does not end streams**: checked with a throwaway Envoy at 5 s (WebSocket, SSE over
  HTTP/1.1 and h2c all lasted 15 s), so Stage 7's 600 s stays.
- **Ticket URLs**: query-api's `ws_url` / `sse_url` now default to the edge (`:8080`), the single origin.
- **Fan-out measured** with a benchmark (`make realtime-fanout`, `docs/generated/realtime-fanout.json`): numbers in
  the protocol §10 and ADR 0036.
- **Tests**: `multi-instance.int-spec.ts` (7: distribution, equal data, drain, warm-up gating, idle timeout cut and
  kept, a quiet stream surviving 35 s, SSE first event and cookie reconnect), `edge.e2e-spec.ts` (2: the pipeline and
  the Stage 9 reads through `:8080`). The "survive 5 minutes idle" case is covered by the 35 s test (it outlasts the
  listener's 30 s stream idle timeout, so the route's 120 s applies) instead of a 5-minute wait.
- **Not done here**: the `/` -> dashboard route (dashboard plan); the gateway's Kubernetes chart, so
  `realtime.enabled` is off in the chart values (deferred Stage 7 adoption, with the Stage 7 logger / metrics /
  lifecycle packages and the `CONFIG.md` comment format for the gateway).

### Done when

- [x] Two instances behind Envoy; WS and SSE work through the edge; health checks gate warm-up.
- [x] Drain spreads reconnects; multi-instance tests pass.
- [x] Fan-out cost measured; ADRs 0036 and 0037 written.

---

## Step 9: S9-F9 Performance budget (server side)

**Requirement:** the dashboard stays smooth and memory stable for an hour under a high-rate input. The server's share: the update rate to the browser is bounded by design regardless of input rate, payloads are small and bounded, the gateway itself stays stable for an hour, and connections per node and per-connection memory are measured with the limiting resource named. (Frame rate, long tasks and JS heap in the browser are measured by the dashboard plan with the harness built here.)

**Extends:** steps 2-8.

### 9.1 High-rate input without the whole pipeline: `tools/agg-flood`

- Publishes synthetic `aggregates.out`-shaped records (Avro, same schema) to the dev-only topic `aggregates.synthetic` at a target rate (`--rate 50000/s`, `--tenants`, `--types`, `--windows`, `--partitions`, `--spike-at --spike-x 100 --spike-for 60s`), cycling versions so every record is a real change.
- The gateway reads it only when `GW_SYNTHETIC_TOPIC=aggregates.synthetic` (refused in production) and only for tenants prefixed `synthetic-` (so it can never mix with real data). Tickets for those tenants come from seeded API keys (step 10 seed).
- This makes "100x input" reproducible on a laptop where the real processor would be the bottleneck.

### 9.2 Serialize once, share the payload

- In the group tick (step 3), the `data` array is serialized **once** per group per tick; each member's frame is built by string concatenation `{"type":"update","sub":<id>,"seq":<n>,"ts":<t>,"data":` + shared + `}` (sub ids are validated to need no escaping). Members in `PAUSED` merge cells, not strings.
- Snapshot cache: the projected snapshot `data` of a (tenant, spec, metric, filter) is cached for one tick, so a reconnect wave of 1,000 clients serializes it once (reconnect storm protection without touching the Query API).
- Metric `ep_gw_serialize_seconds{kind=update|snapshot}`, `ep_gw_serialize_reuse_total`.

### 9.3 Payload bounds

- Max cells per update frame `GW_MAX_CELLS_PER_FRAME` (500): above it, the update is split across ticks in key order (still latest-wins; `seq` stays contiguous).
- Compact numbers (no float noise: values rounded to 6 significant digits for `avg`), short keys already fixed in step 2.
- `GW_PERMESSAGE_DEFLATE=off|on` (default off; threshold 1 KB, `serverNoContextTakeover`), measured: CPU vs bytes out (feeds U6 later).

### 9.4 Load and soak harness (`tests/ws-load/`, k6 with `k6/experimental/websockets`)

- `ws-connect-ramp.js`: ramp 1k -> 5k -> 10k connections to **one** instance (direct port, not the edge), each with 2 subscriptions at 4 Hz on synthetic tenants; records connect success, handshake latency, frames/s received, and stops at the first failure (which resource ran out).
- `ws-soak.js`: 500 connections + `agg-flood` at a steady high rate for **1 hour**; then the same with a 100x spike for 60 s in the middle.
- `scripts/gw-sample.sh`: samples gateway RSS, heap used, event-loop delay p99, CPU, FD count (`/proc/<pid>/fd`), `ep_gw_*` every 10 s into `.run/ws-load/<run>.csv`.
- Make targets: `ws-load-ramp`, `ws-soak`, `agg-flood RATE= SPIKE=`.
- Raise `ulimit -n` in the gateway start script (documented: a limit of 1024 is the first wall).

### 9.5 Budget (server half of `docs/perf-budget.md`, hypotheses first, replaced with measured data)

| Area | Target | How measured |
| --- | --- | --- |
| Update rate to browser | <= `rate_hz` frames/s per subscription at any input rate, incl. 100x spike | `ep_gw_sub_send_interval_seconds`, k6 frames/s per connection |
| Frame size | p99 update frame < 16 KB with `top:8` Overview subscription | `ep_gw_frame_bytes` histogram |
| Gateway memory | no growth trend over 1 h (slope of RSS over the last 50 min < 1 MB/10 min) | `gw-sample.sh` + linear fit in `tools/agg-flood report` |
| Event loop | p99 delay < 20 ms at 5k connections, 4 Hz | `ep_gw_event_loop_delay_seconds` |
| Per-connection memory | measured (KB/conn) at 1k/5k/10k | RSS delta / connections |
| Connections per node | measured, limiting resource named (FD, memory, CPU in serialization or heartbeats) | ramp stop point + resource at the stop |
| Data age | displayed data age p99 consistent with the 5 s freshness SLO under steady load | `dts` vs receive time in the k6 client |

`docs/perf-budget.md` also gets the empty browser half (frame rate, long tasks, JS heap) for the dashboard plan to fill.

### 9.6 Tests

- Unit: serialize-once frames are byte-identical to `JSON.stringify` of the full frame (property test over random sub ids and cells); split of oversize updates keeps latest-wins and contiguous seq; snapshot cache invalidated by the next change.
- Integration: `agg-flood` at 100x the steady rate for 30 s -> every subscriber's frame rate stays <= 4/s and the final state equals the store; gateway CPU and bytes out recorded before/during/after.
- The ramp and the 1 h soak are run once in this step and their results recorded in `docs/perf-budget.md` and `docs/reports/stage-9-gateway-capacity.md` (numbers + the caveat that everything runs on one laptop).

### 9.7 Frontend hand-off

`agg-flood` + synthetic tenants for the browser performance runs; the guaranteed maximum input rate per subscription; `perf-budget.md` browser half to fill.

### 9.8 Implementation notes

- **Serialize once** (`core/wire.ts`): `UpdatePayload` serializes a flush's body (`data`, `remove`, `top_changed`,
  `top`) once; each member's frame is a fixed head (`type`, `sub`, `seq`, `ts`) + that body, byte-identical to
  `JSON.stringify` of the whole frame (property test over 500 random frames with escapes and non-ASCII types). Paused
  and detached members still merge cells, not strings. `SnapshotCache` keys a view by route (tenant + spec, or the
  tenant's alerts) and (metric, types or top list); dropped by the next change of the route and emptied once per tick
  (alert snapshots depend on the clock; nothing piles up). In the load runs each update body was reused ~8 times;
  snapshot reuse was rare (data changes faster than reconnects arrive), it is there for reconnect waves.
- **Split frames**: only plain aggregates groups split (first `GW_MAX_CELLS_PER_FRAME` keys in key order now, the rest
  at the next slot; removes with the first part). Top and alerts frames are bounded by N and the rule count. Pending
  state after a pause or resume is chunked back to back (contiguous seq).
- **Synthetic input**: a second `AggregatesSource` on `GW_SYNTHETIC_TOPIC` with an `accept` filter (`synthetic-*`);
  the main reader drops `synthetic-*` while it is on; `MultiSource` makes readiness wait for both. No pipeline status
  from synthetic records (they would make the pipeline look fresh). Tickets: the load harness and the flood test give
  their own gateway a key ring of their own and sign tickets locally (query-api only issues them for real tenants; a
  seeded API key for synthetic tenants is step 10's).
- **agg-flood**: `--backfill N` writes every cell of the last N minutes first. Without it the gateway's state grows
  for an hour as windows roll (60 kept per type), which a soak would read as a leak.
- **k6**: `k6/websockets` (stable in k6 2.x). k6 offers permessage-deflate only with `compression: 'deflate'`; the
  first deflate run measured nothing until that was set. At thousands of VUs k6 stamps queued messages late, so the
  ramp's rate bound is read from the gateway's `ep_gw_sub_send_interval_seconds`; the soak (500 VUs) checks it
  client-side (`ws_sub_span5_ms`: 5 consecutive frames span >= 900 ms).
- **Results** ([budget](../perf-budget.md), [report](../reports/stage-9-gateway-capacity.md)): ~5,000 connections per
  instance; the limit is event-loop CPU in socket writes (16% of a profile, serialization 0.5%), then resume rings
  (~0.4 MB per connection). The event-loop target (p99 < 20 ms at 5k) is not met on the laptop. 100x input: rate
  bound held, ~6x CPU, ~4.7x bytes out. Deflate: -74% bytes, +10 points of a core, +0.2 MB per connection.
- **Warm-up found unbounded**: compaction only cleans closed segments; with broker-default segments (7 days / 1 GB)
  a gateway replays every record inside its horizon. The synthetic topic had 11.6 million after a day of runs and a
  load gateway did not get ready. agg-flood's topic now has 10-minute segments; `aggregates.out` has the same
  defaults (proposed `segment.ms` ~1 h, a decision for the topic's owners, not made here).
- **Load runs stopped** at the user's request (the laptop's capacity): the spike soak was not repeated after the
  agg-flood fix, and the full `make realtime-int-test` / `realtime-e2e` were not re-run for this step (unit tests,
  typecheck, lint and the flood integration test passed).
- **Not done here**: coalescing a connection's frames per tick into one write (the next CPU lever), and choosing the
  resume ring size from reconnect data; both in the report's next levers.


### Done when

- [x] Serialize-once and payload caps in place; deflate knob measured.
- [ ] `agg-flood`, k6 ramp and soak harness work; the 1 h soak shows no memory trend. *Harness works; the 1 h soak
  shows a flat heap but RSS +5.2 MB / 10 min in steps (budget < 1): not decided in an hour (3 h soak to run). The
  spike soak ran once, partly (agg-flood OOM, fixed, not re-run).*
- [x] Connections per node and memory per connection measured; limiting resource named in the report.

---

## Step 10: S9-F10 Scripted demo scenarios

**Requirement:** scripted demo scenarios: steady load, a spike, a noisy tenant being rate limited, and a chaos event, ready for the recorded video.

**Extends:** existing k6 load scripts (`loadtests/k6`), toxiproxy, `make` pipeline targets, admin-api, step 9 `agg-flood`. Stage 7 chaos tooling does not exist yet: chaos here is local (containers and processes); the scenario interface is written so Stage 7 can swap in pod/broker kills on Kubernetes.

### 10.1 Seed (`tools/demo/seed.ts`, `make demo-seed`)

Idempotent (safe to re-run): tenants `demo-acme`, `demo-globex`, `demo-noisy` (+ `synthetic-*` for step 9) with API keys written to `.run/demo/keys.env` (never committed), limits (noisy: low `rate_per_s` so it hits 429 quickly), rules that fire during the spike (`count of order.created > X per 1m`) with a webhook endpoint on webhook-sim, and a known type mix per tenant.

### 10.2 Live ingest usage for the noisy-tenant scene: `usage` channel

- `channel: "usage"` subscription on the gateway: per second, the tenant's **accepted vs rate-limited (429) vs payload-rejected** counts, read from the usage counters ingest-api already writes to the main Redis (`usage:{tenant}:<yyyymmdd>`, flushed every 100 ms) by diffing every second, only for tenants that have a `usage` subscriber on this instance (bounded Redis reads: one `HMGET` per subscribed tenant per second).
- Same throttle, seq and backpressure machinery; snapshot = the last 120 seconds.
- Query API `GET /v1/usage?from=&to=` (tenant-scoped twin of the admin usage endpoint, shared module) for the daily view.

### 10.3 Scenarios (`tools/demo/scenarios/*.ts`, one runner `make demo SCENARIO=...`)

Each scenario prints a timeline (what to point at, and when), writes markers (`event type demo_marker`, and a Grafana annotation via the Grafana API) at each phase change, and has `--dry-run`.

| Scenario | What it does | What the dashboard should show |
| --- | --- | --- |
| `steady` | k6 steady ingest for the three demo tenants (for example 200 ev/s each, realistic type mix) for N minutes | live per-type throughput, freshness ~ SLO, pipeline `live` |
| `spike` | steady, then 100x for 60 s on `demo-acme` (k6 ramping arrival rate), back to steady; optionally `agg-flood` for the browser-smoothness shot | flat browser update rate, conflation counter rising, alert `FIRING` then `RESOLVED` |
| `noisy` | `demo-noisy` sends far over its limit while `demo-acme` stays steady | noisy tenant's `usage` channel: 429s climbing; acme's throughput and freshness unaffected |
| `chaos` | sub-scenarios: `broker` (stop one Kafka broker for 60 s, then start), `processor` (kill the processor, restart after 45 s), `gateway` (SIGKILL one gateway under load, restart), `clickhouse-slow` (toxiproxy latency on ClickHouse for Explore) | pipeline `stalled` + stale data marked, alerts, offline -> reconnect without reload, recovery; audit after the run |
| `full` | the 5-minute video order: steady -> spike -> noisy -> chaos (broker) -> recovery, with pauses matching the PRD timeline | the whole story |

- After `chaos` and `full`, the runner runs `make audit`-style reconciliation for the demo tenants ("audit shows no loss" scene) and prints the result.
- Every scenario cleans up after itself on Ctrl-C (restart stopped containers/processes, remove toxics).

### 10.4 Docs

`docs/demo-script.md`: setup checklist (`make up`, `make edge-up`, `make demo-seed`, dashboard open on two tenants), the 5-minute script mapped to the PRD video table, the command for each scene, what to say, fallback if a scene misbehaves. The scaling (1, 2, 4, 8 nodes) and cost scenes depend on Stage 7/8 and are marked "after Stage 7".

### 10.5 Tests

- Unit: scenario timelines (phase order, durations, cleanup handlers registered); usage diff (counter resets at day boundary, Redis down -> `usage` frames with `null`, not zeros).
- Integration: `make demo SCENARIO=noisy DURATION=60s` -> `demo-noisy` gets 429s and its `usage` channel shows them; `demo-acme` p99 ingest latency and freshness stay within their Stage 5 isolation bounds.
- E2E smoke (`make demo-smoke`): each scenario with short durations (10-20 s per phase) runs to completion and leaves the system healthy (`/readyz` of every service 200, no stopped containers, no toxics).

### 10.6 Frontend hand-off

`usage` channel, seeded tenants and keys file, the scenario list and timing so the dashboard can show phase markers.

### 10.7 Implementation notes

- **Built without running the stack** (the laptop's capacity, the user's call): everything below is unit-tested,
  typechecked and dry-run only. The real runs (smoke, integration, the chaos scenes, the audit) are listed in
  [stage-9-deferred-runs.md](stage-9-deferred-runs.md); the first of them is also the first rehearsal.
- **`usage` channel**: protocol (`CHANNELS` + `WireUsage`, usage snapshot/update frames, subscribe like `alerts`);
  gateway `state/usage-store.ts` (pure per-second diff, window, null on Redis errors, baseline after them),
  `source/usage.ts` (one pipeline of one HMGET per subscribed tenant per second, own background Redis client), the
  scheduler's alerts dirty map generalized to a keyed map for both channels, `routeKey` by tenant for every
  non-aggregates channel, snapshot cached per tenant. `GW_USAGE` (on), `GW_USAGE_WINDOW_S` (120);
  `ep_gw_usage_polls_total{result}`, `ep_gw_usage_tenants`. 8 unit tests (`core/usage.spec.ts`), 3 config cases.
- **Fixed in passing**: `ep_gw_subscriptions{channel}` was counted down as `aggregates` for every subscription when a
  connection ended, so the `alerts` series only grew; now by channel.
- **`GET /v1/usage`** on query-api (`src/usage/usage.controller.ts`): `usageRange` + `readUsage` of
  packages/ratelimit (shared with admin-api) on the main Redis connection the alert reads already hold; fields
  renamed `accepted / rate_limited / payload_rejected` like the channel. Edge route added (`/v1/usage`), the edge e2e
  asserts it. 2 unit tests.
- **tools/demo**: `seed.ts` (idempotent: tenants, limits, keys kept unless `--new-keys`, endpoint reused by URL, rules
  upserted by name), `scenarios.ts` (scenarios as data: load plan + phases with show/say/enter), `runner.ts` (timeline,
  markers, a cleanup stack that undoes every fault in place on Ctrl-C or error, the audit after chaos/full, the
  health check), `actions.ts` (the local implementation: k6, agg-flood, docker, `make up` processes, Toxiproxy, audit,
  Grafana; the one file Stage 7 swaps), `k6/ingest.js` (per-tenant arrival rates, ramping spike, noisy window, event ids
  with the audit's RUN_ID prefix and its summary format). 11 unit tests.
- **Integration test** `tests/realtime/test/demo-noisy.int-spec.ts` (own gateway :8134): written and typechecked, not
  run.
- **Simplifications**: one k6 summary for all tenants (requests are tagged `tenant`, the summary is not split);
  `clickhouse-slow` needs query-api pointed at the Toxiproxy `ch` proxy by hand (the runner does not rewrite `.env`);
  no `GW_SERIALIZE_ONCE` / `GW_SNAPSHOT_CACHE` switches (Appendix B lists them for U3/U6; they come with those
  experiments).

### Done when

- [ ] Seed, `usage` channel and four scenarios (+ `full`) scripted and smoke-tested. *Scripted and unit-tested; the
  smoke test is deferred ([stage-9-deferred-runs.md](stage-9-deferred-runs.md)).*
- [x] `docs/demo-script.md` ready for recording (Stage 7/8 scenes marked as later). *Timings to be tuned at the first
  rehearsal.*

---

## Step 11: Close-out

- **Guarantees** (`docs/delivery-guarantees.md`, from G34, each with `[test: ...]` links, written only from passing tests):
  - G34 No cross-tenant data on the realtime path (tenant only from the ticket; replayed/expired/forged tickets rejected).
  - G35 Bounded update rate per subscription regardless of input rate; latest-wins conflation.
  - G36 Slow-client isolation and bounded per-connection buffers.
  - G37 Gap detection and resync: a client never applies an update on a wrong base; after quiet time the client equals the Query API.
  - G38 Alerts on the realtime path are exactly the committed transitions (outbox in the same transaction).
  - G39 Stale data is never presented as live (pipeline status + data age).
- `docs/realtime-protocol.md` checked against `packages/realtime-protocol` (a test asserts every frame type and code in the package is documented).
- ADRs 0034-0037 final; ADR index updated. (The chart-library ADR belongs to the dashboard plan: `0038`.)
- Runbook `docs/runbooks/realtime-gateway.md` complete (slow clients, memory, reconnect storm, edge timeouts, ticket key rotation).
- Crash matrix regenerated (rule engine scenario extended in step 7).
- `make test-all`, `make guarantees`, `make prom-rules-test`, `make edge-config-check` green.
- Cloud-readiness checklist (section 0.4) ticked for the gateway, with the resource facts from step 9 in the gateway README for Stage 7's manifests.
- `notebook/realtime-notes.md` (PRD reading task: why conflation is right for a dashboard and wrong for an audit log) is yours to write; the plan only links it.
- Tag `stage-9-complete` **only after** the dashboard plan's exit criteria are also met.

### Close-out status (done without the stack; runs deferred)

- **Guarantees**: G34-G39 written in [stage-9-guarantees-draft.md](stage-9-guarantees-draft.md) with 20 proving tests
  tagged `[G34.*]`-`[G39.*]` in tests/realtime. Not yet in `delivery-guarantees.md`: the rule is "only from passing
  tests", and the suites did not run (D11.3 promotes them). `make realtime-int-test` / `make realtime-e2e` now write
  the stamped reports `realtime-int` / `realtime-e2e`.
- **Protocol document vs. package**: `packages/realtime-protocol/src/docs.spec.ts` checks that every frame type, close
  code, error code, snapshot reason, channel and pipeline state is named in `docs/realtime-protocol.md` (passes).
- **ADRs**: 0034-0037 Accepted (0037 to be revisited by U10), index lists them. The chart ADR (0038) belongs to the
  dashboard plan.
- **Runbook**: slow clients, memory, reconnect storm, edge timeouts, rolling restart, capacity, fan-out, and now ticket
  key rotation and usage-channel gaps.
- **Cloud readiness**: checklist in the gateway README with the resource facts of step 9. One difference from rule 4:
  `/healthz` does not check a blocked loop itself (a blocked loop cannot answer; the probe's timeout is the check).
- **`make test-all`** now runs `realtime-test`, `realtime-int-test`, `realtime-e2e` and `envoy-validate` too.
- **Not run** (D11.1-D11.6 in [stage-9-deferred-runs.md](stage-9-deferred-runs.md)): `make test-all`, `make
  guarantees` (every committed report is stale since Stage 9 changed sources), `make prom-rules-test`, the crash
  matrix regeneration (`make correctness`), `make metrics-lint` (needs the services up).

### Done when

- [ ] Guarantees G34-G39 written from passing tests. *Written as a draft with their tests tagged; promoted after D11.3.*
- [ ] All suites, guarantees and rule tests green. *Deferred (D11.1-D11.6).*
- [x] Docs, ADRs, runbook complete. *Protocol doc checked by a test; key rotation added to the runbook.*

---

## Appendix A: Requirement coverage

| Requirement | Step | Server deliverables | Browser half (dashboard plan; all built, end-to-end runs in D-8.1) |
| --- | --- | --- | --- |
| S9-F1 | 2 | consumption, merged state, snapshot + updates, WS and SSE from one core | connection layer for both transports: built (dashboard plan step 1) |
| S9-F2 | 3 | throttle (default 4/s, configurable), per-key conflation, counters | - |
| S9-F3 | 4 | pause/conflate/slow-close/hard cap/node guard, isolation | honor `slow` close and backoff: built (step 1) |
| S9-F4 | 5 | seq, resume (WS + SSE cookie), resync, bounded buffers | gap detector (shared package), resync UI state: built (steps 1, 3) |
| S9-F5 | 1 | ticket endpoint, handshake auth, subscription authorization, limits, revocation | ticket fetch, close-code handling: built (step 1) |
| S9-F6 | 8 | two instances, Envoy edge, drain, fan-out ADR | single origin, `goaway`: built (steps 0, 1) |
| S9-F7 | 7 | alerts topic + channel, top-N, query endpoints, CORS | the three views: built (steps 4, 5) |
| S9-F8 | 6 | `status`, `idle`, `dts`, heartbeats, `/v1/realtime/status` | data-age indicator, connection status, stale marking: built (step 3) |
| S9-F9 | 9 | bounded rate, serialize once, payload caps, load/soak harness, gateway budget measured | frame rate, long tasks, heap over 1 h: built (step 7), runs deferred (D-7.1, D-7.2) |
| S9-F10 | 10 | seed, `usage` channel, scenarios, demo script | the views the video shows: built (step 6, video mode) |

## Appendix B: Knobs for the experiments (U1-U12, not planned here)

| Experiment | Knob / metric the server already provides |
| --- | --- |
| U1 Spike flood | `GW_RATE_HZ=0` (no throttle, dev only), `agg-flood --spike-x 100`, conflation ratio, bytes out |
| U2 Slow clients | `GW_BACKPRESSURE=off`, `GW_BUFFER_*`, stalled-client test helper, buffer histograms |
| U3 Reconnect storm | drain spreading (`GW_DRAIN_MS=0` for the "wall" case), snapshot cache on/off (`GW_SNAPSHOT_CACHE=0`), reconnect metrics |
| U4 Gaps and resync | drop proxy helper, `ep_gw_resyncs_total{reason}` |
| U5 Connection scale | `ws-connect-ramp.js`, `GW_HEARTBEAT_MS`, edge idle timeout |
| U6 Fan-out cost | serialize-once on/off (`GW_SERIALIZE_ONCE=0`), `GW_PERMESSAGE_DEFLATE`, 1/100/1000 subscribers via k6 |
| U7 Browser memory | `agg-flood` long runs (browser side is the dashboard plan) |
| U8 Rendering | `GW_RATE_HZ` up to 60 for comparisons (dev only) |
| U9 Authorization abuse | `GW_INSECURE_TENANT_FROM_MESSAGE=1` and `TICKET_SINGLE_USE=0` (dev only, refused when `NODE_ENV=production`, loud startup warning), audit log of refused frames |
| U10 SSE vs WS | both transports, edge, cookie resume |
| U11 Degradation | `status` frames, processor kill scenario, toxiproxy on ClickHouse/query-api |
| U12 Chaos | `make demo SCENARIO=chaos` |
