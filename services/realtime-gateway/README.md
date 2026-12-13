# realtime-gateway (Stage 9)

Streams throttled, conflated tenant aggregates and alerts to browsers over WebSocket and Server-Sent Events. Plain
`node:http` + `ws` (no framework), like `outbox-relay` and `processor`. Plan:
[docs/plans/stage-9-server-build-plan.md](../../docs/plans/stage-9-server-build-plan.md); protocol:
[docs/realtime-protocol.md](../../docs/realtime-protocol.md).

Status: **step 2** (lifecycle, config, metrics, image; tickets, handshake, limits, revocation; the data path:
aggregates.out -> state -> snapshot and updates over WS and SSE; throttling and per-key conflation; backpressure and
the slow-client policy). Each later step adds a section below.

## Run

```bash
cp .env.example .env      # every variable is documented in src/config.ts
# REALTIME_TICKET_KEYS is required and must equal query-api's (services/query-api/.env):
#   echo "dev1:$(openssl rand -base64 32)"   -> paste the same line into both .env files
make gw-up                # gw-1 on :8120 in the background (N=2: gw-2 :8121; make up starts GW_INSTANCES=2; GW=0 skips); make gw-down
make gw-stats             # /debug/stats
make realtime-test        # unit tests (protocol, ticket, gateway, test helpers)
make realtime-int-test    # against make up: tickets, handshake checks, limits, revocation, data path, throttling (own topics + processes)
make realtime-e2e         # against make up: ingest -> processor -> gateway -> WS, and consistency with the Query API
```

| Path | |
| --- | --- |
| `GET /healthz` | 200 while the process runs |
| `GET /readyz` | 200 when every readiness check passes and the instance is not draining. Checks: `warmup` (step 2), `ticket_store` (main Redis ready, with `TICKET_REPLAY_POLICY=closed`), `revocation` (the config.changed consumer has its partitions) |
| `GET /metrics` | Prometheus (`ep_gw_*`, `ep_redis_*{client="ticket-store"}`, `process_*`, `nodejs_*`); job `eventpulse-realtime-gateway` |
| `GET /debug/stats` | instance, boot id, uptime, readiness, sessions (count, tenants, subscriptions, per transport), handshakes in flight, state (cells, tenants, bytes estimate), source (warm-up, position per partition), memory |
| `GET /v1/realtime/ws?ticket=` | WebSocket ([protocol](../../docs/realtime-protocol.md) §3-4) |
| `GET /v1/realtime/sse?ticket=&subs=` | Server-Sent Events |

Logs are JSON lines (`time`, `level`, `service`, `instance`, `msg`, fields) in `.run/realtime-gateway-<n>.log` (one per instance: gw-1, gw-2).

## Authentication and limits (step 1)

[ADR 0034](../../docs/adr/0034-realtime-auth-tickets.md), [protocol §3](../../docs/realtime-protocol.md).

```text
src/auth/handshake.ts      the 9 checks, local first, Redis last; slots held across the Redis round trip
src/auth/replay-guard.ts   single use: SET rt:jti:{jti} 1 NX PX (Redis), or in memory for tests
src/auth/revocation.ts     config.changed consumer (own group per node): api_key deleted -> close 4010
src/core/session.ts        one connection: tenant (from the ticket only), kh, subscriptions, frame-rate bucket
src/core/registry.ts       open sessions: per-tenant counts, by key hash, gauges
src/core/frames.ts         client frames: rate, validation, subscribe / unsubscribe / ping
src/limits/buckets.ts      in-process token buckets (per IP and per tenant: bounded maps)
src/transport/             ws.ts (refusals before the upgrade), sse.ts, types.ts (the Transport interface)
```

Dependencies: the main Redis (`REDIS_*`, single use) and Kafka + the schema registry (`config.changed`). With
`GW_REVOCATION=off` it needs only Redis.

## Data path (step 2)

```text
aggregates.out (every partition, manual assign, no group)          src/source/aggregates.ts
   -> SeriesStore: (tenant, spec) -> type -> ring of cells          src/state/series-store.ts
   -> SubscriptionIndex: (tenant, spec) -> subscriptions            src/core/subscriptions.ts
   -> GroupScheduler: groups, dirty maps, timing wheel             src/core/scheduler.ts
   -> Session.send -> Transport (ws.ts | sse.ts)
```

- **Fan-out by reading.** Every instance reads every partition of aggregates.out itself and keeps every tenant's
  recent windows, so any instance can serve any client. Nothing is committed: a restart rebuilds from the log.
- **Cells.** One cell = one tenant window: one partial per events.raw source partition at its highest version,
  merged with `combine` from `packages/rules` (the rule engine's merge). A partial is replaced only by a higher
  version, so the warm-up replay, duplicates and reordering are harmless. `final` = every partial final.
- **Retention.** Per (tenant, spec, type): the newest window and `GW_RETAIN_<SPEC> - 1` slides before it (1m: 60,
  5m_s1m: 60, 1h: 24). Older records are dropped; evictions go to subscribers as `remove` keys.
- **Cardinality.** `GW_MAX_TYPES_PER_TENANT` (200) per (tenant, spec); snapshots say `truncated`.
- **Warm-up.** On start every partition is read from `offsetsForTimes(now - GW_WARMUP_HORIZON_MS)` (default 25 h)
  to the high watermark of the start; `/readyz` stays 503 (`warmup: false`) until then. Measured locally on the dev
  stack: about 1,000 records in 0.6 s. The topic is `compact,delete`, but compaction only cleans **closed** segments:
  with the broker defaults (`segment.ms` 7 days, `segment.bytes` 1 GB) nothing is compacted for days, and the replay
  is every record inside the horizon, not the distinct window keys. Step 9 hit it on the synthetic topic: 11.6 million
  records after a day of load runs, no warm-up within 2 minutes. Measured at step 8: 300,000 records in 3.7 s.

## Throttling and conflation (step 3)

- **Rate.** At most `GW_RATE_HZ` (4) update frames per second per subscription; a client asks for less with `max_hz`
  (0.2 minimum), and the snapshot reports the granted `rate_hz`. `GW_RATE_HZ=0` sends every change (dev only).
- **Groups.** Subscriptions with the same (tenant, spec, metric, types, rate) share a group: one dirty map
  (latest value per cell key) and one schedule. Members get the same frame, each with its own `seq`.
- **Wheel.** One timer (`GW_TICK_MS`, 25 ms). Only dirty groups are scheduled, on a random phase per group, so frames
  are spread over the period. A late tick never makes a group send twice.
- **Watch.** `ep_gw:conflation_ratio:rate1m` (changes in / cells sent; 1 = nothing merged), `ep_gw_tick_seconds` and
  `ep_gw_tick_overruns_total` (the wheel keeps up), `ep_gw_sub_send_interval_seconds` (effective rates),
  `ep_gw_sub_groups`. `/debug/stats` shows `state.groups` and `state.rate_hz`.
- **Measured** (`make realtime-int-test`, throttle suite): 2,000 records/s for 10 s over 40 cells: 40 frames per 4 Hz
  subscriber, 11 at 1 Hz, conflation ratio 6.6, no tick overruns. Design and trade-offs: [ADR 0035](../../docs/adr/0035-throttle-rate-and-conflation.md).

## Backpressure (step 4)

- **Per connection**, on the bytes queued for the client (`bufferedAmount` / `writableLength`): above
  `GW_BUFFER_HIGH` (1 MB) the connection is **paused** and updates are merged into a pending map per subscription;
  below `GW_BUFFER_LOW` (256 KB) it resumes with one update per subscription; paused longer than `GW_SLOW_GRACE_MS`
  (10 s) -> `error slow` + close 4009; above `GW_BUFFER_HARD` (4 MB) -> terminated. Code: `src/core/backpressure.ts`.
- **Node guard:** above `GW_TOTAL_BUFFER_MAX` (256 MB) over all connections, the largest buffers are closed first.
- **Isolation:** the tick only calls non-blocking `send()` or writes a pending map; `ep_gw_send_delay_seconds` shows it.
- **Off switch:** `GW_BACKPRESSURE=off` (dev / experiment U2; refused in production).
- **Watch:** `ep_gw_paused_connections`, `ep_gw_total_buffered_bytes`, `ep_gw_conn_buffered_bytes`,
  `ep_gw_slow_disconnects_total{transport,reason}`, `ep_gw_pending_cells`, `ep_gw_pending_overflow_total`. Alerts
  `GatewaySlowDisconnectsHigh`, `GatewayBufferedBytesHigh`; runbook [realtime-gateway.md](../../docs/runbooks/realtime-gateway.md).
- **Measured** (`backpressure.int-spec.ts`, dev stack, HIGH 256 KB / grace 3 s in the test): a WS client that stops
  reading is paused with at most ~300 KB queued and closed 4009 after the grace; gateway RSS +6 MB. With the policy
  off the same client had 8.7 MB queued after 4 s and growing. 50 healthy clients kept exactly 4 frames/s and the send
  delay p99 stayed <= 5 ms while a stalled client was paused. SSE behaves the same.

## Sequencing, resume and resync (step 5)

- **seq** per subscription: +1 per snapshot / update / resync frame; clients detect gaps with `SeqTracker`
  (`packages/realtime-protocol`) and send `resync` (answered with a snapshot, at most every
  `GW_RESYNC_MIN_INTERVAL_MS`, 2 s). Every subscription frame is serialized once and kept in a ring for replay.
- **Resume:** a closed connection's subscriptions stay **detached** for `GW_RESUME_TTL_MS` (30 s), updates merged into
  pending. `subscribe` with `resume: {session, boot, seq}` gets `resumed`, the missed frames, one pending update; or a
  snapshot `resumed:false` with the reason (`other_instance`, `expired`, `tenant_mismatch`, `spec_changed`,
  `overflow`, `gap_too_old`). Code: `src/core/subscriptions.ts`, `src/core/resume.ts`.
- **SSE:** event ids `<boot>.<session>.<seqs>`; cookie `ep_rt` (aud `realtime-session`, sliding 15 min, capped by the
  session age) authenticates `EventSource` reconnects that reuse the spent ticket, and `Last-Event-ID` resumes.
  `GW_COOKIE_SECURE=1` behind TLS.
- **Memory:** `GW_RESUME_FRAMES` (64) and `GW_RESUME_RING_BYTES` (256 KB) per subscription, `GW_RESUME_MAX_BYTES`
  (64 MB) over all detached sessions, oldest dropped first. `GW_RESUME=off` keeps nothing.
- **Watch:** `ep_gw_resumes_total{transport,result}`, `ep_gw_resyncs_total{reason}`, `ep_gw_detached_sessions`,
  `ep_gw_detached_bytes`, `ep_gw_resume_evictions_total{reason}`, `ep_gw_resume_replayed_frames_total`. Protocol:
  [§6](../../docs/realtime-protocol.md#6-sequencing-resume-and-resync).
- **Tested** (`resume.int-spec.ts`, through an in-process drop proxy): resume after a reset with no gap or duplicate,
  expiry, tenant mismatch, lost frame -> resync, resync flood, SSE cookie + `Last-Event-ID`, and a seeded property run
  of resets and lost frames under load that always converges to the state.

## Status, data age and stale data (step 6)

- **Pipeline status** (`src/state/pipeline-status.ts`) from what the gateway reads: `__probe` aggregates (the query-api
  prober's marker, every 5 s), every record's `emitted_at` and watermark, its own lag. `live`, `stalled` (no probe for
  `GW_PIPELINE_STALE_MS`, 15 s), `lagging` (warm-up or own lag >= `GW_PIPELINE_LAG_MAX`), `unknown` (no probe yet:
  needs `FRESHNESS_PROBE=true` on query-api).
- **Frames** (`src/core/status.ts`): `status` after `hello`, on change, every `GW_STATUS_INTERVAL_MS` (5 s), with the
  query-api freshness p50 / p99 (`GW_QUERY_API_URL`, `GW_QUERY_API_KEY`; null when unreachable); `idle` once per quiet
  subscription (`GW_SUB_IDLE_MS`, 30 s, only while `live`); `dts` on every cell, `ts` on every data frame.
- **`GET /v1/realtime/status`**: instance, boot, ready, draining, pipeline, watermark, connections, warm-up time.
- **Watch:** `ep_gw_pipeline_status{status}`, `ep_gw_probe_age_seconds`, `ep_gw_data_age_seconds`. Alert
  `GatewayPipelineStalled`; runbook [Pipeline stalled](../../docs/runbooks/realtime-gateway.md#pipeline-stalled).
- **Measured** (`status.int-spec.ts`, processor frozen with SIGSTOP, stale threshold 10 s in the test): `stalled` over
  WS and SSE 7.5 s after the freeze (10 s after the last probe), heartbeats kept coming; `live` again 1 s after
  SIGCONT on the same connections and the event held meanwhile arrived. A frozen gateway (heartbeat 2 s) was called
  offline by the client rule 4.05 s after its last frame.

### State and memory

Measured (`node --expose-gc`, 100,000 cells of 1m windows, heap after GC):

| Partials per cell | Heap per cell |
| --- | --- |
| 1 (one source partition contributed) | 625 B |
| 3 | 849 B |
| 6 | 1,297 B |

So about 490 B + 135 B per partial. A tenant with 20 types, all three specs at default retention, events on every
partition of a 6-partition topic: 20 x (60 + 60 + 24) cells x ~1.3 KB = about 3.7 MB. `/debug/stats` reports the
estimate (`state.approx_bytes`); `ep_gw_state_cells` and `ep_gw_state_tenants` the size.

## Shutdown

SIGTERM (or SIGINT), step 8: `/readyz` turns 503 and new handshakes are refused (`503 draining`, marked for the edge to
retry elsewhere, before any ticket is spent) at once, and every response carries `x-envoy-immediate-health-check-fail`
so the edge stops routing here at once. Open connections keep their data for `GW_DRAIN_GRACE_MS` (5 s); then each
gets a `goaway` frame and is closed with `1012` at a random moment of `GW_DRAIN_MS` (10 s), so the other instances see
a ramp of reconnects rather than a wall. The process exits within `GW_SHUTDOWN_TIMEOUT_MS` (25 s) whatever is still
open. Rolling restarts and reconnect storms: [runbook](../../docs/runbooks/realtime-gateway.md).

## Several instances (step 8)

`make up` starts `GW_INSTANCES` instances (default 2: gw-1 `:8120`, gw-2 `:8121`; gw-3 `:8122`, gw-4 `:8124`), behind
the Envoy edge on `:8080` (`/v1/realtime/`). `make gw-up N=2` / `make gw-down N=2` start or drain one. Each reads all
of aggregates.out and alerts.changed itself ([ADR 0036](../../docs/adr/0036-gateway-fan-out.md); cost:
`make realtime-fanout`). Behind the edge, set `GW_TRUSTED_PROXIES` so the per-IP limit sees the client, not the edge.

## Performance budget (step 9)

- **Serialize once**: a group's update body is serialized once per frame and shared by its members; a view's snapshot
  data once until it changes (`core/wire.ts`, `ep_gw_serialize_seconds`, `ep_gw_serialize_reuse_total`).
- **Bounded frames**: `GW_MAX_CELLS_PER_FRAME` (500); `avg` rounded to 6 significant digits; `GW_PERMESSAGE_DEFLATE`
  (off). Frame sizes: `ep_gw_frame_bytes{type}`.
- **Synthetic input** (dev only): `GW_SYNTHETIC_TOPIC=aggregates.synthetic` reads `tools/agg-flood`'s records for
  tenants `synthetic-*` (`make agg-flood RATE=5000/s` creates the topic; set the variable, then restart the gateway).
- **Capacity** (one laptop): ~5,000 connections per instance, CPU of the event loop in socket writes first, ~0.4 MB per
  connection with full resume rings. `make ws-load-ramp`, `make ws-soak`; numbers in
  [perf-budget.md](../../docs/perf-budget.md) and the [capacity report](../../docs/reports/stage-9-gateway-capacity.md).

## Usage channel (step 10)

The `usage` channel ([protocol §4.7](../../docs/realtime-protocol.md#47-the-usage-channel-stage-9-step-10-s9-f10)):
per second, a tenant's accepted / rate-limited / payload-rejected events, from ingest-api's daily usage counters on
the main Redis (`REDIS_*`).

- `source/usage.ts` (UsagePoller): once per second, one pipeline of one `HMGET` per tenant that has a usage group in
  the scheduler (attached or detached for resume). No subscriber, no read. Its own Redis client (`client="usage"`,
  background profile, lazy connect): a slow read delays a chart, never a handshake.
- `state/usage-store.ts` (UsageStore, pure): the per-second difference, the window (`GW_USAGE_WINDOW_S`, 120), and
  `null` samples while Redis is down (never 0). A tenant nobody watches any more is forgotten.
- The scheduler routes usage like alerts (by tenant alone, keyed latest-wins map); the subscription index builds the
  snapshot from the store, cached per tenant until its next second.
- `GW_USAGE=off`: nothing is read, snapshots are empty. Not part of readiness.
- Metrics: `ep_gw_usage_polls_total{result}`, `ep_gw_usage_tenants`. Since step 10 `ep_gw_subscriptions{channel}` is
  also counted down by channel when a connection ends (it used to count every channel down as `aggregates`).

## Cloud readiness checklist (step 11)

The plan's section 0.4 rules, checked against the code at the end of the server steps, for Stage 7's manifests.

| # | Rule | State | Where |
| --- | --- | --- | --- |
| 1 | Config only from env, validated once, secrets never logged | done | `src/config.ts` (errors name the variable, never its value; `config.spec.ts` checks it), `CONFIG.md` generated |
| 2 | Stateless instances, state rebuildable from Kafka | done | warm-up from `aggregates.out` / `alerts.changed`; usage state rebuilt from Redis in a second; resume falls back to a snapshot |
| 3 | Identity from env | done | `GW_INSTANCE_ID`, default the hostname (a pod name) |
| 4 | `/healthz`, `/readyz` | done, one difference | `/readyz`: warm-up, alerts warm-up, Kafka, ticket Redis, not draining. `/healthz` is 200 while the process answers: it does **not** check for a loop blocked over 5 s itself; a blocked loop cannot answer, so the liveness probe's timeout (set it to a few seconds) is the check |
| 5 | Graceful SIGTERM drain | done | grace (readiness 503), `goaway`, spread closes over `GW_DRAIN_MS`, exit within `GW_SHUTDOWN_TIMEOUT_MS` (25 s; set `terminationGracePeriodSeconds` above it) |
| 6 | Ports and URLs configurable | done | `PORT`, `CORS_ORIGINS`; the public URLs are query-api's `GW_PUBLIC_WS_URL` / `GW_PUBLIC_SSE_URL` (returned with the ticket) |
| 7 | Container image | done | `Dockerfile`: multi-stage, `node:24-bookworm-slim` (not alpine: the Kafka client's native build), user `node`, `tini` PID 1, `NODE_OPTIONS` from env, `EXPOSE 8120`, `HEALTHCHECK` |
| 8 | Resource facts | done (one laptop) | below |
| 9 | JSON logs, `ep_gw_` metrics | done | `src/log.ts` (`service`, `instance`, `tenant`; never ticket or key material), `/metrics`; `make metrics-lint` with the stack up |

**Resource facts** (measured in step 9 on one laptop, [capacity report](../../docs/reports/stage-9-gateway-capacity.md);
re-measure on the cluster's node type):

- **CPU**: one event loop, so one core is the ceiling of an instance. ~22% of a core at 1,000 connections (2
  subscriptions each, 4 Hz), saturated at ~5,000. Request about 1 core and scale out by instances, not by CPU limit.
- **Memory**: ~570 MB RSS at 2,000 connections with `GW_RESUME=off` (state, sockets, buffers), ~1.5 GB with full
  resume rings (`GW_RESUME_FRAMES` 64, `GW_RESUME_RING_BYTES` 256 KB per subscription): the rings are ~0.4-0.5 MB per
  connection. At 5,000 connections plan ~3 GB; set `NODE_OPTIONS=--max-old-space-size` below the limit. The 1 h soak's RSS rose 5.2 MB / 10 min in steps with a flat
  heap: give the limit headroom until the 3 h soak decides it.
- **File descriptors**: one per connection plus ~50; `ulimit -n` at least connections + 1,024.
- **Input**: ~65,000 aggregate records/s per instance (one core); above it data ages.
- **Warm-up**: bounded by the records inside `GW_WARMUP_HORIZON_MS`; with default topic segments that can be a day of
  traffic (step 9 finding), so give the startup probe minutes, or set `segment.ms` on `aggregates.out`.

## Container image (cloud readiness)

```bash
make gw-image             # eventpulse/realtime-gateway:dev, built from the repo root
docker run --rm --network host -e GW_INSTANCE_ID=gw-img -e PORT=8122 \
  -e REALTIME_TICKET_KEYS="$(grep ^REALTIME_TICKET_KEYS= services/realtime-gateway/.env | cut -d= -f2-)" \
  eventpulse/realtime-gateway:dev     # against the local stack (Redis, Kafka on localhost)
```

- `node:24-bookworm-slim` (not Alpine: the Kafka client's prebuilt librdkafka binding needs glibc), multi-stage,
  `pnpm deploy --prod` output only, runs as `node`, `tini` as PID 1 (SIGTERM reaches node), `HEALTHCHECK` on
  `/healthz`, `EXPOSE 8120`. About 270 MB (the Node base image is most of it).
- The build context is filtered by `Dockerfile.dockerignore`: only the workspace packages the gateway uses.
- Workspace packages the image ships declare `"files": ["dist"]`: `pnpm deploy` packs them with npm's rules, and
  their `.gitignore` (`dist/`) would otherwise drop everything but the `main` file.
- Config only from env; no local state; identity from `GW_INSTANCE_ID` (a pod name in Kubernetes).
- Ships `schemas/` (without fixtures) with `SCHEMAS_DIR=/app/schemas`, for the `config.changed` decoder.
- `NODE_ENV=production` refuses the dev-only knobs (`TICKET_SINGLE_USE=false`, `CORS_ORIGINS=*`).

Resource facts for the Kubernetes manifests (memory per connection, file descriptors, CPU per 1k connections) are
measured in step 9 and recorded here.
