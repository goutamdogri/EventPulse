# realtime-gateway (Stage 9)

Streams throttled, conflated tenant aggregates and alerts to browsers over WebSocket and Server-Sent Events. Plain
`node:http` + `ws` (no framework), like `outbox-relay` and `processor`. Plan:
[docs/plans/stage-9-server-build-plan.md](../../docs/plans/stage-9-server-build-plan.md); protocol:
[docs/realtime-protocol.md](../../docs/realtime-protocol.md).

Status: **step 1** (lifecycle, config, metrics, image; tickets, handshake, limits, frames, revocation). Each later
step adds a section below.

## Run

```bash
cp .env.example .env      # every variable is documented in src/config.ts
# REALTIME_TICKET_KEYS is required and must equal query-api's (services/query-api/.env):
#   echo "dev1:$(openssl rand -base64 32)"   -> paste the same line into both .env files
make gw-up                # :8120 in the background (make up starts it too; GW=0 skips it); make gw-down
make gw-stats             # /debug/stats
make realtime-test        # unit tests (protocol, ticket, gateway, test helpers)
make realtime-int-test    # against make up: tickets, handshake checks, limits, revocation
```

| Path | |
| --- | --- |
| `GET /healthz` | 200 while the process runs |
| `GET /readyz` | 200 when every readiness check passes and the instance is not draining. Checks: `warmup` (step 2), `ticket_store` (main Redis ready, with `TICKET_REPLAY_POLICY=closed`), `revocation` (the config.changed consumer has its partitions) |
| `GET /metrics` | Prometheus (`ep_gw_*`, `ep_redis_*{client="ticket-store"}`, `process_*`, `nodejs_*`); job `eventpulse-realtime-gateway` |
| `GET /debug/stats` | instance, boot id, uptime, readiness, sessions (count, tenants, subscriptions, per transport), handshakes in flight, memory |
| `GET /v1/realtime/ws?ticket=` | WebSocket ([protocol](../../docs/realtime-protocol.md) §3-4) |
| `GET /v1/realtime/sse?ticket=&subs=` | Server-Sent Events |

Logs are JSON lines (`time`, `level`, `service`, `instance`, `msg`, fields) in `.run/realtime-gateway.log`.

## Authentication and limits (step 1)

[ADR 0028](../../docs/adr/0028-realtime-auth-tickets.md), [protocol §3](../../docs/realtime-protocol.md).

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

## Shutdown

SIGTERM (or SIGINT): readiness turns 503 at once, open sessions are closed with `1001` (step 1), the server stops
accepting connections and closes idle ones, and the process exits within `GW_SHUTDOWN_TIMEOUT_MS` (25 s) whatever is still open. Step 8 adds the `goaway` frames and
the spread-out closes that keep a restart from turning into a reconnect storm.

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
