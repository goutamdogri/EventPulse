# realtime-gateway (Stage 9)

Streams throttled, conflated tenant aggregates and alerts to browsers over WebSocket and Server-Sent Events. Plain
`node:http` + `ws` (no framework), like `outbox-relay` and `processor`. Plan:
[docs/plans/stage-9-server-build-plan.md](../../docs/plans/stage-9-server-build-plan.md); protocol:
[docs/realtime-protocol.md](../../docs/realtime-protocol.md).

Status: **step 0** (lifecycle, config, metrics, image). Each later step adds a section below.

## Run

```bash
cp .env.example .env      # every variable is documented in src/config.ts
make gw-up                # :8120 in the background (make up starts it too; GW=0 skips it); make gw-down
make gw-stats             # /debug/stats
make realtime-test        # unit tests (protocol, ticket, gateway, test helpers)
```

| Path | |
| --- | --- |
| `GET /healthz` | 200 while the process runs |
| `GET /readyz` | 200 when every readiness check passes and the instance is not draining (checks: `warmup` from step 2, `kafka`, `redis`) |
| `GET /metrics` | Prometheus (`ep_gw_*`, `process_*`, `nodejs_*`); job `eventpulse-realtime-gateway` |
| `GET /debug/stats` | instance, boot id, uptime, readiness, memory |

Logs are JSON lines (`time`, `level`, `service`, `instance`, `msg`, fields) in `.run/realtime-gateway.log`.

## Shutdown

SIGTERM (or SIGINT): readiness turns 503 at once, the server stops accepting connections and closes idle ones, and
the process exits within `GW_SHUTDOWN_TIMEOUT_MS` (25 s) whatever is still open. Step 8 adds the `goaway` frames and
the spread-out closes that keep a restart from turning into a reconnect storm.

## Container image (cloud readiness)

```bash
make gw-image             # eventpulse/realtime-gateway:dev, built from the repo root
docker run --rm -p 8120:8120 -e GW_INSTANCE_ID=gw-1 eventpulse/realtime-gateway:dev
```

- `node:24-bookworm-slim` (not Alpine: the Kafka client's prebuilt librdkafka binding needs glibc), multi-stage,
  `pnpm deploy --prod` output only, runs as `node`, `tini` as PID 1 (SIGTERM reaches node), `HEALTHCHECK` on
  `/healthz`, `EXPOSE 8120`. About 270 MB (the Node base image is most of it).
- The build context is filtered by `Dockerfile.dockerignore`: only the workspace packages the gateway uses.
- Workspace packages the image ships declare `"files": ["dist"]`: `pnpm deploy` packs them with npm's rules, and
  their `.gitignore` (`dist/`) would otherwise drop everything but the `main` file.
- Config only from env; no local state; identity from `GW_INSTANCE_ID` (a pod name in Kubernetes).

Resource facts for the Kubernetes manifests (memory per connection, file descriptors, CPU per 1k connections) are
measured in step 9 and recorded here.
