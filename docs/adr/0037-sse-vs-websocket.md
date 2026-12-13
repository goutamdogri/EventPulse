# ADR 0037: WebSocket as the dashboard's transport, SSE kept equivalent

- **Status:** Accepted for Stage 9 (initial decision; experiment U10 revisits it with measurements).
- **Date:** 2026-12-13
- **Author:** Goutam Dogri
- **Stage:** 9, step 8 (S9-F6)
- **Affects:** `services/realtime-gateway` ([`src/transport/ws.ts`](../../services/realtime-gateway/src/transport/ws.ts),
  [`src/transport/sse.ts`](../../services/realtime-gateway/src/transport/sse.ts)), the dashboard (dashboard plan),
  [realtime protocol](../realtime-protocol.md) §2, §4.4, §6.4

## Context

The gateway serves the same frames over two transports since step 1: WebSocket (`/v1/realtime/ws`) and Server-Sent
Events (`/v1/realtime/sse`). Both carry the same JSON, the same sequence numbers, the same throttling, backpressure and
status. They differ in what the client can do after the connection is open, and in how they pass through networks.
The dashboard needs one default; embeds and other clients may need the other.

## Options

| | WebSocket | SSE (EventSource) |
| --- | --- | --- |
| Direction | both ways: `subscribe`, `unsubscribe`, `resync`, `ping` on the open connection | server to client only: the subscriptions are fixed by the URL (`subs=`) |
| Changing a view | one frame on the same connection | a new connection (new URL), a new snapshot of everything |
| Many views in one tab | one connection, many subscriptions | one connection per subscription set; HTTP/1.1 browsers allow 6 per origin |
| Gap repair | `resync` per subscription, no reconnect | reconnect with `Last-Event-ID` (resume or snapshot) |
| Reconnect | the client's code (backoff, resume frames) | built into EventSource (`retry:`, `Last-Event-ID`); the session cookie re-authenticates without a ticket (§6.4) |
| Proxies, corporate networks | the Upgrade can be blocked or cut by old proxies | plain HTTP response: passes anything that passes HTTP, as long as nothing buffers it |
| Through our edge (Envoy) | `upgrade_configs: websocket` on the route | buffer filter off on the route (it is off for the whole `/v1/realtime/` prefix); first event measured < 200 ms |
| Backpressure signal | `bufferedAmount` on the socket | the same on the response (`writableLength`) |
| Close reason | close code (4001, 4009, 1012...) | a final `close` event with the same code (EventSource has none) |
| Server cost | one socket; frames of 2-14 bytes overhead | one socket; `id:` / `event:` / `data:` lines, slightly larger |

## Decision

- **WebSocket is the dashboard's default.** A dashboard changes what it shows (time range, event types, the top-N
  table) without dropping its other views, asks for a `resync` on one chart without touching the rest, and keeps every
  view of a tab on one connection.
- **SSE stays a first-class, equivalent transport**, not a fallback with fewer guarantees: the same frames, seq, resume
  (by `Last-Event-ID`), status, throttling and backpressure, tested by the same suites. It is the choice for read-only
  embeds (a wallboard, a status widget that shows one fixed view), for clients without a WebSocket library, and for
  networks that break the Upgrade.
- **The dashboard falls back to SSE** when the WebSocket handshake fails at the network level twice in a row (not on an
  HTTP refusal such as 401 or 429, which SSE would get too). Dashboard plan.
- **Both go through the same edge route** (`/v1/realtime/`), with the same idle timeout (120 s) and drain behaviour:
  `goaway` then close 1012 on WS; `goaway` then the `close` event on SSE.

## Consequences

- Two transports to keep equivalent: every protocol feature lands in both, and the integration suites run both
  (resume, status, backpressure, the edge).
- SSE clients pay a full snapshot for every view change; a dashboard that changes views often should not use SSE.
- HTTP/2 between the browser and the edge removes SSE's 6-connections limit; Envoy accepts h2c and h2 (TLS) on the
  same listener, so it matters only for HTTP/1.1 browsers.

## When to revisit

Experiment U10 (SSE vs WS: same load through the edge, both transports) measures bytes, CPU per connection, first
frame latency and reconnect behaviour. If SSE is not measurably worse for the dashboard's pattern of view changes, or
if the WebSocket Upgrade fails for a real share of users, the default changes.
