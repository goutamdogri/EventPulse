# Realtime protocol (Stage 9)

*The wire protocol of `services/realtime-gateway`: how a browser (or any client) authenticates, subscribes, and
receives snapshots and throttled updates over WebSocket or Server-Sent Events. Types and codes live in
[`packages/realtime-protocol`](../packages/realtime-protocol/src/index.ts), shared by the gateway and the dashboard.
Each section is filled by the build step that implements it ([plan](plans/stage-9-server-build-plan.md)); the
close-out step checks this document against the package.*

Status: **step 0**. Endpoints, close codes and limits are fixed below; frames are added from step 1 on.

## 1. Endpoints

| Path | Served by | What |
| --- | --- | --- |
| `POST /v1/realtime/ticket` | query-api (`:8050`) | tenant API key -> short-lived ticket (step 1) |
| `GET /v1/realtime/ws?ticket=` | gateway (`:8120`, `:8121`) | WebSocket upgrade (steps 1, 2) |
| `GET /v1/realtime/sse?ticket=&subs=` | gateway | Server-Sent Events (steps 1, 2, 5) |
| `GET /v1/realtime/status` | gateway | instance and pipeline status, no tenant data (step 6) |
| `GET /healthz`, `/readyz`, `/metrics`, `/debug/stats` | gateway | operations (step 0); not routed by the edge |

Through the edge (step 8) everything is one origin, `http://localhost:8080`.

## 2. Transports

*(step 2: WebSocket and SSE, what is the same and what differs; step 8 / ADR 0031: when to choose which)*

## 3. Authentication and limits

*(step 1: ticket flow, why the ticket is in the URL, single use, revocation, limits table)*

## 4. Frames

*(step 1: `hello`, `subscribe`, `unsubscribe`, `ping` / `pong`, `error`; step 2: `snapshot`, `update`, the cell
shape; step 5: `resync`, `resumed`; step 6: `status`, `idle`; step 7: `alerts` channel, `top`; step 8: `goaway`;
step 10: `usage` channel)*

## 5. Close codes and error codes

Defined in [`codes.ts`](../packages/realtime-protocol/src/codes.ts). SSE has no close codes: the same code travels in
the last `error` frame before the stream ends.

| Code | Name | Meaning | Client action |
| --- | --- | --- | --- |
| 1000 | normal | normal close | reconnect if still needed |
| 1001 | going away | the server is draining (after `goaway`) | reconnect after `reconnect_after_ms` |
| 1009 | too big | a client frame exceeded `MAX_CLIENT_FRAME_BYTES` (4096) | fix the client; backoff, then reconnect |
| 1012 | service restart | drain on SIGTERM | reconnect with backoff and jitter |
| 4001 | unauthorized | missing, malformed, expired, replayed or forged ticket / session | new ticket, then reconnect |
| 4003 | forbidden | authenticated but not allowed (tenant disabled) | stop, show "no access" |
| 4008 | policy | a limit or policy was broken (frame rate, abuse) | backoff, then reconnect |
| 4009 | slow | the client did not read fast enough for too long (step 4) | backoff, then reconnect, no faster |
| 4010 | revoked | the API key behind the ticket was revoked | new ticket (with a valid key) |
| 4012 | reauth | the session reached its maximum age | new ticket, reconnect (resume applies) |
| 4400 | protocol error | repeated malformed frames | backoff, fix the client |

`error` frame codes: `bad_request`, `forbidden`, `limit`, `slow`, `reauth`, `resync_limited`, `internal`.

The client action per close code is one function, `closeAction(code)`, in the package.

## 6. Sequencing, resume and resync

*(step 5)*

## 7. Throttling and conflation

*(step 3)*

## 8. Backpressure

*(step 4)*

## 9. Status and data age

*(step 6)*

## 10. Fan-out

*(step 8)*

## 11. Protocol limits

| Limit | Value | Source |
| --- | --- | --- |
| Client frame size | 4096 bytes | `MAX_CLIENT_FRAME_BYTES` |
| Subscription id | 1-32 of `A-Z a-z 0-9 _ -` | `SUB_ID_PATTERN` |
| Types per subscription | 50 (or `"*"`, step 7) | `MAX_TYPES_PER_SUB` |
| Update rate per subscription | at most 4 frames/s (server maximum) | `DEFAULT_RATE_HZ`, env `GW_RATE_HZ` |
| Heartbeat | 15 s (actual value in `hello`); no frame for 2x = offline | `DEFAULT_HEARTBEAT_MS` |

The gateway's env can make these stricter, never looser.
