# Realtime protocol (Stage 9)

*The wire protocol of `services/realtime-gateway`: how a browser (or any client) authenticates, subscribes, and
receives snapshots and throttled updates over WebSocket or Server-Sent Events. Types and codes live in
[`packages/realtime-protocol`](../packages/realtime-protocol/src/index.ts), shared by the gateway and the dashboard.
Each section is filled by the build step that implements it ([plan](plans/stage-9-server-build-plan.md)); the
close-out step checks this document against the package.*

Status: **steps 1-10**. Endpoints, authentication, limits, close codes, and the data frames (`snapshot` then
`update`, over WebSocket and SSE from one core), the channels `aggregates`, `alerts` (§4.5) and `usage` (§4.7),
sequencing, resume and resync (§6), throttling and per-key conflation (§7), backpressure and the slow-client policy
(§8), status, data age and stale data (§9), fan-out over instances (§10), limits (§11).

## 1. Endpoints

| Path | Served by | What |
| --- | --- | --- |
| `POST /v1/realtime/ticket` | query-api (`:8050`) | tenant API key -> short-lived ticket (step 1) |
| `GET /v1/realtime/ws?ticket=` | gateway (`:8120`, `:8121`) | WebSocket upgrade (steps 1, 2) |
| `GET /v1/realtime/sse?ticket=&subs=` | gateway | Server-Sent Events (steps 1, 2, 5) |
| `GET /v1/realtime/status` | gateway | instance and pipeline status, no tenant data (§9.3) |
| `GET /healthz`, `/readyz`, `/metrics`, `/debug/stats` | gateway | operations (step 0); not routed by the edge |

Through the edge (step 8) everything is one origin, `http://localhost:8080`.

## 2. Transports

WebSocket (`/v1/realtime/ws`) and SSE (`/v1/realtime/sse`) carry the same frames, seq, throttling, backpressure and
status; SSE's subscriptions are fixed by the URL and it resumes with `Last-Event-ID` (§4.4, §6.4). WebSocket is the
dashboard's transport; SSE is for read-only embeds and networks that break the Upgrade
([ADR 0037](adr/0037-sse-vs-websocket.md)). Both go through the edge on `/v1/realtime/` (§10, the edge design doc).

## 3. Authentication and limits

Decision and alternatives: [ADR 0034](adr/0034-realtime-auth-tickets.md).

### 3.1 Ticket flow

```text
browser / client                  query-api (:8050)                      gateway (:8120)              Redis (ep-main)
     | POST /v1/realtime/ticket         |                                      |                            |
     | Authorization: Bearer <key> ---->| key -> tenant (ApiKeyGuard, cache)   |                            |
     |                                  | rate: rl:tb:{ticket:<tenant>} -----------------------------------> |
     |<-- 201 {ticket, ws_url, ...} ----| sign {tid, jti, kh, iat, exp, aud}   |                            |
     | GET ws_url?ticket=... (upgrade) ----------------------------------------> checks 1-8 (local)          |
     |                                                                          | SET rt:jti:{jti} NX PX --->|
     |<------------------------------------------- 101 + hello (or 401/403/429/503, no upgrade) |          |
     |                                  |                                      |                            |
     |                       admin-api revokes the key -> config.changed {api_key, deleted}               |
     |<------------------------------------------- close 4010 (every node, every session of that key)     |
```

- **Ticket:** `rt1.<base64url(JSON claims)>.<base64url(HMAC-SHA256)>`, at most 1024 characters. Claims `{ v: 1, tid
  (tenant), jti (random), kh (first 16 hex of sha256(api key)), iat, exp (iat + 30 s), aud: "realtime", kid }`. Opaque
  to clients: never parse it, just pass it back.
- **Single use:** the first handshake that presents a ticket spends it, on whichever node. A second use is `401
  replayed`. After any refusal, and always after a `503`, fetch a new ticket.
- **Why it is in the URL:** browsers cannot set headers on WebSocket or EventSource. A URL may be logged by proxies and
  browsers; a ticket there is harmless because it expires in 30 s, works once, and carries no key material. The
  gateway logs the handshake result and the tenant, never the ticket.
- **Tenant:** taken from the verified ticket, and only from there. A `tenant`, `tenant_id`, `tenantId` or `tid`
  field anywhere in a client frame or in SSE `subs` is refused (`error forbidden`, counted in
  `ep_gw_forbidden_total{reason="client_tenant"}`). The connection stays open; five invalid frames close it (4400).
- **Revocation:** revoking an API key in admin-api closes every open session opened with it, on every gateway node,
  with `4010` (WS) or a final `close` event with `code: 4010` (SSE). A tenant-disabled event does not exist yet
  (Stage 6); when it does, its sessions close with `4003`.
- **Maximum session age:** `GW_MAX_SESSION_AGE_MS` (1 h): `error reauth`, then close `4012`. Reconnect with a new
  ticket; the resume (§6.3) keeps the stream's position.

### 3.2 Handshake checks

In this order (local checks first, Redis last, so refused clients cost no Redis traffic). WebSocket refusals happen
**before** the upgrade: the client sees a plain HTTP response with a JSON body `{ message, reason }`, never an open
socket. SSE validates `subs` first (400 / 403) so a malformed URL does not spend the ticket.

| # | Check | Refusal | `reason` |
| --- | --- | --- | --- |
| 1 | node draining | 503 + `Retry-After` | `draining` |
| 2 | node connection cap `GW_MAX_CONNECTIONS` (5000) | 503 + `Retry-After` | `node_full` |
| 3 | `Origin` in `CORS_ORIGINS` (absent = non-browser client, allowed) | 403 | `origin` |
| 4 | connect rate per client IP `GW_CONNECT_RATE_PER_IP` (10/s, burst 30) | 429 + `Retry-After` | `rate_ip` |
| 5 | ticket signature, key id, audience, expiry, `iat` skew (`TICKET_SKEW_S` 5 s) | 401 | `bad_ticket`, `expired` |
| 6 | reserved tenant (`__probe`) | 403 | `forbidden` |
| 7 | connect rate per tenant `GW_CONNECT_RATE_PER_TENANT` (5/s, burst 20) | 429 + `Retry-After` | `rate_tenant` |
| 8 | open connections per tenant `GW_MAX_CONN_PER_TENANT` (50) | 429 + `Retry-After` | `tenant_connections` |
| 9 | single use (`SET NX` in Redis) | 401 | `replayed` |
|   | Redis does not answer (`TICKET_REPLAY_POLICY=closed`) | 503 + `Retry-After` | `redis_down` |

Caps 2 and 8 count connections being admitted too, so concurrent handshakes cannot overshoot them. Limits 2, 4, 7 and
8 are per gateway node; the ticket issuance rate (query-api, shared Redis) bounds a tenant across all nodes.

### 3.3 Per-connection limits

| Limit | Default (env) | On breach |
| --- | --- | --- |
| Subscriptions per connection | 20 (`GW_MAX_SUBS_PER_CONN`) | `error limit` (the subscription is not added) |
| Client frame size | 4096 bytes (`GW_MAX_CLIENT_FRAME_BYTES`) | close `1009` |
| Client frame rate | 20/s, burst 40 (`GW_CLIENT_MSG_RATE`, `GW_CLIENT_MSG_BURST`) | `error limit` (frame dropped); 3 breaches in 10 s -> close `4008` |
| Invalid frames | 5 per connection | close `4400` |
| Resync requests | one per `GW_RESYNC_MIN_INTERVAL_MS` (2 s) | `error resync_limited` (§6) |
| Session age | 1 h (`GW_MAX_SESSION_AGE_MS`) | `error reauth`, close `4012` |
| Liveness | WS ping every `GW_HEARTBEAT_MS` (15 s); no pong for 2 heartbeats | connection terminated (no close frame) |

### 3.4 What the client does

| Answer | Action |
| --- | --- |
| ticket `401` | the API key is wrong or revoked: stop, ask for a key |
| ticket `429` | wait `Retry-After`, then retry |
| handshake `401`, close `4010` / `4012` | fetch a new ticket, reconnect (`4010`: only if the key is still valid) |
| handshake `403 origin` / `forbidden`, close `4003` | stop, show "no access" |
| handshake `429` / `503`, close `4008` / `1009` / `4400` | back off (honour `Retry-After`), new ticket, reconnect |

## 4. Frames

JSON text frames, types in [`frames.ts`](../packages/realtime-protocol/src/frames.ts). Client frames are validated
strictly by `parseClientFrame`: an unknown type or field, or a wrong value type, is `error bad_request`.

### 4.1 Server -> client

**`hello`**, first frame of every connection:

```json
{ "type": "hello", "protocol": 1, "session": "<128-bit, base64url>", "boot": "<process run id>", "instance": "gw-1",
  "heartbeat_ms": 15000, "max_hz": 4, "server_time": 1765461080000,
  "limits": { "max_subs": 20, "max_types_per_sub": 50, "max_frame_bytes": 4096, "client_msg_rate": 20 } }
```

**`snapshot`**, the first frame of every subscription: every window the gateway keeps for every type in the filter,
oldest first, types in name order.

```json
{ "type": "snapshot", "sub": "s1", "seq": 1, "window": "1m", "metric": "count", "rate_hz": 4, "truncated": false,
  "data": [ { "key": "order.created|1765447200000", "t": "order.created", "ws": 1765447200000, "v": 42, "f": true } ] }
```

**`update`**: the cells that changed since the subscription's previous frame, and the keys that fell out of retention.

```json
{ "type": "update", "sub": "s1", "seq": 7, "data": [ { "key": "order.created|1765447260000", "t": "order.created",
  "ws": 1765447260000, "v": 3, "f": false } ], "remove": ["order.created|1765443600000"] }
```

**Cell** (`WireCell`): one window of one event type.

| Field | Meaning |
| --- | --- |
| `key` | `<type>\|<window_start>`; the start is the part after the **last** `\|` (types may contain `\|`). Stable: updates and removes name it |
| `t` | event type |
| `ws` | window start, epoch ms UTC; the window is `[ws, ws + size)` of the subscription's window spec |
| `v` | the metric's value: `count`, `value_count`, `sum`, `min`, `max`, `avg` (= sum / value_count). `null` when it has no meaning (min / max / avg of a window without values) |
| `f` | final: every partial of the window is final. It changes again only by a late update (allowed lateness, 2 min) |
| `dts` | data timestamp, epoch ms: the newest `emitted_at` of the processor partials behind the cell. Data age = gateway now - `dts` (§9) |

Retention per window spec (`GW_RETAIN_*`): `1m` 60 windows (1 h), `5m_s1m` 60 slides (1 h), `1h` 24 windows. A client
that keeps exactly the snapshot's cells, applies updates by key and deletes `remove` keys has the server's view.

`truncated: true`: the tenant has more event types in this window spec than the gateway keeps
(`GW_MAX_TYPES_PER_TENANT`, 200); types beyond the cap are not tracked.

A snapshot that is not the subscription's first carries `"reason"`: `client` (asked with `resync`), `overflow` (too
much changed while the client was not reading, §8). A snapshot answering a `subscribe` with `resume` that could not
be honored carries `"resumed": false` and the reason (`other_instance`, `expired`, `gap_too_old`, `tenant_mismatch`,
`spec_changed`, `overflow`), §6.

**`resync`** `{ "type": "resync", "sub": "s1", "seq": 12, "reason": "overflow" }`: the server can no longer guarantee
that the client's state is a correct base; a `snapshot` (next seq) follows. The client drops nothing yet and shows the
series as resyncing until the snapshot arrives.

**`resumed`** `{ "type": "resumed", "sub": "s1", "from": 41 }`: a `subscribe` with `resume` was honored. No seq of its
own: the frames after it continue the subscription from `from + 1` (first the frames the client missed, as first
sent, then one `update` with what changed since). No snapshot.

`snapshot`, `update` and `resync` carry `ts`: the gateway's send time (epoch ms) for the clock offset (§9); a frame
replayed on resume keeps its first `ts`.

**`status`**, connection-level (no `sub`): right after `hello`, on every change of `pipeline` or `gateway.draining`,
and every `GW_STATUS_INTERVAL_MS` (5 s). §9.

```json
{ "type": "status", "ts": 1765461080000, "server_time": 1765461080000, "pipeline": "live",
  "watermark_ms": 1765461071000, "last_probe_at": 1765461078500, "last_record_at": 1765461079900,
  "gateway": { "instance": "gw-1", "draining": false }, "freshness": { "p50_s": 0.9, "p99_s": 2.4 } }
```

**`idle`** `{ "type": "idle", "sub": "s1", "since": <ms of its last data frame>, "ts": <ms> }`: once, when no cell of the
subscription changed for `GW_SUB_IDLE_MS` (30 s) while the pipeline is `live`. Cleared by the next `update` (and sent
again after the next quiet period). No seq.

**`pong`** `{ "type": "pong", "ts": <echoed client ts>, "server_time": <ms> }`.

**`error`** `{ "type": "error", "code": "bad_request | forbidden | limit | slow | reauth | resync_limited | internal",
"message": "...", "sub": "<subscription id, when it is about one>" }`. An error never closes the connection by itself;
the close rules are in §3.3.

**`close`** (SSE only) `{ "type": "close", "code": 4010, "reason": "api key revoked" }`, the last event before the
server ends the stream (EventSource has no close code).

**`goaway`** `{ "type": "goaway", "reconnect_after_ms": 4210, "ts": <ms> }` (step 8): this instance is draining
(SIGTERM: a rolling restart, a scale-down). The server closes the connection with `1012` (SSE: the `close` event, then
the stream ends) `reconnect_after_ms` after this frame; each connection gets its own moment, uniform over the drain
window (`GW_DRAIN_MS`, 10 s), so the other instances see a ramp of reconnects instead of all at once. The client keeps
using the connection until it closes, then reconnects through the edge (with `resume`, or `Last-Event-ID`) plus its own
small jitter; the edge no longer routes to the draining instance, so it lands on another one. No seq. Sent after the
grace (`GW_DRAIN_GRACE_MS`, 5 s) in which the edge's health check notices the instance is draining (§10).

### 4.2 Client -> server (WebSocket)

**`subscribe`**

```json
{ "type": "subscribe", "id": "s1", "channel": "aggregates", "metric": "count", "window": "1m",
  "types": ["order.created", "order.paid"], "max_hz": 2 }
```

| Field | Rule |
| --- | --- |
| `id` | 1-32 of `A-Z a-z 0-9 _ -`, unique in the connection (a duplicate is `bad_request`) |
| `channel` | `aggregates` (default); `alerts` (§4.5); `usage` (§4.7) |
| `metric` | `count`, `value_count`, `sum`, `avg`, `min`, `max` |
| `window` | one of the gateway's window specs (`GW_WINDOWS`: `1m`, `5m_s1m`, `1h`) |
| `types` | 1-50 distinct event types, each 1-100 characters; `__total__` for the tenant's total (§4.6); `["*"]` (alone, with `top`) for every type (§4.6). `__other__` is reserved (server only) |
| `top` | optional, an integer 1-20, only with `types: ["*"]` (and `["*"]` only with `top`): the subscription carries the `top` busiest types and `__other__` (§4.6) |
| `max_hz` | optional, > 0: the most update frames per second this subscription wants. Clamped to `[0.2, hello.max_hz]`; the result is `rate_hz` in the snapshot (§7) |
| `resume` | optional, after a reconnect: `{ "session": hello.session, "boot": hello.boot, "seq": <last seq applied> }` of the **previous** connection (§6) |

The answer is the subscription's `snapshot`, `resumed` (or an `error` naming the subscription).

**`resync`** `{ "type": "resync", "sub": "s1" }`: the client saw a gap; the answer is a `snapshot` with the next seq
and `"reason": "client"`. At most one per subscription per `GW_RESYNC_MIN_INTERVAL_MS` (2 s): sooner is
`error resync_limited` (ask again after the interval while the gap is open).

**`unsubscribe`** `{ "type": "unsubscribe", "id": "s1" }` (unknown id: `bad_request`).

**`ping`** `{ "type": "ping", "ts": <optional number> }` -> `pong`.

### 4.3 What "snapshot then updates" guarantees

- The snapshot is the gateway's state at the moment of subscribing, and every later change to a cell of the
  subscription is sent as an update after it, in order (`seq` increases by one per frame of the subscription).
- Values are the merge of the processor's partials (one per events.raw source partition, latest version of each),
  the same merge the rule engine and the Query API use. Once the pipeline is quiet, a cell equals
  `GET /v1/aggregates?source=processor` for the same window (tested end to end).
- Replayed, duplicated or reordered partials never move a value backwards (a partial is replaced only by a higher
  version).
- Updates are throttled and conflated per key (§7): an update carries the **latest** value of every cell that changed
  since the previous update, not every intermediate value.
- A gateway answers subscriptions only after its start replay (readiness `warmup`), so a snapshot is never half built.

### 4.4 SSE mapping

`GET /v1/realtime/sse?ticket=<ticket>&subs=<URL-encoded JSON array of subscribe specs without "type">`. SSE is
one-way, so the subscriptions are fixed per connection (changing them = a new connection), validated exactly like
`subscribe` frames, at most `max_subs` of them. Every server frame is one event: `event: <frame type>`, `data: <the
same JSON as on WebSocket>`, `id: <boot>.<session>.<seq of each subscription, in subs order>` (§6.4). Headers: `text/event-stream`, `Cache-Control: no-cache, no-transform`,
`X-Accel-Buffering: no`; first line `retry: 3000`; a comment `: hb <time>` every heartbeat.

### 4.5 The `alerts` channel (Stage 9 step 7, S9-F7)

`{ "type": "subscribe", "id": "al", "channel": "alerts" }`: the tenant's alert states, live, for the Overview's alert
strip and the Alerts view. `metric`, `window`, `types` and `top` are refused on this channel (`bad_request`); `max_hz`
and `resume` work as for aggregates, and so do seq, resync, backpressure and status (§6-§9).

Source: the rule engine writes one `alerts.changed` record per alert transition in the transaction that commits the
transition (the shard outbox, [rule-engine.md](rule-engine.md#alerts-changed-stage-9)). The topic is compacted on
`tenant|rule_id`, so it holds the latest transition of every rule; a deleted rule leaves a tombstone. The gateway
reads it from the beginning at start (readiness `alerts_warmup`) and keeps the latest alert per rule.

**Snapshot**: the PENDING and FIRING alerts, and the RESOLVED ones whose transition is newer than `recent_ms`
(`GW_ALERT_RECENT_MS`, 1 h), newest first. A rule that never left OK, or whose pending alert was cancelled, is not
listed.

```json
{ "type": "snapshot", "sub": "al", "seq": 1, "ts": 1765461080000, "channel": "alerts", "rate_hz": 4, "recent_ms": 3600000,
  "data": [ { "key": "r_8f2c", "rule_id": "r_8f2c", "rule_name": "orders failing", "alert_id": "r_8f2c:1765447200000",
    "seq": 2, "transition": "FIRING", "state": "FIRING", "window_start": 1765447260000, "window_end": 1765447320000,
    "value": 131, "threshold": 100, "reason": null, "severity": "critical", "occurred_at": 1765447325120 } ] }
```

**Update**: the alerts that changed since the previous frame, the latest per rule (conflated like cells, keyed by
`rule_id`), and `remove`: the rule ids of deleted rules.

| Alert field | Meaning |
| --- | --- |
| `key` | the rule id (one alert per rule at a time) |
| `alert_id` | the episode: `<rule_id>:<window_start of its PENDING>`; a new PENDING starts a new episode |
| `seq` | transition number within the episode (PENDING 1, FIRING 2, RESOLVED 3; PENDING_CANCELLED 2) |
| `transition` | `PENDING`, `PENDING_CANCELLED`, `FIRING`, `RESOLVED` |
| `state` | the state after it: `PENDING`, `FIRING`, `RESOLVED`, or `OK` (a cancelled pending alert: drop it from an active list) |
| `window_start`, `window_end` | the window that caused the transition |
| `value`, `threshold` | the window's value and the threshold crossed; `null` for an absence rule or a transition without a window |
| `reason` | `null` for a transition caused by a window; `rule_disabled` / `rule_changed` when the rule was disabled or edited |
| `occurred_at` | when the rule engine committed it, epoch ms |

Ordering: a record older than the one held (same episode with a lower or equal `seq`, or an episode that started
earlier) is ignored, so a replayed or reordered record never moves an alert back. The channel is a view, not the
history: `GET /v1/alerts/history` is the record of every transition.

### 4.6 `__total__`, `top` and `__other__` (Stage 9 step 7)

- **`__total__`**: a pseudo type, the merge of every type of the tenant in the window (the gateway sums the cells of
  all its tracked types; additive metrics are exact, `min` / `max` are the extremes, `avg` = sum / value_count).
  Subscribe to it like any type: `types: ["__total__"]`, alone or with others.
- **`top`**: `types: ["*"], "top": N` carries the N busiest types. The ranking is by the metric's value in the newest
  **final** `__total__` window (the newest window when none is final yet), descending; a type without a cell in it
  counts 0 for additive metrics and ranks last otherwise; ties by name. The snapshot carries `"top": [...]` (the
  types, in rank order) and their cells. The membership is recomputed on every flush: an update whose membership
  changed carries `"top_changed": true` and the new `"top"`, the cells of the types that entered, and the keys of the
  types that left in `remove`.
- **`__other__`**: with `top` and an additive metric (`count`, `value_count`, `sum`), every window also has an
  `__other__` cell: the sum of the types outside the top. Not sent for `min`, `max`, `avg` (it would not be a
  meaningful sum). A client must not subscribe to `__other__` itself.

```json
{ "type": "update", "sub": "t5", "seq": 9, "top_changed": true, "top": ["order.created", "order.paid", "cart.add"],
  "data": [ { "key": "cart.add|1765447260000", "t": "cart.add", "ws": 1765447260000, "v": 77, "f": true }, ... ],
  "remove": ["page.view|1765447260000"] }
```

### 4.7 The `usage` channel (Stage 9 step 10, S9-F10)

`{ "type": "subscribe", "id": "u", "channel": "usage" }`: the tenant's ingest, per second: how many events
ingest-api accepted, refused for the tenant's rate limit (429) and refused for their payload. Like `alerts`, nothing
to choose but `max_hz` (`metric`, `window`, `types`, `top` are a `bad_request`); the tenant is the ticket's.

Source: ingest-api's daily usage counters (`usage:{tenant}:<yyyymmdd>` on the main Redis, flushed every 100 ms,
S5-F3). Once per second the gateway reads them, with one pipeline of one `HMGET` per tenant that has a usage
subscriber **on this instance** (nothing is read for other tenants), and the difference to the previous read is that
second's sample. The first read of a tenant is only a baseline (no sample); at the UTC day boundary the new day's
counts are the sample; a counter that went down (key reset) counts from 0.

**Snapshot**: the last `window_s` seconds (`GW_USAGE_WINDOW_S`, 120), oldest first.

```json
{ "type": "snapshot", "sub": "u", "seq": 1, "ts": 1765461080000, "channel": "usage", "rate_hz": 4, "window_s": 120,
  "data": [{ "key": "1765461079000", "ts": 1765461079000, "accepted": 812, "rate_limited": 0, "payload_rejected": 1 }] }
```

**Update**: the new seconds since the previous frame (about one per second), and `remove` with the keys of the
seconds that left the window; the same seq, ring, resume and backpressure as the other channels.

| field | meaning |
| --- | --- |
| `key` | the second's start, epoch ms, as a string (updates replace by it) |
| `ts` | the same, as a number |
| `accepted` | events accepted (202) in that second |
| `rate_limited` | events refused by the tenant's rate limit (429) |
| `payload_rejected` | events refused for their payload (400, 413) |

**`null`, never 0, for unknown**: a second the gateway could not read (Redis down) has `null` counts, and so has the
first second after it (no baseline). The chart shows a gap, not a drop to zero. A late poll (event loop lag) folds
more than one second into one sample. The daily totals are `GET /v1/usage` on the Query API.

`GW_USAGE=off` turns the reads off: usage snapshots are then empty. Metrics: `ep_gw_usage_polls_total{result}`,
`ep_gw_usage_tenants`.

## 5. Close codes and error codes

Defined in [`codes.ts`](../packages/realtime-protocol/src/codes.ts). SSE has no close codes: the same code travels in
the last event, `close` `{ code, reason }`, before the stream ends.

| Code | Name | Meaning | Client action |
| --- | --- | --- | --- |
| 1000 | normal | normal close | reconnect if still needed |
| 1001 | going away | not sent by this server (step 8 closes a drain with 1012); a proxy may send it | reconnect |
| 1009 | too big | a client frame exceeded `MAX_CLIENT_FRAME_BYTES` (4096) | fix the client; backoff, then reconnect |
| 1012 | service restart | drain on SIGTERM, at the moment `goaway` announced | reconnect (with resume), small jitter |
| 4001 | unauthorized | session no longer valid. A bad ticket is refused before the upgrade with HTTP 401 | new ticket, then reconnect |
| 4003 | forbidden | authenticated but not allowed (tenant disabled) | stop, show "no access" |
| 4008 | policy | a limit or policy was broken (frame rate, abuse) | backoff, then reconnect |
| 4009 | slow | the client did not read fast enough for too long (§8) | backoff, then reconnect, no faster |
| 4010 | revoked | the API key behind the ticket was revoked | new ticket (with a valid key) |
| 4012 | reauth | the session reached its maximum age | new ticket, reconnect (resume applies) |
| 4400 | protocol error | repeated malformed frames | backoff, fix the client |

`error` frame codes: `bad_request`, `forbidden`, `limit`, `slow`, `reauth`, `resync_limited`, `internal`.

The client action per close code is one function, `closeAction(code)`, in the package.

## 6. Sequencing, resume and resync

Code: [`sequence.ts`](../packages/realtime-protocol/src/sequence.ts) (client side, shared with the dashboard),
[`subscriptions.ts`](../services/realtime-gateway/src/core/subscriptions.ts) and
[`resume.ts`](../services/realtime-gateway/src/core/resume.ts) (gateway).

### 6.1 Sequence numbers

Per subscription, `seq` starts at 1 with the snapshot and increases by exactly 1 per frame of the subscription:
`snapshot`, `update`, `resync` alike. `resumed`, `error`, `pong` carry none. A client keeps the last seq it applied
per subscription, and uses `SeqTracker` from the package for the rule:

| Frame | Action |
| --- | --- |
| `snapshot` | always a new base: replace the subscription's cells, `last = seq` |
| `resync` | `last = seq`, resyncing until the snapshot that follows |
| `update`, `seq = last + 1` | apply |
| `update`, `seq <= last` | duplicate (a replay overlapping what was applied): ignore |
| `update`, `seq > last + 1` | **gap**: do not apply; send `resync`; show the series as resyncing |
| `update` while resyncing | ignore: it has no base |

Over a single healthy connection there are no gaps (TCP is ordered and lossless); a gap means a bug or a lossy
middlebox, and the resync repairs it.

```
client                              gateway
  |  subscribe s1                     |
  |<------------- snapshot seq 1 -----|
  |<------------- update   seq 2 -----|
  |        x---- update   seq 3 -----|   (lost)
  |<------------- update   seq 4 -----|   gap: 4 > 2 + 1, not applied
  |  resync s1 ---------------------->|
  |<------------- update   seq 5 -----|   ignored (resyncing)
  |<-- snapshot seq 6 reason client --|   new base
  |<------------- update   seq 7 -----|
```

### 6.2 Resync

- **Client:** `resync {sub}` (above), rate limited per subscription.
- **Server:** `resync {sub, seq, reason}` immediately followed by a `snapshot` (`reason` the same) when the server
  cannot guarantee the client's state: today `overflow` (more than `GW_PENDING_MAX_CELLS` cells changed while the
  connection was paused, §8). Counted in `ep_gw_resyncs_total{reason}` (client resyncs too).

### 6.3 Resume after a reconnect

When a connection ends (network loss, a 4009, a 4012 reauth, a normal close), its subscriptions are kept
**detached** for `GW_RESUME_TTL_MS` (30 s): still in their groups, updates merged latest per key into a pending map,
and the last `GW_RESUME_FRAMES` (64) frames of each subscription kept as sent (also bounded to `GW_RESUME_RING_BYTES`
per subscription). Not kept after a revocation (4010), an unauthorized (4001), policy (4008) or protocol (4400) close,
nor while the gateway drains.

The client reconnects with a **new ticket** and sends every `subscribe` again, with `resume` =
`{ session, boot }` of the previous `hello` and the last seq it applied. The decision, per subscription:

| Condition | Answer |
| --- | --- |
| `boot` is not this process's | `snapshot` `resumed:false, reason:"other_instance"` |
| session not held (never, TTL over, or evicted for memory) | `snapshot` ... `"expired"` |
| session held, but of another tenant than the new ticket's | `snapshot` ... `"tenant_mismatch"` (the held session is left alone) |
| no subscription with that id, or another window / metric / types | `snapshot` ... `"spec_changed"` |
| more than `GW_PENDING_MAX_CELLS` changed while detached | `snapshot` ... `"overflow"` |
| `seq` older than the kept frames, or newer than the last sent | `snapshot` ... `"gap_too_old"` |
| otherwise | `resumed {from: seq}`, the kept frames with seq > `seq` exactly as first sent, then one `update` with what changed while detached |

A failed resume costs only a snapshot, with the seq starting again at 1. The tenant always comes from the new ticket:
a session id seen by someone else never gives access across tenants.

```
client                                gateway (boot B)
  |<-- hello session S, boot B --------|
  |<-- snapshot s1 seq 1 ... update 40 |
  |      x  (network lost; client applied up to 40, the gateway sent 41, 42)
  |                                    |   S detached: frames 41, 42 kept, later changes pending
  |  new ticket, connect ------------->|
  |<-- hello session S2, boot B -------|
  |  subscribe s1 resume {S, B, 40} -->|
  |<-- resumed s1 from 40 -------------|
  |<-- update seq 41, update seq 42 ---|   replay
  |<-- update seq 43 ------------------|   what changed while away
```

Reconnecting to **another instance** (the boot differs): `snapshot resumed:false reason "other_instance"`, seq 1.
Resumes are counted in `ep_gw_resumes_total{transport, result}` (`resumed` or the reason).

Memory: all detached sessions together are bounded by `GW_RESUME_MAX_BYTES` (64 MB, kept frames plus pending); above
it the oldest are dropped first (`ep_gw_resume_evictions_total{reason="bytes"}`, `reason="ttl"` for expiries;
`ep_gw_detached_sessions`, `ep_gw_detached_bytes`). `GW_RESUME=off` keeps nothing.

### 6.4 Resume over SSE

SSE has `EventSource`'s own reconnect: same URL (with the ticket that was already used), cookies, and
`Last-Event-ID`. So:

- Every SSE response sets the cookie **`ep_rt`**: signed with the ticket keys, `{aud: "realtime-session", tid, kh,
  jti: session, iat: time of the first ticket, exp}`, `HttpOnly; SameSite=Strict; Path=/v1/realtime`, `Secure` when
  `GW_COOKIE_SECURE=1` (default in production). Sliding: re-issued on every connect, `exp` = now +
  `GW_SSE_SESSION_TTL_S` (15 min), never past `GW_MAX_SESSION_AGE_MS` from the first ticket. The cookie needs the page
  and the gateway on the same site (through the edge, or the Vite proxy in development).
- Every event has `id: <boot>.<session>.<seq1>,<seq2>,...`: the seq of every subscription in `subs` order (a replayed
  frame carries its own seq), so `Last-Event-ID` describes all of them.
- On a request with a **valid cookie** the used ticket is ignored: the cookie authenticates (the tenant is the
  cookie's), and `Last-Event-ID` is applied as `resume` to each subscription (§6.3 rules), when its session is the
  cookie's own and it has one seq per subscription.
- No cookie, or an expired one: **401** (the used ticket fails the single-use check). The client gets a new ticket
  and opens a new `EventSource` with `&last_event_id=<the last id it saw>` in the URL, which resumes the same way.

```
browser (EventSource)                    gateway
  |  GET sse?ticket=T&subs=... --------->|
  |<-- 200, Set-Cookie ep_rt=... --------|
  |<-- id: B.S.1,1  event: snapshot x2 --|
  |<-- id: B.S.2,1  event: update -------|
  |      x  (connection lost)            |   S detached
  |  GET sse?ticket=T (used) ------------>|
  |      Cookie: ep_rt   Last-Event-ID: B.S.2,1
  |<-- 200, Set-Cookie (renewed) --------|
  |<-- event: resumed (a), resumed (b) --|
  |<-- id: B.S2.3,2  event: update ------|
```

## 7. Throttling and conflation

**Rate.** A subscription gets at most `rate_hz` update frames per second. `rate_hz` is in its `snapshot`: the
client's `max_hz` clamped to `[0.2, hello.max_hz]`, or `hello.max_hz` (default **4**) without one. A request above the
server maximum is not an error; the snapshot says what was granted. `rate_hz: 0` means an unthrottled gateway (dev
and experiments only; refused in production): one update per change.

**Conflation.** Between two frames the gateway keeps, per cell key, only the newest value. A window that changed 50
times in 250 ms is sent once, with its value at the moment the frame is built. Cells never go backwards: a cell is
only ever replaced by a higher version. Keys that fall out of retention in the meantime are in `remove`; a key that
comes back before the frame is sent is only in `data`.

**Guarantee (frontend hand-off).** At most `rate_hz` update frames per subscription per second, each carrying the
latest state of every key changed since the previous frame; nothing is lost: once changes stop, the next frame (at
most `1 / rate_hz` s later) brings every key to the gateway's current state. Frames are spread over the period (each
subscription group has a random phase), so a page with many subscriptions does not get them all on the same tick.

**Why this is right for a dashboard and wrong for an audit log.** A chart shows the current value of each window;
the 49 intermediate values of a busy window would be drawn and immediately overdrawn, costing bytes, parse time and
render frames for nothing a person can see. An audit log needs every transition, and conflation would silently drop
them. That is why the alerts channel (step 7) conflates per **alert** (the latest state of each alert, never merged
with another alert), and why history (every transition, every window) comes from the Query API, not from the stream.

**Sharing.** Subscriptions of one tenant with the same window spec, metric, set of types and rate share their pending
changes and get the same frames (each with its own `seq`). This is invisible to clients, except that two such
subscriptions always receive identical data.

**Bounded frames (step 9).** An update frame carries at most `GW_MAX_CELLS_PER_FRAME` cells (500). A bigger change
(a backfill, a burst over many windows) goes out over the subscription's next frames, in key order, still at most
`rate_hz` frames a second; a key that changes again before its turn is sent once, with the newest value. After a
pause (backpressure, §8) or a resume (§6.3), what was missed goes out in frames of that size back to back, `seq`
contiguous. `top` and `alerts` frames are bounded by N and by the rule count and are not split.

**Numbers on the wire.** `avg` is rounded to 6 significant digits (no `0.30000000000000004`); counts, sums, min and max
are sent as computed.

**Serialize once.** Frames of subscriptions that share a group are byte-identical but for `sub`, `seq` and `ts`: the
gateway serializes the body once per frame and shares it; snapshots of one view are serialized once until the next
change of it. Nothing a client can see changes; 1,000 dashboards of one view cost one serialization per frame, plus
1,000 socket writes.

**Guaranteed input rate (frontend hand-off).** The update rate to the browser does not depend on the input rate:
measured with 100x the steady input (20,000 records/s for 30 s, `docs/generated/realtime-flood.json`), no
subscription got more than 4 frames in any second. What grows with the input is the frame size (more keys changed per
period), up to `GW_MAX_CELLS_PER_FRAME`. Budgets and measurements: [perf-budget.md](perf-budget.md).

See [ADR 0035](adr/0035-throttle-rate-and-conflation.md) for the 4 Hz default and the scheduler design.

## 8. Backpressure

The gateway never waits for a client. It watches, per connection, the bytes it has queued for the client and not yet
written to the socket (WebSocket `bufferedAmount`, SSE `res.writableLength`). All subscriptions of a connection share
it.

```
SENDING --queued > HIGH (1 MB)--> PAUSED --queued < LOW (256 KB)--> SENDING: one update per subscription with
                                                                    everything it missed (latest value per key)
PAUSED  --paused > 10 s---------> error "slow", close 4009 (terminated 2 s later if the close does not complete)
any     --queued > HARD (4 MB)--> connection terminated (no close frame: the buffer is already full)
node    --queued over all connections > GW_TOTAL_BUFFER_MAX (256 MB)--> the largest buffers are closed first (4009)
```

What the client sees:

- **A short stall** (a busy main thread, a slow network for a few seconds): nothing is lost. After it the client gets,
  per subscription, one `update` with the current value of every cell that changed while it was paused (`seq` goes
  on by one: no gap). If too much changed (more than `GW_PENDING_MAX_CELLS` cells, for example many windows rolled
  over), it gets a `resync` and a fresh `snapshot` with `reason: "overflow"` instead (§6.2).
- **A subscribe while paused** is answered (`snapshot`) once the connection is below LOW again.
- **A long stall**: `error` `{ "code": "slow" }`, then close **4009**. Reconnect with the normal backoff (§3.4), never
  faster: a client that cannot keep up and reconnects at once will be slow again. A tab in the background is the usual
  cause; ask for less (`max_hz`, fewer types) if it happens in the foreground.
- **No close frame at all** (the connection just ends): the buffer hit the hard cap. Same handling as 4009.

The thresholds are per gateway (`GW_BUFFER_*`, `GW_SLOW_GRACE_MS`); the numbers above are the defaults.

## 9. Status and data age

Code: [`status.ts`](../packages/realtime-protocol/src/status.ts) (client rules: `uiState`, `ClockOffset`, shared with
the dashboard), [`pipeline-status.ts`](../services/realtime-gateway/src/state/pipeline-status.ts) and
[`status.ts`](../services/realtime-gateway/src/core/status.ts) (gateway).

The UI must tell apart "live", "no new data", "the pipeline is stalled" and "the gateway is gone", and never draw a
flat line for data that simply stopped coming.

### 9.1 Pipeline status

The query-api freshness prober posts a marker event every 5 s as the reserved tenant `__probe`; the processor
aggregates it like any event, so a `__probe` aggregate keeps reaching the gateway only while ingest, Kafka and the
processor all work. Each gateway derives, from what it reads itself:

| `pipeline` | Condition (first match) | Meaning |
| --- | --- | --- |
| `lagging` | warm-up not done, or the gateway's own consumer lag >= `GW_PIPELINE_LAG_MAX` (1000 records) | values are late because of this gateway |
| `unknown` | no probe aggregate since start | the gateway cannot tell (prober off: `FRESHNESS_PROBE=false`). Never `live` without a probe |
| `stalled` | newest probe aggregate older than `GW_PIPELINE_STALE_MS` (15 s) | ingest, Kafka or the processor stopped: values are not moving |
| `live` | otherwise | |

Other `status` fields: `watermark_ms` (min over the active source partitions, those with a record in the last 5 min,
of the newest event-time watermark the processor stamped; an idle partition holds nothing that can be late),
`last_probe_at`, `last_record_at` (newest `emitted_at` of any tenant), `gateway.draining` (reconnect soon, step 8),
`freshness` (the prober's end-to-end p50 / p99 of the processor path, seconds, fetched from query-api every 10 s;
`null` when query-api is unreachable or the prober is off: never an old number shown as current).

### 9.2 What the client derives

- **Clock:** `ClockOffset.observe(frame.ts or server_time, localReceivedAt)` on every frame that has one; gateway now =
  local now + offset.
- **Data age** of a series = gateway now - its newest `dts`.
- **Offline:** no frame of any kind (data, status, pong, heartbeat: WS ping or SSE comment) for 2 x
  `hello.heartbeat_ms`. Heartbeats and the 5 s `status` keep coming when there is no data, so silence means the
  connection is dead, not that the tenant is quiet.
- **Stale:** data age > 2 x the 5 s freshness SLO while the pipeline is `live` and the series is not `idle`.

`uiState(...)` in the package implements it, first match:

| State | Condition | The UI shows |
| --- | --- | --- |
| `offline` | no frame for 2 x heartbeat | "Reconnecting...", values greyed with their age; reconnect with backoff and resume (§6) |
| `unknown` | no `status` yet, or `pipeline: unknown` | values without a live badge, "status unknown" |
| `stalled` | `pipeline: stalled` | "Pipeline stalled since <last_probe_at>", values greyed, the line stops (no flat extension) |
| `lagging` | `pipeline: lagging` | "Catching up", values shown with their age |
| `no_new_data` | `live` and the series got `idle` | "No new events since <since>": a quiet tenant, not a failure |
| `stale` | `live`, data age > 10 s, not idle | the series' age in amber |
| `live` | otherwise | live badge, data age |

```
client                           gateway                      pipeline
  |<-- hello, status live ---------|                             |
  |<-- update (dts=t1) ------------|<---- aggregates ------------|
  |<-- status live (every 5 s) ----|                             x  processor stops
  |<-- status live ----------------|   probe age 10 s, 15 s ...  |
  |<-- status stalled -------------|   > GW_PIPELINE_STALE_MS    |
  |    (heartbeats go on: online, stalled)                       |  processor back
  |<-- status live ----------------|<---- probe aggregate -------|
  |<-- update (dts=t2) ------------|<---- held events -----------|
```

### 9.3 `GET /v1/realtime/status`

On every gateway, no auth, no tenant data (edge health checks, the demo script, the tests):

```json
{ "instance": "gw-1", "boot": "1e15a0e1d7e1", "ready": true, "draining": false, "pipeline": "live",
  "watermark_ms": 1765461071000, "last_probe_at": 1765461078500, "connections": 12,
  "warmup_done_at": "2026-12-12T03:13:59.681Z", "freshness": { "p50_s": 0.9, "p99_s": 2.4 } }
```

Metrics: `ep_gw_pipeline_status{status}` (1 for the current one), `ep_gw_probe_age_seconds`,
`ep_gw_data_age_seconds`, `ep_gw_status_broadcasts_total{cause}`, `ep_gw_idle_frames_total`,
`ep_gw_freshness_fetches_total{result}`. Alert `GatewayPipelineStalled` (stalled for 1 m).

## 10. Fan-out

Every gateway instance reads **all** partitions of `aggregates.out` and `alerts.changed` with its own reader and holds
the whole state ([ADR 0036](adr/0036-gateway-fan-out.md)). Any instance can serve any tenant, so the edge balances
connections freely (least request) and a client that reconnects lands anywhere. Nothing is shared between instances
except Kafka and Redis (single-use tickets). What that costs, measured by `make realtime-fanout`
([report](generated/realtime-fanout.json)): 300,000 aggregate records (200 tenants x 25 types x 60 one-minute
windows) on a 6-partition topic, then 1, 2 and 4 gateways started at once on it, all on one laptop. During the live
phase about 1,800 records a second were written.

| Instances | Warm-up per instance (avg / max) | Read at warm-up, per instance / broker total | State cells per instance | RSS / heap per instance | Live read per instance / broker total |
| --- | --- | --- | --- | --- | --- |
| 1 | 3.7 s | 33.5 MB / 33.5 MB | 300,000 | 474 MB / 227 MB | 212 KB/s / 212 KB/s |
| 2 | 4.7 s / 4.8 s | 37.6 MB / 75.3 MB | 300,000 | 475 MB / 216 MB | 217 KB/s / 434 KB/s |
| 4 | 6.0 s / 6.1 s | 41.9 MB / 167.5 MB | 300,000 | 496 MB / 235 MB | 211 KB/s / 845 KB/s |

- **Broker egress is linear in the instance count**, at warm-up and live: every instance reads every byte. (The warm-up
  bytes per instance grow from row to row because each run's live phase adds about 4 MB to the same topic.)
- **Memory is the full state on every instance**: about 750 bytes of heap per cell, about 0.5 GB RSS for 300,000
  cells, whatever the instance count. Adding instances adds connection capacity, not state capacity.
- **Warm-up time grows with instances started together** (3.7 s alone, 6 s with four). On one host they share the
  CPU and the broker; in a cluster a rolling restart starts one at a time.
- Readiness waits for the warm-up, so a starting instance takes no connections until it holds everything (tested
  through the edge).

When to change it: the [ADR](adr/0036-gateway-fan-out.md) lists the thresholds (state per instance, broker egress) and
the alternatives (tenant-sharded gateway pools, a per-tenant bus).

## 11. Protocol limits

| Limit | Value | Source |
| --- | --- | --- |
| Client frame size | 4096 bytes | `MAX_CLIENT_FRAME_BYTES` |
| Subscription id | 1-32 of `A-Z a-z 0-9 _ -` | `SUB_ID_PATTERN` |
| Types per subscription | 50 (or `"*"`, step 7) | `MAX_TYPES_PER_SUB` |
| Update rate per subscription | at most 4 frames/s (server maximum) | `DEFAULT_RATE_HZ`, env `GW_RATE_HZ` |
| Cells per update frame | 500 (a bigger change is split over the next frames) | env `GW_MAX_CELLS_PER_FRAME` |
| Heartbeat | 15 s (actual value in `hello`); no frame for 2x = offline | `DEFAULT_HEARTBEAT_MS` |

The gateway's env can make these stricter, never looser.
