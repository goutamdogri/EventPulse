# EventPulse Ingest API Contract

*Current as of Stage 4 step 9 (S3-F1: idempotent ingest, S3-F7: Avro on events.raw, S3-F8: time fields, S3-F4: tenant config admin API, S4-F8: the query API and freshness, S4-F9: events stored in ClickHouse only). Each stage that changes a guarantee updates this file.*

## `POST /v1/events`

### Request

- Header `Authorization: Bearer <api key>`. The tenant comes from the key, never from the body.
- Optional header `x-request-id`: up to 128 characters from `A-Z a-z 0-9 . _ : -`. It is copied to the Kafka record for tracing. Missing or invalid values are replaced by a generated UUID.
- Optional header `Idempotency-Key` (Stage 3): 1 to 255 printable ASCII characters, no spaces. Identifies one logical request; send the same key on every retry of it. Without the header, the body's `event_id` is the key. See "Idempotency" below.
- JSON body, at most `BODY_LIMIT` (default 64 KB):

| Field | Type | Rule |
| --- | --- | --- |
| `event_id` | string | UUID. The client generates it and reuses it on every retry of the same event. |
| `type` | string | 1 to 100 characters |
| `occurred_at` | string | RFC 3339 date-time **with a zone** (`Z` or `±hh:mm`). Normalized to UTC, kept to the millisecond. Must be within 300 s ahead / 365 days behind the server time. See "Time fields". |
| `schema_version` | integer | ≥ 1 |
| `payload` | object | JSON object (not an array) |

### Responses

| Status | Meaning |
| --- | --- |
| **202** `{ "event_id": "..." }` | The event is **durably appended to the replicated log** (`events.raw`) under the configured acks policy. See below. With header `Idempotent-Replayed: true`: this key was already accepted; this is the **original** result and nothing new was written. |
| 400 | Body failed validation, is not valid JSON, `Idempotency-Key` is invalid, or the event does not fit the registered schema. Nothing was written. |
| 401 | Missing or unknown API key. Nothing was written. |
| 409 + `Retry-After` | `reason: "idempotency_in_progress"`: a request with the same key and the same payload is still being written. Nothing new was written. Retry after `Retry-After` seconds with the same key. |
| 413 | Body larger than the tenant's `max_payload_bytes` (S5-F1; never above `BODY_LIMIT`): by `Content-Length` before the body is read, or while a chunked body streams. Body `{ statusCode: 413, error: "payload_too_large", message, max_payload_bytes }`; the connection is closed. An event larger than the batch byte cap is also 413 `payload_too_large` (`reason: "batch_byte_cap"`). Never retry. |
| 429 + `Retry-After` + `RateLimit-*` | The tenant is over its rate limit (S5-F1/F3, token bucket: `rate_per_s` + `burst`, set through the admin API). Checked after authentication and before the body is read; nothing was written. See [Rate limits](#rate-limits-s5-f1-s5-f3). |
| 429 `too_many_inflight` + `Retry-After: 1` | S5-F10: the tenant already has `max_inflight` requests in flight on this node (its requests are slow, e.g. Kafka backpressure). Body `{ statusCode: 429, error: "too_many_inflight", reason: "inflight", message, max_inflight }`. Nothing was written. |
| 422 | `reason: "idempotency_key_reused"`: this key was already used with a **different** payload. Nothing was written. This is a client bug (a key reused for another request): do not retry, fix the key. `reason: "occurred_at_in_future"` / `"occurred_at_too_old"` (S3-F8): `occurred_at` is outside the clock-skew bounds; nothing was written and the idempotency key is NOT used, so the corrected event can be sent with the same `event_id`. Fix the client clock; do not retry as is. |
| 500 | Unexpected error (a bug). The event **may or may not** have been written. |
| 503 + `Retry-After` | Kafka unavailable, or the ingest queue is full. Body: `{ statusCode: 503, error, message, reason }` with `reason` = `kafka_unavailable`, `overloaded`, `shutting_down`, `idempotency_unavailable` (Redis down and `IDEM_FAILURE_POLICY=closed`) or `schema_unavailable` (the API has not found its writer schema id yet: registry unreachable at startup, or the schema is not registered). The event **may or may not** have been written (a timed-out or failed batch can be partly in the log). |

### 503 in detail (S2-F5)

- `reason: "kafka_unavailable"`: Kafka cannot take the write now (all brokers down, fewer in-sync replicas than `min.insync.replicas`, send timeout, circuit breaker open). After `KAFKA_BREAKER_FAILURES` failed sends the API answers immediately instead of waiting for the send timeout, and probes Kafka again after `KAFKA_BREAKER_COOLDOWN_MS`. The API needs no restart when Kafka returns.
- `reason: "overloaded"`: the in-memory ingest queue is full (`BATCH_MAX_QUEUE` messages or `BATCH_MAX_QUEUE_BYTES`) while Kafka may be healthy.
- `reason: "shutting_down"`: this instance received SIGTERM and is draining its queue; retry (another instance, or this one after its restart).
- `Retry-After: RETRY_AFTER_S` seconds (default 1).
- A request never waits longer than the queue wait plus `KAFKA_SEND_TIMEOUT_MS` (default 5 s).
- Readiness `GET /readyz` is 200 only when the producer is connected, a background Kafka health check (every `KAFKA_HEALTH_INTERVAL_MS`, default 2 s: every partition has a leader and enough in-sync replicas for `acks=all`) passed recently, and the breaker is closed. It follows Kafka in both directions without needing any traffic. Liveness `GET /healthz` stays 200.

## Idempotency (S3-F1)

The same `(tenant, Idempotency-Key or event_id)` accepted repeatedly produces **one** logical event.

| Situation | Response |
| --- | --- |
| First time the key is seen | Written, **202** |
| Same key, same payload, original still in progress | **409** + `Retry-After` (no waiting on the server side: the client already retries) |
| Same key, same payload, original completed | **202** with the original `event_id` and `Idempotent-Replayed: true`, nothing written |
| Same key, different payload | **422** `idempotency_key_reused`, nothing written |
| Key older than the dedup window (`IDEM_TTL_S`, default 1 h) | Treated as new: written again. The sink's `(tenant_id, event_id)` key still keeps one stored row. |

- **Scope:** keys are per tenant (the tenant from the API key). Two tenants can use the same key.
- **"Same payload"** is decided by a sha256 of the **canonical** event (`event_id`, `type`, `occurred_at`, `schema_version`, `payload`): object key order, whitespace, number formatting (`1.0` = `1`) and Unicode normalization do not matter; array order does. `occurred_at` is compared as an instant (`+02:00` and `Z` forms of the same time are equal; sub-millisecond digits are ignored).
- **A header key and the `event_id` key are different keys.** Use one or the other consistently for an event.
- **In progress** lasts at most `IDEM_INFLIGHT_TTL_S` (default 30 s). If the API instance died while writing, the key frees itself after that.

### What idempotency does NOT promise (by design; the sink is the source of truth)

- **API dies after writing, before recording the key as done:** retries get 409 for up to `IDEM_INFLIGHT_TTL_S`, then the next retry writes a **second copy** to Kafka. The sink stores one row and counts the duplicate.
- **Ambiguous write failure** (503 after a send timeout: Kafka may have the event): the key is released, so the retry writes again; the sink stores one row.
- **Redis unavailable:** with `IDEM_FAILURE_POLICY=open` (default) events are accepted **without** API-level dedup (counted as `fail_open`); duplicates reach Kafka and the sink absorbs them. With `closed`, the API answers 503 `idempotency_unavailable` until Redis is back. A dead Redis costs a request at most `REDIS_COMMAND_TIMEOUT_MS` (50 ms); after `IDEM_BREAKER_FAILURES` failures, nothing.
- **Redis flushed or restarted:** the window starts again from empty. Correctness of stored data never depends on Redis.
- `/readyz` does not include Redis (with the default policy the API works without it).

Metrics: `ep_idem_requests_total{result}` (`new`, `replayed`, `in_progress`, `payload_mismatch`, `fail_open`, `fail_closed`, `disabled`), `ep_idem_complete_failures_total`, `ep_idem_redis_latency_seconds`, `ep_idem_redis_errors_total`; `/debug/stats` section `idempotency`.

## Time fields (S3-F8)

Every stored event has three times:

| Field | Set by | Rule |
| --- | --- | --- |
| `occurred_at` | the client (event time) | See the rules below. |
| `received_at` | the API (server clock) | Set when the request is handled. **Never** taken from the client. It travels inside the record (Avro value, and a header), so retry tiers and DLQ replays **keep the original `received_at`**: a replayed event does not look new. |
| `stored_at` | the sink | Postgres commit time. |

Rules for `occurred_at`:

- It must be an RFC 3339 date-time with a zone. A time without a zone is a **400**, because it would be read as the API host's local time.
- It is normalized to UTC: `2026-11-28T11:30:00+02:30` is stored as `2026-11-28T09:00:00.000Z`.
- **Precision: milliseconds.** More fractional digits are accepted and **truncated, never rounded**: `09:00:00.123999Z` is stored as `09:00:00.123Z`. JavaScript `Date` and Avro `timestamp-millis` cannot hold more.
- The normalized value is what is hashed for idempotency. The same instant written in two zone offsets is therefore the same event content.

What the differences between the three times mean:

| Difference | Meaning | Metrics |
| --- | --- | --- |
| `received_at - occurred_at` | lateness of the client: offline buffering, a mobile app sending hours later | `ep_event_lateness_seconds` at the API (`ep_sink_lateness_seconds` at the sink until S4-F9; in storage: `received_at - occurred_at` of `events_raw`) |
| `inserted_at - received_at` (ClickHouse `events_raw`; `stored_at` in the Stage 1-3 Postgres table) | delay of the pipeline | `ep_ch_sink_ingest_to_stored_seconds` (`ep_event_freshness_seconds` until S4-F9) |

### Clock-skew bounds (422)

| Condition | Response |
| --- | --- |
| `occurred_at` more than `OCCURRED_AT_MAX_FUTURE_S` (300 s) **after** `received_at` | **422** `occurred_at_in_future`: the client clock is ahead. |
| `occurred_at` more than `OCCURRED_AT_MAX_PAST_DAYS` (365 days) **before** `received_at` | **422** `occurred_at_too_old`: the clock is broken (1970, unset device clocks). |

- Both limits are inclusive: exactly 300 s ahead, or exactly 365 days old, is accepted.
- Rejections are counted in `ep_event_rejected_total{reason="future|too_old"}`.
- An accepted event ahead of the server (within the bound) is counted in `ep_event_ahead_total`.
- The bounds are checked **only at the API**, against `received_at`. The sink stores whatever it gets, so an old record replayed a year later, or one that waited on a retry tier, is still stored.

### Late and out-of-order events are stored correctly

- **Arrival order never changes what is stored.** Events are stored as a set keyed by `(tenant_id, event_id)`: shuffled, delayed by minutes, hours or a day, retried after newer events, or replayed from the DLQ.
- **Order, lateness and duplicates are invisible in storage.** Both `occurred_at` and `received_at` are kept exactly. This is proven by a property test over 1,000+ random cases against a reference model, and end to end through the pipeline.
- **Query by event time with `occurred_at`.** It is indexed per tenant: `events_tenant_time_idx (tenant_id, occurred_at)`.
- **The one order-dependent case:** the same `(tenant, event_id)` sent with **different content**, which is a client bug. The first copy committed wins, and later ones are counted as conflicts, never overwritten. Within the dedup window the API already rejects it with 422 `idempotency_key_reused`.

## Wire format on `events.raw` (S3-F7)

The HTTP body is unchanged (JSON). What the API writes to Kafka changed:

- **Value:** Avro, Confluent wire format (`0x00` + 4-byte schema id + Avro binary), schema `schemas/events/vN.avsc`, subject `events.raw-value`, compatibility `FULL_TRANSITIVE`. Header `content-type: application/vnd.eventpulse.event+avro`. `SERIALIZATION=json` restores the Stage 2 JSON value (`application/vnd.eventpulse.event+json`).
- **Precision:** `occurred_at` and `received_at` travel as epoch milliseconds; digits below the millisecond are not kept.
- **Payload:** carried exactly as sent, as JSON text.
- **Readiness:** `/readyz` includes `schema`: 503 until the API has found its writer schema id. After that a registry outage does not affect the API.

## What 202 means now

**Stage 1:** 202 meant "committed to Postgres".

**Stage 2:** 202 means **"appended to `events.raw` and acknowledged by Kafka under the configured acks policy"**. With the defaults (`KAFKA_ACKS=-1`, topic `min.insync.replicas=2`, replication factor 3) the record is on the partition leader **and at least one other in-sync replica** before the API answers. One broker can die without losing an acknowledged event.

If the server runs with weaker settings for an experiment, 202 promises less:

| `KAFKA_ACKS` | 202 means | Lost if |
| --- | --- | --- |
| `-1` (all, default) | on ≥ `min.insync.replicas` (2) replicas | 2+ replicas fail before the data is copied further |
| `1` | on the leader only | the leader dies before followers copied it |
| `0` | handed to the client library, no broker ack | anything goes wrong |

### What 202 no longer promises

- **The event is not necessarily queryable yet.** It reaches ClickHouse `events_raw` later, when the `sink-clickhouse` consumer group stores it (S4-F1; until S4-F9 the `sink-postgres` group stored it in Postgres). Visibility is **eventual**.
- Target: visible within **5 seconds** of the 202 under normal load. The raw layer's freshness is `inserted_at - received_at` (metric `ep_ch_sink_ingest_to_stored_seconds`); the end-to-end freshness through the query API is defined in the query API section (S4-F8). During a ClickHouse outage or slowdown, ingestion keeps accepting events and the delay grows (consumer lag).
- **No ordering guarantee across tenants.** Events of one tenant go to one partition (key = `tenant_id`), so they keep their append order in the log; this is not yet carried through to queries.
- **Deduplication has two layers.** The API dedups within the window (above). Whatever gets past it is absorbed at the sink: the key is `(tenant_id, event_id)` (`ON CONFLICT (tenant_id, event_id) DO NOTHING`), so ids are scoped to your tenant, the first stored copy wins, and a resend with **different content** under the same id that reaches the sink (window expired, Redis lost) is ignored and counted as a conflict.

## Rate limits (S5-F1, S5-F3)

Every authenticated `POST /v1/events` costs **1 token** from its tenant's bucket (`rate_per_s` sustained, `burst`
at once), shared by every ingest node. The check runs before the body is read, so these also spend a token:
requests later refused with 400 / 409 / 422, and **idempotent replays** (`Idempotent-Replayed: true`). 401 and 413
cost nothing.

**429** (the tenant's policy; nothing was written):

```
HTTP/1.1 429 Too Many Requests
Retry-After: 1                  ceil(retry_after_ms / 1000), at least 1 (delta-seconds)
RateLimit-Limit: 200            burst
RateLimit-Remaining: 0
RateLimit-Reset: 2              seconds until the bucket is full again
RateLimit-Policy: 200;w=2       <burst>;w=<ceil(burst / rate_per_s)>   (IETF draft-ietf-httpapi-ratelimit-headers)

{ "statusCode": 429, "error": "rate_limited", "message": "tenant acme is over its rate limit",
  "limit": { "rate_per_s": 100, "burst": 200 }, "retry_after_ms": 10 }
```

`retry_after_ms` is exact (direct mode): one token is back by then. Accepted responses carry `RateLimit-Remaining`
(tokens left after this request; in lease mode the answering node's local balance).

**429 vs 503 vs 413:**

| | Means | Client |
| --- | --- | --- |
| 429 `rate_limited` | This tenant sends faster than its plan. Other tenants are unaffected. | Wait `Retry-After` (+ jitter), then retry. Sending sooner only earns another 429 and still spends nothing. |
| 503 + `Retry-After` (`reason`) | The service is shedding load or a dependency is down (Kafka, the ingest queue, the tenant store, the limiter under `LIMITER_FAILURE_POLICY=closed`: `limiter_unavailable`, the node's in-flight cap `INGEST_MAX_INFLIGHT`: `node_overloaded`). Not about the tenant. | Retry after `Retry-After` with backoff; the event may or may not have been written, so keep the same `event_id` and key. |
| 413 `payload_too_large` | The body is bigger than the tenant's `max_payload_bytes`. | Never retry; split or shrink the event. |

**Client rule:** honor `Retry-After`, add full jitter (uniform 0-1 s), cap the retries (3 is plenty), keep the same
`event_id` and `Idempotency-Key`, never retry 413. Reference (also `loadtests/k6/lib/retry-after.js`):

```ts
async function send(event: object, key: string, maxRetries = 3): Promise<Response> {
  const body = JSON.stringify(event); // same event_id on every attempt
  for (let attempt = 0; ; attempt++) {
    let res: Response | undefined;
    try {
      res = await fetch(`${BASE}/v1/events`, { method: 'POST', body, headers: { authorization: `Bearer ${API_KEY}`, 'content-type': 'application/json', 'idempotency-key': key } });
    } catch {
      /* network error: retryable */
    }
    if (res && ![409, 429, 503].includes(res.status)) return res; // 2xx, and 400/401/413/422: do not retry
    if (attempt >= maxRetries) {
      if (res) return res;
      throw new Error('network error');
    }
    const s = Number(res?.headers.get('retry-after') ?? 1);
    await new Promise((r) => setTimeout(r, (s + Math.random()) * 1000)); // Retry-After + full jitter up to 1 s
  }
}
```

**Counted per tenant:** Prometheus `ep_ratelimit_requests_total{tenant,decision}` and
`ep_ratelimit_denied_total{tenant,reason=rate|payload}` (past `TENANT_LABEL_MAX` tenants: `__other__`), and durable
daily counters read through the admin API: `GET /v1/admin/tenants/:tenantId/usage`.

## Retry guidance for clients

- Retry on **503**, **429**, **409**, **500**, timeouts and network errors, with exponential backoff and jitter. Honor `Retry-After` when present (for 429, waiting less only earns another 429; see [Rate limits](#rate-limits-s5-f1-s5-f3)).
- **Always reuse the same `event_id` and the same `Idempotency-Key`** when retrying. A failed or timed-out request may still have been written to Kafka; the same key lets the API return the original result, and the same `event_id` lets the sink keep exactly one row.
- Do not retry 400, 401, 413 or 422; they will fail the same way.

## Admin API (S3-F4, S5-F6, `services/admin-api`, port 8020)

Separate service and credential (`Authorization: Bearer <ADMIN_API_KEY>`); tenant keys are not accepted. Full
reference: [services/admin-api/README.md](../services/admin-api/README.md).

Resources under `/v1/admin/tenants/:tenantId`:

- `config`: `GET`, `PUT {config}`. `rate_limit_per_s` moved to `limits` in Stage 5 (400 if sent).
- `limits`: `GET` (defaults when none are set, `source: "default"`), `PUT` (the whole document), `DELETE` (back to defaults).
- `endpoints`: `POST` (201, the signing `secret` returned this once), `GET`, `GET /:id`, `PUT /:id`,
  `DELETE /:id[?force=true]` (409 while enabled rules use it, unless forced), `GET /:id/health` (S5-F8: breaker and
  deliveries), `POST /:id/rotate-secret` (S5-F9: 200 with the new `secret` returned this once and
  `previous_secret_valid_until`). `POST` / `PUT` refuse a URL whose destination is not allowed:
  `400 {error: "blocked_destination", reason, message}` ([webhook security](webhook-security.md)).
- `rules`: `POST` (409 at `max_rules`), `GET[?enabled=]`, `GET /:id`, `PUT /:id`, `PATCH /:id {enabled}`, `DELETE /:id`.
- `api-keys`: `POST` (201, the key returned this once), `GET`, `DELETE /:keyHash` (revoke).
- `alerts` (S5-F7): `GET[?state=OK|PENDING|FIRING|RESOLVED]` every rule's current alert state and `counts` (from the rule
  engine's Redis mirror, Postgres when it misses: `source`); `GET /history[?rule_id=&limit=]` the transitions, newest first.
- `usage` (S5-F3): `GET ?from=YYYY-MM-DD&to=YYYY-MM-DD` (UTC days, inclusive; default the last 7, at most 35):
  `{tenant, from, to, days: [{date, allowed, denied, payload}], totals}`. `allowed` = passed the ingest limit check,
  `denied` = 429, `payload` = 413. Written by ingest-api every 100 ms (`usage:{tenant}:<yyyymmdd>` in the main Redis,
  kept 35 days); counts not flushed when Redis is down are dropped (`ep_ingest_usage_dropped_total`). 400 bad range,
  404 unknown tenant, 503 + `Retry-After` when Redis is down.

Entities carry a `version` and `ETag: "<version>"`; writes take an optional `If-Match` (412 with `current_version`
when stale). 400 bodies for limits, rules and endpoints list every field error: `{error: "invalid", errors: [{path, message}]}`.
404 unknown tenant or entity; 503 + `Retry-After` when Postgres is down (nothing happened).

- **What 2xx means:** the change and its `config.changed` event(s) committed together. Each event is published to
  Kafka at least once (usually within milliseconds; later if Kafka is down, never lost). A non-2xx means nothing
  happened and nothing is published.

### `config.changed` (topic, compacted, key = tenant id)

Avro `config.changed-value`, v2 since Stage 5 (`schemas/config/v2.avsc`, compatible with v1): `event_id`, `tenant_id`,
`version` (= `tenants.config_version`, bumped by every admin write of the tenant, of any kind), `changed_at`,
`config_json` (the WHOLE config document), and the rest of the snapshot: `limits_json` (effective limits),
`endpoint_ids`; plus what changed: `kind`, `entity_id`, `entity_version`, `deleted`, `entity_json`. Secrets are never
in it. Headers `event_id`, `version`, `kind`, `outbox_id`, `content-type`. Consumers MUST:

- dedup on `event_id`: a message can be delivered more than once (relay crash between publish and mark);
- apply only if `version` is greater than the one they hold (`applyIfNewer` in `packages/outbox`): with the default
  single relay messages of one tenant arrive in version order, but after a failover the last batch can be repeated.
  Every event is a full snapshot, so skipping older ones loses nothing.

## Webhooks (S5-F8, S5-F9)

What a tenant's endpoint receives when an alert fires, resolves, or is summarized by a storm.

```
POST <endpoint url>
Content-Type: application/json
User-Agent: EventPulse-Webhooks/1
Idempotency-Key: r_8f..:r_8f..:01J..:FIRING
X-EventPulse-Delivery: a_01J...            (the action id)
X-EventPulse-Attempt: 1                     (1, 2, ... across retries)
X-EventPulse-Timestamp: 1733313600
X-EventPulse-Signature: t=1733313600,v1=5257a869e7ec...[,v1=... during a secret rotation]

{"type": "alert.firing" | "alert.resolved" | "alert.storm", "action_id", "idempotency_key", "tenant_id", "rule_id",
 "rule_version", "alert_id", "transition", "seq", "severity", "window": {"start", "end"}, "value", "threshold",
 "reason", "suppressed" (storm only), "created_at"}
```

- **Verify the signature** over the raw body bytes before parsing: `hex(HMAC-SHA256(secret, t + "." + rawBody))`
  must equal one of the `v1` values (constant-time compare), and `t` must be within 5 minutes of your clock. The
  secret is the `whsec_...` string the admin API returned. `verify()` in `packages/webhook-signing` does all of it;
  details and a code sample in [webhook security](webhook-security.md#verifying-receivers).
- **Dedup on `Idempotency-Key`.** Delivery is at least once: a retry after a timeout, a notifier restart or a DLQ
  replay can send the same action again (same key, higher `X-EventPulse-Attempt`, new signature). Store the keys
  you processed (24 h is enough: older actions are not delivered) and answer 2xx to a repeat.
- **Order by `seq` within an `alert_id`.** A RESOLVED can arrive before a FIRING that was waiting on a retry.
- **Answer fast.** 2xx = done. 408 / 429 / 5xx / timeouts are retried (10 s, 60 s, 5 min, honouring `Retry-After`),
  other 4xx are not, and 410 three times in a row disables the endpoint. Redirects are followed at most twice, never
  from https to http, and each hop must be an allowed destination. The response body is read up to 64 KiB and ignored.

## Query API (S4-F8, `services/query-api`, port 8050)

Read-only, over ClickHouse. Same keys as the ingest API: `Authorization: Bearer <api key>`, and **the tenant comes only
from the key**. No endpoint takes a tenant parameter (a `tenant_id` in the query string is ignored). Keys live hashed
in Postgres (`api_keys`, `packages/tenant-auth`) and are cached for `AUTH_CACHE_TTL_MS` (30 s): a revoked key stops
working within that time.

### Times and ranges

- Every time is RFC 3339 **with a zone** (`Z` or `±hh:mm`). An offset is converted to UTC. A time without a zone is
  ambiguous and is a 400. Responses are always UTC with `Z` and milliseconds.
- Ranges are half-open: `[from, to)`, with `from < to`.
- **Aggregates** select windows by their **start** in `[from, to)`. `from` is aligned **down** and `to` **up** to the
  window's slide (1 min for `1m` and `5m_s1m`, 1 h for `1h`). The response states the aligned range (`from`, `to`)
  and what was asked (`requested`).
- Widest range: `1m` 48 h, `5m_s1m` 7 days, `1h` 90 days, raw events 24 h (all configurable).

### `GET /v1/aggregates`

| Param | Values |
| --- | --- |
| `window` | `1m`, `1h`, `5m_s1m` (alias `5m`) |
| `from`, `to` | see above |
| `type` | optional, repeatable (`type=a&type=b` or `type=a,b`), at most 50 |
| `source` | `processor` (default: Path B, the stream processor's tables, authoritative per [ADR 0013](adr/0013-path-a-vs-path-b.md)) or `mv` (Path A, the materialized views: a comparison path that counts a duplicated raw event twice and has no finality) |
| `final_only` | `false` (default) or `true`: only windows every source partition has fired (`processor` only) |

200:

```json
{
  "window": "1m", "source": "processor",
  "from": "2026-11-28T10:00:00.000Z", "to": "2026-11-28T11:00:00.000Z",
  "requested": { "from": "2026-11-28T10:00:30.000Z", "to": "2026-11-28T11:00:00.000Z" },
  "rows": [
    { "type": "click", "window_start": "2026-11-28T10:00:00.000Z", "window_end": "2026-11-28T10:01:00.000Z",
      "cnt": 42, "value_cnt": 40, "sum": 123.5, "min": 0.5, "max": 9.75, "avg": 3.0875, "is_final": true }
  ],
  "meta": { "source": "processor", "watermark_ms": 1795859990000, "watermark": "2026-11-28T10:59:50.000Z",
            "final_only": false, "read_rows": 1200, "read_bytes": 98304, "elapsed_ms": 3.2, "query_ms": 6 }
}
```

- `cnt` counts every event, `value_cnt` the events with a numeric value field. `sum`, `min`, `max` and `avg` are over
  those, and are `null` when there are none.
- `is_final` (processor source): the watermark has passed the window's end in every source partition. A final window
  can still change for up to the allowed lateness (2 min, a `late_update` with a higher version), and never after.
  `mv`: `null`, since the views have no notion of final.
- `meta.watermark_ms`: the minimum over source partitions of the newest watermark on this tenant's rows. Windows ending
  at or before it are as complete as the lateness policy allows. `null` for `mv`, or when there is no data yet.
- `meta.read_rows`, `read_bytes` and `elapsed_ms` are ClickHouse's own numbers for the query. `query_ms` is the API's
  wall time.
- **`max_points`** (Stage 9, S9-F7): windows in the range × types requested (1 without a type filter) above
  `QUERY_MAX_POINTS` (20000) is a 400 `reason: too_many_points` with `points`, `max_points` and `suggested_window`:
  the finest coarser window in which the same range fits (`null`: narrow the range or the types). The dashboard's
  range picker switches to it instead of downloading a huge array.

### `GET /v1/aggregates/top-types`

`from`, `to` (aligned to the minute), `limit` (1–100, default 10), `source`. 200: `{ source, from, to, requested,
types: [{type, cnt}], meta }`, ordered by `cnt` descending, then by type.

### `GET /v1/types` (Stage 9, S9-F7)

The Explore view's type picker: every event type with windows starting in the range, from the processor's tables.
`window` (`1m` default, `5m_s1m`, `1h`; `1m` and `5m_s1m` read the 1-minute table, `1h` the hourly one), `from`,
`to` (the range limits of that window), `limit` (1–1000, default 200). 200: `{ window, from, to, requested,
types: [{type, cnt, last_window_start}], meta }` ordered by `cnt` descending, then type; `meta.truncated` when
`limit` was reached.

### `GET /v1/alerts` (Stage 9, S9-F7)

The tenant's rules and their current alert state (the Alerts view's table), the same read as the admin API's
`GET /alerts`, shared in `packages/alert-reads`: the rule engine's Redis mirror, Postgres for a rule not mirrored.
`state` optional (`OK`, `PENDING`, `FIRING`, `RESOLVED`). 200:

```json
{ "counts": { "OK": 3, "PENDING": 0, "FIRING": 1, "RESOLVED": 0 },
  "alerts": [ { "rule_id": "r_8f2c", "name": "orders failing", "severity": "critical", "enabled": true, "state": "FIRING",
    "alert_id": "r_8f2c:2026-11-28T10:00:00.000Z", "transition_seq": 2, "breach_streak": 3, "clear_streak": 0,
    "last_window_start": "2026-11-28T10:02:00.000Z", "cooldown_until": null, "source": "redis" } ],
  "meta": { "query_ms": 4, "state": null, "sources": { "redis": 4, "postgres": 0, "none": 0 } } }
```

`counts` are over every rule, before the `state` filter. Live changes come over the realtime `alerts` channel
([realtime-protocol.md](realtime-protocol.md) §4.5).

### `GET /v1/alerts/history` (Stage 9, S9-F7)

Every alert transition (`alert_transitions`), newest first. `from`, `to` (required, RFC 3339; at most
`ALERT_HISTORY_MAX_DAYS`, 30 d, apart), `rule_id` optional, `limit` (1–500, default 100), `cursor`. The range selects by
the transition's window start. 200: `{ from, to, rule_id, transitions: [{rule_id, alert_id, seq, transition,
window_start, window_end, value, threshold, reason, created_at}], next_cursor, meta }`. Pages are keyset on
`(window_start, rule_id, alert_id, seq)`; `next_cursor` is signed and bound to `from`, `to` and `rule_id` (a cursor
of another query is a 400); `null` on the last page.

### `GET /v1/rules` (Stage 9, S9-F7)

The tenant's live rules (not deleted), for labels and the Alerts view's filter: `{ rules: [{rule_id, name,
description, enabled, severity, event_type, metric, window, op, threshold, clear_value, for_windows, clear_windows,
version, updated_at}], meta }`. Read-only; rules are changed through the admin API.

### `GET /v1/usage` (Stage 9, S9-F10)

`GET /v1/usage[?from=YYYY-MM-DD&to=YYYY-MM-DD]`: the tenant's ingest per UTC day, from ingest-api's usage counters
(`usage:{tenant}:<yyyymmdd>` on the main Redis, kept 35 days): `{ from, to, days: [{date, accepted, rate_limited,
payload_rejected}], totals: {accepted, rate_limited, payload_rejected} }`. Default range: the last 7 days; at most 35
days; a bad range is 400. The tenant-scoped twin of admin-api's `GET /v1/admin/tenants/:tenant/usage` (same module,
`packages/ratelimit`). The live per-second view is the gateway's `usage` channel
([realtime-protocol.md §4.7](realtime-protocol.md#47-the-usage-channel-stage-9-step-10-s9-f10)).

### CORS (Stage 9, S9-F7)

The dashboard's origins (`CORS_ORIGINS`, comma list; default `http://localhost:5173,http://localhost:8080`) may call
the Query API from a browser: methods `GET, POST`; request headers `authorization, content-type, x-request-id`;
exposed `x-request-id, retry-after`; preflight cached 600 s. Another origin gets no CORS headers (the browser blocks
the response). CORS is not authentication: every request still needs a key.

### `GET /v1/events/:event_id`

One raw event of the caller's tenant (deduplicated: `events_raw FINAL`):
`{ event: { event_id, type, occurred_at, received_at, schema_version, value, source, payload }, meta }`. `value` is the
numeric value field or `null`. `payload` is the original JSON.
- **404** when the tenant has no such event, including when **another tenant** has one with that id. It is never a 403,
  so the API does not tell anyone that an id exists elsewhere.
- **400** when the id is not a UUID.

### `GET /v1/events`

Raw events of the tenant in `[from, to)` (at most 24 h), ordered by `(occurred_at, event_id)`. Params: `type`
(repeatable), `limit` (1–1000, default 100), `cursor`.

200: `{ from, to, types, events: [...], next_cursor, meta }`. **Keyset pagination:** pass `next_cursor` back as
`cursor` (alone, or with the same `from`, `to` and `type`) to get the next page. `null` means it was the last page.
- The cursor is opaque and HMAC-signed: a modified cursor, one from another deployment, or one used with another range
  or type filter is a 400.
- Page N costs what page 1 costs (there is no OFFSET).
- Events that arrive later inside the range appear in later pages only if they sort after the cursor.

### `GET /v1/freshness`

The active prober's latest results: `{ definition, enabled, interval_ms, rounds, last_round_at, last_error, paths: {
processor | mv | raw: { samples, p50_s, p99_s, max_s, last_s, timeouts } } }`. It is not tenant data, but a valid key
is still required.

### `POST /v1/realtime/ticket` (Stage 9, S9-F5)

A short-lived ticket to open one realtime stream on the gateway ([realtime protocol](realtime-protocol.md) §3,
[ADR 0034](adr/0034-realtime-auth-tickets.md)). Same key as every query endpoint; no body.

```http
POST /v1/realtime/ticket
Authorization: Bearer <api key>

201 Created
Cache-Control: no-store
{ "ticket": "rt1.<claims>.<signature>", "expires_at": "2026-12-11T13:51:50.000Z",
  "ws_url": "ws://localhost:8080/v1/realtime/ws", "sse_url": "http://localhost:8080/v1/realtime/sse",
  "heartbeat_ms": 15000 }
```

- Valid `TICKET_TTL_S` (30 s), for **one** connection (WS or SSE, any gateway node). Fetch a new one per connect.
- The tenant is the key's: the ticket cannot name another.

| Status | When |
| --- | --- |
| 401 | no key, or an unknown or revoked key |
| 403 `reason: forbidden` | the reserved tenant `__probe` |
| 429 `reason: rate_limited` + `Retry-After` | more than `TICKET_RATE_PER_S` (2/s, burst 10) tickets for this tenant |
| 503 `reason: limiter_unavailable` + `Retry-After` | the ticket limiter's Redis is down and `TICKET_LIMITER_FAILURE_POLICY=closed` (default `local`: a per-node bucket keeps working) |
| 503 `reason: realtime_not_configured` | `REALTIME_TICKET_KEYS` is not set on this node |

Metric: `ep_rt_tickets_issued_total{result}` (`ok | rate_limited | forbidden | not_configured | limiter_unavailable`).

### Freshness (definition)

**Freshness** is the time from the API accepting an event (`received_at`) until the event is **counted in a queryable
aggregate**, that is, in the Path B `agg_1m` table read with `FINAL`, as `/v1/aggregates?source=processor` reads it.
- **Measured actively** by the query API's prober (`FRESHNESS_PROBE=true`). Every 5 s it sends a `freshness_marker`
  event as the reserved tenant `__probe`, then polls until each path shows it. That gives `ep_freshness_seconds{path}`
  for `processor` (Path B), `mv` (Path A) and `raw` (`events_raw`). A marker not visible within 30 s counts in
  `ep_freshness_probe_timeouts_total`.
  - The prober starts its clock just before the POST, so the measure slightly over-states freshness.
- **Measured passively** on every Path B row: `ep_ch_sink_agg_visibility_lag_seconds`, the time from the row's newest
  `received_at` until the agg sink's insert was acknowledged.
- **Target:** p99 ≤ 5 s. The measured values are in `docs/generated/freshness.json`.
- `__probe` is a real tenant for authentication (seeded with the other keys). No metric has a tenant label, and the
  audit scopes its run checks by `event_id` prefix, so the markers never show up as tenant traffic.

### Errors

The format of every EventPulse API: `{ statusCode, error, message, reason? }`.

| Status | When |
| --- | --- |
| 400 | invalid or missing parameter, range too wide, a time without a zone, a bad cursor, an event id that is not a UUID; `reason: too_many_points` (+ `suggested_window`) |
| 401 | no key, or an unknown or revoked key |
| 404 | no such event (for this tenant) |
| 503 `reason: tenant_store_unavailable` | `/v1/alerts*`, `/v1/rules` without a tenant database configured |
| 503 `reason: usage_store_unavailable` | `/v1/usage`: the main Redis is unreachable |
| 422 `reason: result_too_large` | the result exceeds `QUERY_MAX_RESULT_ROWS`: narrow the range or the types |
| 504 `reason: query_timeout` | the query took longer than `QUERY_MAX_EXECUTION_S` (5 s) |
| 503 `reason: clickhouse_unavailable` + `Retry-After` | ClickHouse is unreachable. Retry |

### Isolation, in depth

1. The tenant comes from the key, and every query names `tenant_id = {tenant:String}` as its **first** predicate. The
   committed SQL files in `clickhouse/queries/` are the only SQL the API runs, and they take query parameters only.
2. The API reads as the ClickHouse user `query_api`:
   - it is read-only, with bounded execution time and result size, and constraints so that it cannot lift them;
   - every query sends `SQL_tenant_id = <tenant>`;
   - a **row policy** on every tenant table (`clickhouse/migrations/0005_query_api.sql`) only lets rows of that tenant
     through.

   A query that lost its `WHERE` still reads only the caller's rows. Without the setting it reads nothing.
