# Notifier (Stage 5, S5-F8)

Delivers the actions the rule engine writes ([rule engine](rule-engine.md): FIRING / RESOLVED transitions and storm
summaries, through the outbox to `actions.pending`) to each tenant's webhook endpoint. Step 9b builds the core,
step 9c the retry tiers, breakers, concurrency caps and DLQ, step 10 signing and SSRF protection.

```
actions.pending ──► notifier ──► action_log (Postgres) ──► POST endpoint ──► mark ──► commit offset
 (key endpoint_id)    group notifier, manual commits: at least once
```

## Per action

1. **Dedup:** `action_log` (`0016_action_log.sql`) is keyed by the action's `idempotency_key`.
   - `delivered` already: the message is a duplicate. It is skipped and committed
     (`ep_notifier_duplicates_suppressed_total`).
   - Otherwise one upsert sets `delivering` and `attempts + 1`.
2. **Endpoint:** `CacheAside` `ep:{endpoint_id}`, in process, versioned by `webhook_endpoints.version` and
   invalidated by `config.changed` kind `endpoint`. That consumer starts at the end offsets read at assignment, so
   there is no gap. An endpoint that is disabled, deleted or unknown sends the action to `dlq`, with reason
   `endpoint_disabled` / `endpoint_unknown`.
3. **POST** (undici, one `Agent` per endpoint):

   | | |
   | --- | --- |
   | Headers | `Content-Type: application/json`, `User-Agent: EventPulse-Webhooks/1`, `Idempotency-Key: <idempotency_key>`, `X-EventPulse-Delivery: <action_id>`, `X-EventPulse-Attempt: n`, `X-EventPulse-Timestamp`, `X-EventPulse-Signature` (step 10) |
   | Body | the action as JSON with `type` = `alert.firing` / `alert.resolved` / `alert.storm` |
   | Connect timeout | `WEBHOOK_CONNECT_TIMEOUT_MS` (2 s) |
   | Headers / body / overall | the endpoint's `timeout_ms` |
   | Response body | read up to `WEBHOOK_MAX_RESPONSE_BYTES` (64 KiB), then the request is aborted; the status still counts |
   | Redirects | followed by hand, at most `WEBHOOK_MAX_REDIRECTS` (2), each hop re-validated, never https → http (step 10) |
   | SSRF (step 10) | the stored URL re-validated, then every address checked inside the socket's DNS lookup and pinned ([webhook security](webhook-security.md)) |
   | Signature (step 10) | HMAC-SHA256 over `ts + "." + body`, one `v1=` per active secret (two during a rotation); an endpoint secret that does not decrypt: DLQ `secret_unreadable` |

4. **Classify:**

   | Result | Kind | What happens |
   | --- | --- | --- |
   | 2xx | success | `delivered` (`action_log` and `actions`) |
   | 408, 429, 5xx, timeout, connection error | transient | next retry tier (`Retry-After` honored), after tier 3 the DLQ (below) |
   | 3xx past 2 redirects / without `Location` | permanent | DLQ (`too_many_redirects` / `redirect_without_location`) |
   | SSRF block (connect or redirect) | permanent | DLQ (`ssrf_blocked`) + `webhook_security_audit` row + `ep_webhook_ssrf_blocked_total`; the breaker is not touched |
   | 410 | permanent | DLQ; `ENDPOINT_GONE_DISABLE` (3) in a row disables the endpoint (below) |
   | other 4xx | permanent | DLQ at once, no retry |

5. **Mark, then commit** the offset.

**Gone endpoints.** After `ENDPOINT_GONE_DISABLE` consecutive 410s, the notifier disables the endpoint the way
admin-api would, in one transaction:
- lock the tenant;
- set `enabled = false` and bump the endpoint version;
- bump the tenant's config version;
- write `config.changed` kind `endpoint` (with the full tenant snapshot) through the outbox.

Every service then sees the endpoint disabled.

## Retries, breakers, bulkheads, DLQ (step 9c, [ADR 0019](adr/0019-notifier-retries-breakers-bulkheads.md))

```
actions.pending ─┐                            ┌─ 2xx ─────────────► delivered
actions.retry.1 ─┼─► caps? breaker? ─► POST ──┼─ transient ───────► actions.retry.k+1 (or the DLQ after tier 3)
actions.retry.2 ─┤    │ full / open           └─ permanent ───────► actions.dlq
actions.retry.3 ─┘    └─► actions.retry.1, due later, NOT an attempt
```

- **Retry tiers** `actions.retry.1..3` (`ACTION_RETRY_DELAYS_MS` 10 s / 60 s / 5 min, full jitter):
  - a transient failure moves the action one tier up, due at its delay or at the receiver's `Retry-After` if later
    (capped at 1 h);
  - each tier has its own consumer group (`notifier-retry-<n>`). A record not due yet is held in memory until its
    `not_before` (offset uncommitted) while the consumer reads on, so one endpoint's long deferrals never block
    others' retries on the same partition (head of line). Past `NOTIFIER_MAX_DELAYED` (10 000) the partition pauses
    instead; `ep_notifier_held_records`.
- **Records keep their history:** the original bytes, the first-consumed origin and the tier attempts (`retry.*`,
  `notifier.tier_attempts`) survive every tier.
- **DLQ `actions.dlq`:** permanent errors at once; transient ones after tier 3 (`<reason>_exhausted`); `expired`
  past `ACTION_MAX_AGE_MS` (24 h); `endpoint_disabled` / `endpoint_unknown`; `undecodable`.
  - It reuses the sink's DLQ writer: the original bytes plus `dlq.*` headers, and one `dlq_meta` row per source
    record.
  - `actions.status` and `action_log.status` become `dlq`.
  - Replay with `dlq-replay replay --source-topic actions.dlq --execute`: back to `actions.pending` with the same
    idempotency key, so a key delivered meanwhile is skipped.
- **Breaker per endpoint:**
  - **Opens** after 5 transient failures in a row, or > 50 % of at least 10 attempts in 60 s.
  - **Probes** once after 30 s, doubling to 5 min per failed probe; a permanent answer counts as "up".
  - **While open**, actions are deferred to tier 1, due at `halfOpenAt`, **without an attempt**.
  - **Per instance:** each instance has its own live breaker and mirrors it to `endpoint_breaker_state`;
    `GET /v1/admin/tenants/:t/endpoints/:id/health` shows every instance's state and the last hour of deliveries.
- **Bulkheads:**
  - **Caps:** per endpoint (`max_concurrency`) and per tenant (`tenant_limits.action_concurrency`), tried without
    waiting. Over a cap the action is deferred (`CAP_DEFER_MS` 1 s).
  - **Global pool:** the consumer only waits for `NOTIFIER_WORKERS` (32).
  - **Commits:** a partition's actions run concurrently, and offsets are committed in order up to the first
    unfinished one (`CommitTracker`), so a hung endpoint never stalls the partition.
- **Metrics:**
  - `retry_total{tier}`, `dlq_total{reason}`, `dlq_size`, `dlq_oldest_age_seconds`;
  - `breaker_state{endpoint}`, `breaker_transitions_total{to}`;
  - `deferred_total{reason=breaker|endpoint_cap|tenant_cap}`, `workers_busy`.

## Delivery guarantee

**At least once, one effective delivery per key.**
- **Crash after the 2xx, before the mark** (`notifier:after-deliver-before-mark`): the action is delivered again
  after restart. The second delivery carries the same `Idempotency-Key`, so a receiver that dedups by it applies the
  action once.
- **Crash after the mark, before the commit** (`notifier:after-mark-before-commit`): the message comes again and is
  skipped as a duplicate.

Both points are in the crash matrix.

## Metrics (`ep_notifier_`)

- `attempts_total{endpoint,outcome}`, `delivery_duration_seconds{endpoint}`, `inflight{endpoint}`;
- `delivery_latency_seconds`: from the action's `created_at` (the transition) to the 2xx, i.e. "condition met to
  webhook received";
- `duplicates_suppressed_total`, `actions_total{result}`, `endpoints_disabled_total`, `undecodable_total`;
- step 10: `ep_webhook_ssrf_blocked_total{stage,reason}` (stage `connect` / `redirect`; admin-api counts `register`).

Endpoint labels are bounded by `ENDPOINT_LABEL_MAX`; the rest are `__other__`.

## Webhook simulator (`tools/webhook-sim`, `make webhook-sim`, :8090)

A receiver whose behaviour is switched at runtime with `POST /_control {mode, path?}` (or per request with
`X-Sim-Mode`). Modes:

| Mode | Behaviour |
| --- | --- |
| `ok` | 200 |
| `status:<code>` | that status, always |
| `slow:<ms>` | wait, then 200 |
| `hang` | never answers |
| `flaky:<p>` | 500 with probability p |
| `fail-n:<n>` | 500 for the first n deliveries of each key, then 200 |
| `redirect:<url>` | 302 to that URL |
| `big:<bytes>` | 200 with a body that large |
| `reset` | destroys the socket |
| `retry-after:<s>` | 429 + `Retry-After` once per key, then 200 |

`GET /_received` lists every delivery and reports, by `Idempotency-Key`:
- `effective`: keys that got a 2xx;
- `duplicates`: deliveries of a key after its first 2xx.

**Signatures (step 10):** given the endpoint secrets (`startSim({secrets})`, `setSecrets(secrets, path?)`,
`POST /_control {secrets, path?}`, or `--secrets` / `WEBHOOK_SIM_SECRETS` on the CLI), it checks every delivery's
signature with `verify()` over the raw body bytes. Each record shows `signature` (`valid` / `invalid` / `missing` /
`unchecked`), `signatureValid` and `signatureError`; the stats count `signatureValid` / `signatureInvalid`.

## Tests

`services/notifier` unit tests run against the simulator in process:
- classification and the body;
- success, transient then success, permanent 400, exhausted retries, Retry-After;
- timeout at `timeout_ms`, the response cap, redirect, socket reset;
- dlq for a disabled / unknown endpoint, and 410s disabling an endpoint;
- step 10: signatures verified at the sim, both secrets during a rotation and only the new one after it, redirects
  followed then `too_many_redirects`, a redirect to a private address and a rebound DNS answer blocked (audit, metric,
  DLQ `ssrf_blocked`), an IP-literal metadata URL blocked before connecting.

`tests/rules/test/ssrf.e2e-spec.ts` is the security suite (no loopback allow list): registration blocks, a redirect to
`127.0.0.1` blocked at the redirect stage, DNS rebinding blocked at connect, signatures and rotation at the sim
([webhook security](webhook-security.md)).

`tests/rules/test/notifier.e2e-spec.ts` runs the real process, Kafka and Postgres:
- the delivery outcomes, and a duplicated message giving one effective delivery;
- an endpoint disabled through the admin API sends its actions to dlq;
- a restart at each crash point delivers every action with one effective delivery per key.
