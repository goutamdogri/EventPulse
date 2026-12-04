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
   | Headers | `Content-Type: application/json`, `User-Agent: EventPulse-Webhooks/1`, `Idempotency-Key: <idempotency_key>`, `X-EventPulse-Delivery: <action_id>`, `X-EventPulse-Attempt: n` |
   | Body | the action as JSON with `type` = `alert.firing` / `alert.resolved` / `alert.storm` |
   | Connect timeout | `WEBHOOK_CONNECT_TIMEOUT_MS` (2 s) |
   | Headers / body / overall | the endpoint's `timeout_ms` |
   | Response body | read up to `WEBHOOK_MAX_RESPONSE_BYTES` (64 KiB), then the request is aborted; the status still counts |
   | Redirects | not followed (step 10 follows them with re-validation) |

4. **Classify:**

   | Result | Kind | What happens (9b) |
   | --- | --- | --- |
   | 2xx | success | `delivered` (`action_log` and `actions`) |
   | 408, 429, 5xx, timeout, connection error | transient | retried in process up to `NOTIFIER_INPROCESS_RETRIES` (3), backoff 200 ms × 2ⁿ with jitter, or the receiver's `Retry-After` on 429 / 503 (capped at 10 s); then `failed` |
   | 3xx | permanent | `failed` (`redirect_not_followed`) |
   | 410 | permanent | `failed`; `ENDPOINT_GONE_DISABLE` (3) in a row disables the endpoint (below) |
   | other 4xx | permanent | `failed`, no retry |

5. **Mark, then commit** the offset.

**Gone endpoints.** After `ENDPOINT_GONE_DISABLE` consecutive 410s, the notifier disables the endpoint the way
admin-api would, in one transaction:
- lock the tenant;
- set `enabled = false` and bump the endpoint version;
- bump the tenant's config version;
- write `config.changed` kind `endpoint` (with the full tenant snapshot) through the outbox.

Every service then sees the endpoint disabled.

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
- `duplicates_suppressed_total`, `actions_total{result}`, `endpoints_disabled_total`, `undecodable_total`.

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

Signature verification arrives with step 10.

## Tests

`services/notifier` unit tests run against the simulator in process:
- classification and the body;
- success, transient then success, permanent 400, exhausted retries, Retry-After;
- timeout at `timeout_ms`, the response cap, redirect, socket reset;
- dlq for a disabled / unknown endpoint, and 410s disabling an endpoint.

`tests/rules/test/notifier.e2e-spec.ts` runs the real process, Kafka and Postgres:
- the delivery outcomes, and a duplicated message giving one effective delivery;
- an endpoint disabled through the admin API sends its actions to dlq;
- a restart at each crash point delivers every action with one effective delivery per key.
