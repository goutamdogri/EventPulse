# notifier (Stage 5, S5-F8 / S5-F9)

Delivers the actions the rule engine writes (`actions.pending`) to each tenant's webhook endpoint: deduplicated,
signed, retried through tiers, bounded per endpoint and per tenant, dead-lettered when it cannot succeed. Design:
[docs/notifier.md](../../docs/notifier.md), [ADR 0019](../../docs/adr/0019-notifier-retries-breakers-bulkheads.md),
[webhook security](../../docs/webhook-security.md), [ADR 0020](../../docs/adr/0020-webhook-security.md). Guarantees:
G23, G24 and part of G25 in [delivery guarantees](../../docs/delivery-guarantees.md).

```
actions.pending ─┐                                         ┌─ 2xx ──────► delivered (action_log, actions)
actions.retry.N ─┴─► dedup ─► breaker ─► caps ─► sign ─► POST (SSRF-checked, redirects re-validated)
                                                           ├─ transient ► actions.retry.k+1 (then actions.dlq)
                                                           └─ permanent ► actions.dlq (ssrf_blocked, http_4xx, ...)
```

## Run

```bash
cp .env.example .env     # DATABASE_URL, KAFKA_BROKERS, SCHEMA_REGISTRY_URL, WEBHOOK_SECRET_KEY (the admin-api's)
make notifier-start      # foreground on :8070 (make up starts it in the background when .env exists)
make webhook-sim         # a receiver on :8090 for local testing
```

`WEBHOOK_SECRET_KEY` is required: every webhook is signed. Locally, reaching the sim on loopback needs the dev SSRF
settings `WEBHOOK_ALLOW_HTTP=true`, `WEBHOOK_ALLOWED_PORTS=any` and `WEBHOOK_ALLOW_CIDRS=127.0.0.0/8` (refused with
`NODE_ENV=production`). Every variable is described in `src/config.ts`.

HTTP: `/healthz`, `/readyz`, `/metrics` (`ep_notifier_*`, `ep_webhook_ssrf_blocked_total`), `/debug/stats`,
`/debug/faults` (with `DEBUG_FAULTS=true`; crash points `notifier:*`).

**Operations:** dead letters are replayed with `dlq-replay replay --source-topic actions.dlq`
([runbook](../../docs/runbooks/dlq-triage-and-replay.md)); an endpoint's breaker and recent deliveries are at
`GET /v1/admin/tenants/:t/endpoints/:id/health` (admin API); SSRF blocks are rows of `webhook_security_audit`.

## Tests

- Unit (`pnpm test`): classification, routing through tiers and the DLQ, breaker, caps, in-flight dedup, signing and
  rotation, redirects, SSRF blocks at connect and redirect, against the in-process webhook-sim.
- `make notifier-e2e`, `make webhook-security-e2e` (both part of `make rules-e2e`): the PRD matrix, breaker,
  bulkhead, DLQ replay, the whole pipeline, restart at each crash point; registration / redirect / rebinding blocks,
  signatures across a rotation.
- The crash matrix (`make correctness`) has a row per `notifier:*` point.
