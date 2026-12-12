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

## Health, shutdown and configuration (Stage 7, S7-F1)

- `GET /healthz`: 200 while the process runs. No dependency is checked, so a database or broker outage never makes
  an orchestrator restart a process that would recover by itself (notebook/ops-notes.md).
- `GET /readyz`: 200 only when every critical check passes; the body lists each check with its detail. Checks: postgres (background SELECT 1 every 2 s), consumer (running), config (endpoint config loaded).
  503 from the first moment of a shutdown.
- Shutdown (SIGTERM / SIGINT, packages/lifecycle): readiness false, then stop_consumers -> close_clients -> drain_http; each phase time-boxed, the whole
  within `SHUTDOWN_DEADLINE_MS` (default 25000, exit 1 past it); exit 0. A second signal exits at once. Phase
  durations: `ep_shutdown_phase_seconds{phase}` and one log line each.
- Kafka consumer: group notifier + one group per retry tier + the config group; library default assignment; session timeout: the library default (not set); on shutdown in-flight deliveries finish (bounded by the delivery timeout), offsets are committed, every consumer disconnects. Cooperative-sticky assignment is not used: the revoke handlers flush,
  commit and checkpoint assuming a full (eager) revocation.
- Configuration: environment only (`--env-file-if-exists=.env` on a laptop). Every variable this service reads:
  [CONFIG.md](CONFIG.md) (generated: `make config-docs`). Any variable can come from a file (`X_FILE`, for
  Kubernetes Secrets). A bad or missing value exits 78 with the full list of problems.
- Heap: the startup log prints the V8 heap limit against the container memory limit (warning above 85%); the chart
  sets `NODE_OPTIONS=--max-old-space-size` to 75% of the limit.
- Logs and metrics (Stage 7, S7-F8): JSON lines through packages/logger (`LOG_LEVEL`; `src/log.ts`), the standard metrics
  `ep_build_info`, `http_server_*` by route template and, for Kafka clients, `ep_consumer_*` / `ep_producer_*`
  ([docs/design/observability.md](../../docs/design/observability.md)).
