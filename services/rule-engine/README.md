# rule-engine (Stage 5, S5-F7 / S5-F8)

Evaluates the tenants' alert rules on the closed windows of `aggregates.out` (the processor's output) and writes alert
transitions (FIRING / RESOLVED) with their actions. Design: [docs/rule-engine.md](../../docs/rule-engine.md),
[ADR 0018](../../docs/adr/0018-rule-evaluation-and-idempotency.md). Guarantee: G22 in
[delivery guarantees](../../docs/delivery-guarantees.md).

```
aggregates.out ──► assemble windows ──► evaluate when closed ──► alerts + alert_transitions + actions + outbox (one tx)
config.changed ──► reload a rule                                    └──► actions.pending (relay) ──► notifier
```

- **Partition-parallel (Stage 7 step 6c, ADR 0032):** every instance is a member of the `rule-engine` group and owns
  the `aggregates.out` partitions assigned to it (the processor puts a tenant's records on `murmur2(tenant) mod P`).
  It evaluates the rules of those tenants; its writes are fenced by its partition claims (`rule_engine_owners`), and
  its offsets (with the evaluation watermark) are stored with its writes (`rule_engine_offsets`). KEDA scales it on
  lag. (Before 6c: one leader on a Postgres advisory lock.)
- **Event time:** a window is evaluated when the evaluation watermark passes `window_end + RULE_EVAL_GRACE_MS`. A
  later update to an evaluated window is counted, not evaluated again.
- **Idempotent:** a transition, its action and its outbox row are written in one transaction, keyed by
  `rule_id:alert_id:transition`. A replay or a restart writes nothing new.
- **Alert storms:** the per-tenant `action_rate_per_min` (Redis token bucket, policy open when Redis is down):
  over it, actions are recorded as suppressed and one storm summary per minute is sent.
- **Mirror:** alert states are copied to Redis (`alert:{tenant}:{rule_id}`) for the admin API; Postgres is
  authoritative.

## Run

```bash
cp .env.example .env     # DATABASE_URL, KAFKA_BROKERS, SCHEMA_REGISTRY_URL, REDIS_URL; every variable: src/config.ts
make rule-engine-start   # foreground on :8060 (make up starts it in the background when .env exists)
```

HTTP: `/healthz`, `/readyz`, `/metrics` (`ep_rule_*`), `/debug/stats` (leader, open windows, watermark per partition,
rules, offsets), `/debug/faults` (with `DEBUG_FAULTS=true`; crash points `rule-engine:*`).

## Tests

- Unit (`pnpm test`): the engine core (assembly, closing windows, evaluation) and the actions with fakes; the state machine itself is tested in `packages/rules`.
- `make rules-e2e` (`tests/rules`): golden transitions, replay, restart at every crash point, reload, alert storm,
  then the notifier and webhook security suites; writes the `rules-e2e` report.
- The crash matrix (`make correctness`) has a row per `rule-engine:*` point.

## Health, shutdown and configuration (Stage 7, S7-F1)

- `GET /healthz`: 200 while the process runs. No dependency is checked, so a database or broker outage never makes
  an orchestrator restart a process that would recover by itself (notebook/ops-notes.md).
- `GET /readyz`: 200 only when every critical check passes; the body lists each check with its detail. Checks: postgres (background SELECT 1 every 2 s), engine (a standby is ready; the leader once its rules and config are loaded and its consumer runs).
  503 from the first moment of a shutdown.
- Shutdown (SIGTERM / SIGINT, packages/lifecycle): readiness false, then stop_engine -> close_clients -> drain_http; each phase time-boxed, the whole
  within `SHUTDOWN_DEADLINE_MS` (default 25000, exit 1 past it); exit 0. A second signal exits at once. Phase
  durations: `ep_shutdown_phase_seconds{phase}` and one log line each.
- Kafka consumer: group rule-engine (leader only, today's single-leader model: step 6c changes it); round-robin (eager) assignment; session timeout: the library default (not set); on shutdown the in-flight evaluation finishes, offsets are committed, `consumer.disconnect()`, then the advisory lock is released. Cooperative-sticky assignment is not used: the revoke handlers flush,
  commit and checkpoint assuming a full (eager) revocation.
- Configuration: environment only (`--env-file-if-exists=.env` on a laptop). Every variable this service reads:
  [CONFIG.md](CONFIG.md) (generated: `make config-docs`). Any variable can come from a file (`X_FILE`, for
  Kubernetes Secrets). A bad or missing value exits 78 with the full list of problems.
- Heap: the startup log prints the V8 heap limit against the container memory limit (warning above 85%); the chart
  sets `NODE_OPTIONS=--max-old-space-size` to 75% of the limit.
- Logs and metrics (Stage 7, S7-F8): JSON lines through packages/logger (`LOG_LEVEL`; `src/log.ts`), the standard metrics
  `ep_build_info`, `http_server_*` by route template and, for Kafka clients, `ep_consumer_*` / `ep_producer_*`
  ([docs/design/observability.md](../../docs/design/observability.md)).
