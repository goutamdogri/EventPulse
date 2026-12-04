# rule-engine (Stage 5, S5-F7 / S5-F8)

Evaluates the tenants' alert rules on the closed windows of `aggregates.out` (the processor's output) and writes alert
transitions (FIRING / RESOLVED) with their actions. Design: [docs/rule-engine.md](../../docs/rule-engine.md),
[ADR 0018](../../docs/adr/0018-rule-evaluation-and-idempotency.md). Guarantee: G22 in
[delivery guarantees](../../docs/delivery-guarantees.md).

```
aggregates.out ──► assemble windows ──► evaluate when closed ──► alerts + alert_transitions + actions + outbox (one tx)
config.changed ──► reload a rule                                    └──► actions.pending (relay) ──► notifier
```

- **One active engine:** a Postgres advisory lock (`RULE_LOCK_NAME`); a standby polls for it. The leader holds every
  partition of `aggregates.out`, and its offsets are stored with its writes (`rule_engine_offsets`).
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
