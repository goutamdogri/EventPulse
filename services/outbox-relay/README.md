# outbox-relay (Stage 3, S3-F4)

Publishes committed `outbox` rows to Kafka. It is a small `node:http` process around `PollingRelay` from
[`packages/outbox`](../../packages/outbox/src/relay.ts). Design and measurements:
[ADR 0007](../../docs/adr/0007-polling-outbox-vs-cdc.md). When it is stuck:
[runbook](../../docs/runbooks/outbox-stuck.md).

## One cycle

1. **Claim** (its own committed transaction): `attempts + 1` on the oldest `RELAY_BATCH_SIZE` unpublished rows, `FOR UPDATE SKIP LOCKED`.
2. **Lock** the claimed rows in the publish transaction. Crash point `relay:before-publish`.
3. **Produce** with the idempotent producer, `acks=all`, adding an `outbox_id` header, and wait for every ack. Crash point `relay:after-publish-before-mark`.
4. **Mark** `published_at`. Crash point `relay:after-mark-before-commit`. Then `COMMIT`.

The guarantees that follow:

- **At least once.** A crash after the produce republishes the batch. `attempts > 1` stays as evidence, counted by `ep_outbox_republished_total`.
- **Nothing is ever dropped.** If Kafka or Postgres is down, the cycle rolls back and the relay backs off with jitter.

## Single active relay

`RELAY_MODE=single` (the default): the relay holding `pg_try_advisory_lock(RELAY_LOCK_KEY)` publishes. Run a second one with `PORT=8022 make relay-start`: it stands by and takes over when the leader's session dies (SIGKILL, lost connection) or when the leader stops. That is what keeps a tenant's changes in version order on the topic.

`RELAY_MODE=multi` removes the lock, for experiment C8 only. It measured 45 order violations in 1,000 changes.

## Run

```bash
cp .env.example .env            # DATABASE_URL (same database as admin-api)
make relay-start                # :8021; make up starts it when .env exists
make outbox                     # leader, backlog, published / republished, last error
```

Every variable is described in [`src/config.ts`](src/config.ts). The main ones:

| Variable | Default | What |
| --- | --- | --- |
| `RELAY_MODE` | `single` | `multi` = no lock (C8) |
| `RELAY_BATCH_SIZE` | 100 | Rows per cycle |
| `RELAY_POLL_MS` | 200 | Idle poll. `LISTEN outbox_new` wakes it at commit (p50 7.4 ms, p99 16.7 ms) |
| `RELAY_SEND_TIMEOUT_MS` | 10000 | librdkafka `message.timeout.ms` |
| `RELAY_RETENTION_MS` | 7 days | Published rows older than this are deleted |
| `RELAY_TOPICS` | (all) | Only these topics (tests) |
| `OUTBOX_RELAY_ENABLED` | true | `false` = serve health and metrics, publish nothing |

## Endpoints and metrics

Endpoints: `/healthz`, `/readyz` (Postgres and the producer; a standby is ready), `/metrics`, `/debug/stats`, and `/debug/faults` (needs `DEBUG_FAULTS=true`).

| Metric | What |
| --- | --- |
| `ep_outbox_unpublished` | Unpublished rows (partial index count, every `OUTBOX_GAUGE_POLL_MS`) |
| `ep_outbox_oldest_unpublished_age_seconds` | The stuck signal |
| `ep_outbox_published_total{topic}` | Rows published |
| `ep_outbox_republished_total{topic}` | Rows published with attempts > 1: an upper bound on duplicates |
| `ep_outbox_publish_latency_seconds` | `created_at` to `published_at` |
| `ep_outbox_relay_is_leader` | 1 on the active relay |
| `ep_outbox_relay_cycle_failures_total` | Rolled-back cycles |
| `ep_outbox_retention_deleted_total` | Rows removed by retention |

## Tests

- Unit: config parsing.
- End to end (`tests/correctness`):
  - `outbox.e2e-spec.ts`: crash points, two relays (failover and multi mode), retention, lock release, latency.
  - `outbox-kafka-down.e2e-spec.ts`: 30 s outage.
- The crash matrix covers the `relay:*` rows.

## Health, shutdown and configuration (Stage 7, S7-F1)

- `GET /healthz`: 200 while the process runs. No dependency is checked, so a database or broker outage never makes
  an orchestrator restart a process that would recover by itself (notebook/ops-notes.md).
- `GET /readyz`: 200 only when every critical check passes; the body lists each check with its detail. Checks: postgres (background SELECT 1 every 2 s), kafka_producer (connected). A standby is ready: it can take over.
  503 from the first moment of a shutdown.
- Shutdown (SIGTERM / SIGINT, packages/lifecycle): readiness false, then stop_relays (stop polling, finish the in-flight batch, release every leader lock: a standby takes over at once) -> close_clients -> drain_http; each phase time-boxed, the whole
  within `SHUTDOWN_DEADLINE_MS` (default 25000, exit 1 past it); exit 0. A second signal exits at once. Phase
  durations: `ep_shutdown_phase_seconds{phase}` and one log line each.
- Configuration: environment only (`--env-file-if-exists=.env` on a laptop). Every variable this service reads:
  [CONFIG.md](CONFIG.md) (generated: `make config-docs`). Any variable can come from a file (`X_FILE`, for
  Kubernetes Secrets). A bad or missing value exits 78 with the full list of problems.
- Heap: the startup log prints the V8 heap limit against the container memory limit (warning above 85%); the chart
  sets `NODE_OPTIONS=--max-old-space-size` to 75% of the limit.
- Logs and metrics (Stage 7, S7-F8): JSON lines through packages/logger (`LOG_LEVEL`; `src/log.ts`), the standard metrics
  `ep_build_info`, `http_server_*` by route template and, for Kafka clients, `ep_consumer_*` / `ep_producer_*`
  ([docs/design/observability.md](../../docs/design/observability.md)).
