# admin-api (Stage 3 S3-F4, Stage 5 S5-F6)

Admin API for everything about a tenant: the config document, limits, alert rules, webhook endpoints and API keys.
Every write and the `config.changed` event(s) announcing it are written in **one Postgres transaction** (transactional
outbox, [ADR 0007](../../docs/adr/0007-polling-outbox-vs-cdc.md)). The events are then published by
[`services/outbox-relay`](../outbox-relay/README.md).

**Why a separate service, not a module of ingest-api:** the ingest hot path has no dependency on Postgres. Its
failure modes (Kafka down: 503, Redis down: fail open) are the ones measured in Stage 2 and 3. Putting config
writes there would add a database connection pool and a new way to fail to every ingest instance.

## Endpoints

All routes under `/v1/admin` need `Authorization: Bearer <ADMIN_API_KEY>` (not a tenant key). `:t` is the tenant id.

| Method | Path | What |
| --- | --- | --- |
| `GET` | `/v1/admin/tenants/:t/config` | `{tenant_id, config, version, updated_at}`, `ETag`. Version 0 and `{}` when the tenant has no config yet. |
| `PUT` | `/v1/admin/tenants/:t/config` | Body `{config}` replaces the whole document. `If-Match` optional. |
| `GET` | `/v1/admin/tenants/:t/limits` | `{tenant_id, limits, source, version, updated_at}`. `source` is `row` or `default`; version 0 = defaults. |
| `PUT` | `/v1/admin/tenants/:t/limits` | Body = the whole limits document (every field, not wrapped). `If-Match` optional. |
| `DELETE` | `/v1/admin/tenants/:t/limits` | Back to the defaults. |
| `POST` | `/v1/admin/tenants/:t/endpoints` | Create a webhook endpoint. **201 with `secret`, the only time it is ever returned.** `Location`. |
| `GET` | `/v1/admin/tenants/:t/endpoints`, `.../endpoints/:id` | List / one. Never the secret. |
| `PUT` | `/v1/admin/tenants/:t/endpoints/:id` | Replace url, description, enabled, max_concurrency, timeout_ms. `If-Match` optional. |
| `POST` | `/v1/admin/tenants/:t/endpoints/:id/rotate-secret` | S5-F9: a new signing secret, **200 with `secret`, the only time it is returned**, and `previous_secret_valid_until`. Both secrets sign until then (`WEBHOOK_SECRET_OVERLAP_S`, 24 h). `If-Match` optional. |
| `GET` | `/v1/admin/tenants/:t/endpoints/:id/health` | S5-F8: breaker state per notifier instance and the last hour of deliveries. |
| `DELETE` | `/v1/admin/tenants/:t/endpoints/:id[?force=true]` | Soft delete. **409** with `rule_ids` while enabled rules use it; `force=true` disables those rules in the same transaction. |
| `POST` | `/v1/admin/tenants/:t/rules` | Create a rule. 201, `Location`. 409 at `max_rules`. |
| `GET` | `/v1/admin/tenants/:t/rules[?enabled=true\|false]`, `.../rules/:id` | List / one. |
| `PUT` | `/v1/admin/tenants/:t/rules/:id` | Replace the definition (and `enabled` if given). `If-Match` optional. |
| `PATCH` | `/v1/admin/tenants/:t/rules/:id` | `{enabled}` only. |
| `DELETE` | `/v1/admin/tenants/:t/rules/:id` | Soft delete. |
| `POST` | `/v1/admin/tenants/:t/api-keys` | `{label?}` → 201 with `api_key` (`epk_...`), **returned once**; only its sha256 (`key_hash`) is stored. |
| `GET` | `/v1/admin/tenants/:t/api-keys` | `key_hash`, label, created_at, revoked_at. |
| `DELETE` | `/v1/admin/tenants/:t/api-keys/:keyHash` | Revoke. Revoking an already revoked key is a 200 with no new event. |
| `GET` | `/v1/admin/tenants/:t/alerts[?state=FIRING]` | S5-F7: every (not deleted) rule with its current alert state (`state`, `alert_id`, `transition_seq`, streaks, `last_window_start`, `cooldown_until`) and `counts` per state. From the rule engine's Redis mirror `alert:{t}:{rule_id}`, else Postgres `alerts` (`source: redis \| postgres \| none`). Never writes the mirror. |
| `GET` | `/v1/admin/tenants/:t/alerts/history[?rule_id=&limit=100]` | `alert_transitions`, newest first (limit 1..1000). |
| `GET` | `/v1/admin/tenants/:t/usage?from=&to=` | S5-F3: daily `allowed` / `denied` / `payload` counts written by ingest-api (`usage:{t}:<yyyymmdd>` in the main Redis, `REDIS_*`), UTC days, default the last 7, at most 35. 503 when Redis is down. Read only. |
| `GET` | `/healthz`, `/readyz`, `/metrics`, `/debug/stats` | `readyz` = Postgres answers and the `config.changed-value` schema id is known. |
| `GET/POST/DELETE` | `/debug/faults` | Fault injector (needs `DEBUG_FAULTS=true`). |

Every write response carries the entity, its new `version` (and `ETag`), plus `event_id`, `outbox_id` and
`tenant_version` (the `version` of the `config.changed` event, see below). Deletes return
`{..., deleted: true, event_id, outbox_id, tenant_version}`.

## One write path ([`src/common/tenant-write.service.ts`](src/common/tenant-write.service.ts))

```
BEGIN
  SELECT config_version FROM tenants WHERE tenant_id = $1 FOR UPDATE      404 unknown tenant; serializes ALL writes of a tenant
  entity checks (If-Match 412, max_rules 409, endpoint references 400/409) and the entity write
  per change to announce:
    UPDATE tenants SET config_version = config_version + 1                 one version per event
    snapshot (config + effective limits + endpoint ids), read in this transaction
    enqueue(config.changed)                                                packages/outbox
  crash / error point admin:after-update-before-commit
COMMIT
```

Either the change and all its outbox rows commit, or nothing does. One request can emit several events
(`DELETE endpoint?force=true`: one per disabled rule, then the endpoint), each with its own version.

**Two versions:**

- The entity's own `version` (config document, limits row, rule, endpoint): what `ETag` / `If-Match` use.
- `tenants.config_version` (`tenant_version` in responses): bumped once per event of ANY kind. It is the `version`
  of `config.changed` since Stage 5, so "apply if newer" works across kinds. Migration 0012 started it at the
  tenant's `tenant_config.version`, so consumers that already hold version N do not ignore the next event.

**Limits `version` after DELETE:** the row is removed, so `version` goes back to 0, and the next PUT makes it 1 again.
A client holding a stale `If-Match: "1"` from before the reset could then match. Use `tenant_version` when that matters.

## Responses

| Status | When |
| --- | --- |
| 200 / 201 | Committed. The event(s) will be published at least once. |
| 400 | Invalid body (`{error: "invalid", errors: [{path, message}]}` for limits, rules, endpoints), malformed `If-Match`, bad tenant id, `rate_limit_per_s` in a config. S5-F9: `{error: "blocked_destination", reason, message}` for an endpoint URL that points at (or resolves to) a blocked address, an internal name, a port outside `WEBHOOK_ALLOWED_PORTS`, or that does not resolve; one `webhook_security_audit` row each ([webhook security](../../docs/webhook-security.md)). |
| 401 | Missing or wrong admin key. |
| 404 | Unknown tenant, rule, endpoint or API key (deleted ones included). |
| 409 | `max_rules` reached (`max_rules` in the body); endpoint still used by enabled rules (`rule_ids`). |
| 412 | Stale `If-Match` (`current_version` in the body). |
| 413 | Body over `BODY_LIMIT` (16 kb). |
| 503 + `Retry-After` | Postgres unreachable, schema id not known yet, or `WEBHOOK_SECRET_KEY` unset (endpoint create). Nothing happened. |
| 500 | Anything else. Rolled back: nothing happened. |

**`If-Match`:** absent = last writer wins; `"3"`, `W/"3"` or a list = the current version must be one of them;
`"0"` = only if it does not exist yet (config, limits); `*` = only if it exists.

**No-op writes** (same content as stored) still get a new version and an event. Consumers apply the same snapshot again.

## Documents

**Config** (`PUT .../config`, body `{config}`): known keys only, all optional. Unknown key: 400.

| Key | Type |
| --- | --- |
| `retention_days` | int 1..3650 |
| `allowed_event_types` | up to 200 strings of `[A-Za-z0-9_.:-]`, each at most 64 characters |
| `pii_fields` | up to 100 strings, each at most 128 characters |
| `features` | up to 50 snake_case keys, boolean values |
| `paused` | boolean |

`rate_limit_per_s` (Stage 3) moved to `/limits` in Stage 5: migration 0012 moved stored values (burst = 2 × rate), and
the key is now a 400 that says where it went.

**Limits** (`PUT .../limits`, every field required; defaults and bounds in [`packages/tenant-config`](../../packages/tenant-config/src/limits.ts)):

| Field | Default | Bounds |
| --- | --- | --- |
| `rate_per_s` | 100 | 0.001..1,000,000, at most 3 decimals |
| `burst` | 200 | ≥ ceil(rate_per_s) |
| `max_payload_bytes` | 65536 | 256..`LIMITS_MAX_PAYLOAD_BYTES` (the ingest `BODY_LIMIT` ceiling) |
| `max_inflight` | 64 | 1..10,000 |
| `action_rate_per_min` | 60 | 1..100,000 |
| `action_concurrency` | 4 | 1..256 |
| `max_rules` | 100 | 0..10,000 |

**Rule** (validated and normalized by [`packages/rules`](../../packages/rules/src/model.ts) `parseRule`; an optional
top-level `enabled` is accepted too):

```json
{ "name": "too many errors", "metric": "count", "event_type": "error", "window": "1m",
  "condition": { "op": ">", "value": 100, "clear_value": 80 },
  "for_windows": 2, "clear_windows": 1, "cooldown_s": 300, "severity": "critical",
  "action": { "type": "webhook", "endpoint_id": "e_01J..." } }
```

The endpoint must be the tenant's, not deleted, and enabled (400 at `action.endpoint_id`). Re-enabling a rule
(PATCH / PUT) checks that again. Deleted rules do not count against `max_rules`.

**Endpoint:** `url` (absolute, `https` unless `WEBHOOK_ALLOW_HTTP=true`, no credentials, no fragment, ≤ 2048),
`description` (≤ 256), `enabled` (true), `max_concurrency` (1..32, default 2), `timeout_ms` (100..15000, default 5000).
The signing secret (`whsec_...`) is generated by the server, stored AES-256-GCM encrypted with `WEBHOOK_SECRET_KEY`
([`packages/webhook-signing`](../../packages/webhook-signing/src/secrets.ts)), returned in the create response only
(`Cache-Control: no-store`), never logged and never in `config.changed`.

## `config.changed` v2

Avro `schemas/config/v2.avsc` (FULL_TRANSITIVE with v1). Every event carries the tenant's whole snapshot at its version:
`config_json` (the config document, as in v1), `limits_json` (the effective limits, with `source` and `version`),
`endpoint_ids`, plus what changed: `kind` (`tenant_config`, `limits`, `rule`, `endpoint`, `api_key`), `entity_id`,
`entity_version`, `deleted`, `entity_json` (the entity as the API returns it; null on delete). Headers `event_id`,
`version`, `kind`, `content-type`.

## Run

```bash
cp .env.example .env                          # ADMIN_API_KEY (>= 16 chars), DATABASE_URL, WEBHOOK_SECRET_KEY
make migrate && make schemas && make seed-tenants
make admin-start                              # :8020
curl -s -X PUT localhost:8020/v1/admin/tenants/acme/limits -H "authorization: Bearer $ADMIN_API_KEY" \
  -H 'content-type: application/json' -H 'if-match: "0"' \
  -d '{"rate_per_s":500,"burst":1000,"max_payload_bytes":65536,"max_inflight":64,"action_rate_per_min":60,"action_concurrency":4,"max_rules":100}'
```

`WEBHOOK_SECRET_KEY`: 32 random bytes, base64 / base64url / hex (`openssl rand -base64 32`). Without it everything
works except endpoint creation (503).

## Metrics

| Metric | What |
| --- | --- |
| `ep_admin_writes_total{kind,outcome}` | Every write. `kind`: `tenant_config`, `limits`, `rule`, `endpoint`, `api_key`. `outcome`: `ok`, `invalid`, `not_found`, `conflict`, `precondition_failed`, `unavailable`, `error` |
| `ep_admin_write_duration_seconds{kind}` | Write latency (lock, write, version bump, snapshot, enqueue, commit) |
| `ep_admin_config_puts_total{result}` | Stage 3 series: config document PUTs only |
| `ep_admin_config_put_seconds` | Stage 3 series: config PUT latency |
| `ep_outbox_enqueued_total{topic}` | Committed outbox rows |

## Tests

- Unit (`pnpm test`): the config DTO and `If-Match`. The rule, limits and secret logic is tested in its package.
- Integration (`pnpm test:integration`, Postgres test database + schema registry): `test/admin-writes.int-spec.ts`
  covers one outbox row per write with version = `tenants.config_version`, 412, `max_rules`, endpoint references and
  the 409 / force delete, secrets returned once and never in events, rollback on an injected error, and concurrent
  writes of every kind giving versions 1..N without gaps.
- End to end, as real processes: `tests/correctness/test/outbox.e2e-spec.ts` (config and limits through the relay,
  rollback, crash point). The crash matrix covers `admin:after-update-before-commit`.

## Health, shutdown and configuration (Stage 7, S7-F1)

- `GET /healthz`: 200 while the process runs. No dependency is checked, so a database or broker outage never makes
  an orchestrator restart a process that would recover by itself (notebook/ops-notes.md).
- `GET /readyz`: 200 only when every critical check passes; the body lists each check with its detail. Checks: postgres (background SELECT 1 every 2 s), schema (the config.changed schema id is known).
  503 from the first moment of a shutdown.
- Shutdown (SIGTERM / SIGINT, packages/lifecycle): readiness false, then drain_http -> close_app (`app.close()`: pools, producer); each phase time-boxed, the whole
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
