# query-api

Stage 4 (S4-F8). A read-only HTTP API over ClickHouse, on port 8050. It serves tenant-scoped aggregates from Path B
(the stream processor) or Path A (the materialized views), raw event lookup and keyset pagination, and the end-to-end
freshness measured by its own prober. The contract is in [docs/api-contract.md](../../docs/api-contract.md#query-api-s4-f8-servicesquery-api-port-8050).

```
Authorization: Bearer <key> --(packages/tenant-auth: api_keys in Postgres, cached)--> tenant
   -> QueryRepository: a committed SQL file (clickhouse/queries/path_b | path_a | raw), query parameters only,
      tenant_id = {tenant:String} first, SETTINGS SQL_tenant_id = <tenant>
   -> ClickHouse as query_api: read-only, bounded, row policy tenant_scope on every tenant table
```

| Endpoint | |
| --- | --- |
| `GET /v1/aggregates?window=1m\|1h\|5m_s1m&from&to[&type][&source=processor\|mv][&final_only]` | windows whose start is in [from, to), aligned |
| `GET /v1/aggregates/top-types?from&to[&limit][&source]` | types ranked by count |
| `GET /v1/events/:event_id` | one raw event; another tenant's id is a 404 |
| `GET /v1/events?from&to[&type][&limit][&cursor]` | raw events, keyset pagination, signed cursor |
| `GET /v1/freshness` | the prober's p50 / p99 per path |
| `GET /healthz`, `/readyz` (ClickHouse answers as query_api), `/metrics` | |

## Run

```bash
cp services/query-api/.env.example services/query-api/.env   # DATABASE_URL, CLICKHOUSE_QUERY_PASSWORD, CURSOR_SECRET, PROBE_API_KEY
make migrate ch-migrate && scripts/seed-tenants.sh               # api_keys (hashed) incl. the __probe key; row policies
make query-start                                                 # or make up (starts it with the rest)
curl -s -H "authorization: Bearer $KEY" 'localhost:8050/v1/aggregates?window=1m&from=2026-11-28T10:00:00Z&to=2026-11-28T11:00:00Z'
make freshness KEY=$KEY
```

## Tests

- `pnpm --filter @eventpulse/query-api test`: range validation and alignment, the cursor, quantiles, and a static
  check that every SQL file filters on the tenant first.
- `make test-e2e-query`:
  - **tenant scoping** for every endpoint, both auth sources, and the row policy as `query_api`;
  - **correctness** against the SQL reference (both sources, every window);
  - range edges, pagination (with ties), validation and metrics.
- `tests/stream/test/freshness.e2e-spec.ts` runs the prober for 60 s against a whole pipeline and writes
  `docs/generated/freshness.json`.
- `make ch-generate N=100000000 && make ch-bench` benchmarks the dashboard queries and writes
  `docs/generated/query-bench.json`.

## Settings

See `src/config.ts` (header) and `.env.example`.

## Health, shutdown and configuration (Stage 7, S7-F1)

- `GET /healthz`: 200 while the process runs. No dependency is checked, so a database or broker outage never makes
  an orchestrator restart a process that would recover by itself (notebook/ops-notes.md).
- `GET /readyz`: 200 only when every critical check passes; the body lists each check with its detail. Checks: clickhouse (a SELECT 1 as query_api in the background every 2 s).
  503 from the first moment of a shutdown.
- Shutdown (SIGTERM / SIGINT, packages/lifecycle): readiness false, then drain_http -> close_app (`app.close()`: pools, the freshness prober); each phase time-boxed, the whole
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
