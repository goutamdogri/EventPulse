# tenant-migrator (S6-F6): tenant moves between shards

Source: `src/main.ts` (endpoints in its header comment), `src/config.ts`.

## Health, shutdown and configuration (Stage 7, S7-F1)

- `GET /healthz`: 200 while the process runs. No dependency is checked, so a database or broker outage never makes
  an orchestrator restart a process that would recover by itself (notebook/ops-notes.md).
- `GET /readyz`: 200 only when every critical check passes; the body lists each check with its detail. Checks: directory (the shard directory answers: background read every 2 s).
  503 from the first moment of a shutdown.
- Shutdown (SIGTERM / SIGINT, packages/lifecycle): readiness false, then stop_workers (finish the current batch, release the leases) -> close_clients -> drain_http; each phase time-boxed, the whole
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
