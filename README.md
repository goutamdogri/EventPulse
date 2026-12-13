# Eventpulse

Multi-tenant event ingestion and analytics pipeline:

```
POST /v1/events -> Envoy -> ingest-api -> Kafka events.raw -+-> sink-clickhouse -> ClickHouse events_raw (+ Path A views) -> query-api <- Envoy <- GET /v1/events, /v1/aggregates
                                                            +-> processor (Path B) -> aggregates.out -+-> sink-clickhouse -> agg_1m / agg_1h / agg_5m_s1m
                                                                                                      +-> rule-engine -> actions.pending -> notifier -> webhooks
admin-api -> sharded Postgres (directory + shards: tenants, keys, rules, outbox, checkpoints) -> outbox-relay -> config.changed
```

- Postgres keeps metadata, the outbox and the processor's checkpoints, sharded by tenant since Stage 6. The Stage 1-3
  Postgres events sink was retired in Stage 4 (S4-F9):
  [docs/design/storage-after-stage-4.md](docs/design/storage-after-stage-4.md).
- **Running it (Stage 7):**
  - every service runs on Kubernetes with one Helm chart per service and values per environment;
  - `make up` is the Docker Compose stack;
  - `make k8s-up` brings up the local k3d cluster: Envoy edge, HPA and KEDA autoscaling, Prometheus, Tempo, Loki,
    SLOs and burn-rate alerts;
  - the cloud environment is created and destroyed by Terraform.
  - Namespaces, paths and local vs cloud: [docs/design/deployment.md](docs/design/deployment.md).

## Further reading

- What it guarantees, each claim mapped to a test: [docs/delivery-guarantees.md](docs/delivery-guarantees.md)
- SLOs and alerts: [docs/slo.md](docs/slo.md), [docs/alerts.md](docs/alerts.md); incidents and postmortems:
  [docs/runbooks/incident-response.md](docs/runbooks/incident-response.md)
- Every doc (API contract, crash matrix, ADRs, runbooks): [docs/README.md](docs/README.md)
- Every command: `make help`
