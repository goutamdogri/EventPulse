# Eventpulse

Event ingestion and analytics pipeline:

```
POST /v1/events -> ingest-api -> Kafka events.raw -+-> sink-clickhouse -> ClickHouse events_raw (+ Path A views) -> query-api
                                                   +-> processor (Path B) -> aggregates.out -> sink-clickhouse -> agg_1m / agg_1h / agg_5m_s1m
```

Postgres keeps metadata, the outbox and the processor's checkpoints. The Stage 1-3 Postgres events sink (`consumer-sink`) was retired in Stage 4 (S4-F9): [docs/design/storage-after-stage-4.md](docs/design/storage-after-stage-4.md).

- What it guarantees, each claim mapped to a test: [docs/delivery-guarantees.md](docs/delivery-guarantees.md)
- Every doc (API contract, crash matrix, ADRs, runbooks): [docs/README.md](docs/README.md)
- Every command: `make help`
