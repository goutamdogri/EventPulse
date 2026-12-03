# Infrastructure

Compose files in `infra/compose/` (`make help` lists the targets):

- `docker-compose.runtime.yml`: Postgres (metadata, outbox, dead-letter index, processor checkpoints), Redis (API idempotency keys), ClickHouse (events and aggregates).
- `docker-compose.kafka.yml`: 3 KRaft brokers, the topics, the Schema Registry.
- `docker-compose.monitoring.yml`, `docker-compose.test.yml`: Prometheus and Grafana, Toxiproxy.

The data flow since Stage 4 (S4-F9 retired the Postgres events sink, `consumer-sink`):

```
ingest-api -> events.raw -+-> sink-clickhouse (raw) -> ClickHouse events_raw        bad data -> events.dlq + Postgres dlq_meta
                          +-> processor -> aggregates.out -> sink-clickhouse (agg) -> agg_1m / agg_1h / agg_5m_s1m
                                    \-> events.late -> sink-clickhouse (late) -> late_events
admin-api -> Postgres (tenants, tenant_config, outbox) -> outbox-relay -> config.changed
```

What lives where and why: [docs/design/storage-after-stage-4.md](../docs/design/storage-after-stage-4.md).

## CPU governor

It forces all CPU cores to run at their maximum clock speed by switching the power scaling governor to performance mode.

```bash
sudo cpupower frequency-set -g performance
```
