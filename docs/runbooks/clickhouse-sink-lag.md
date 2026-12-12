# Runbook: the ClickHouse raw sink is lagging (S4-F1)

**When:**

- `ep_ch_sink_consumer_lag` keeps rising for group `sink-clickhouse`, or `ep_ch_sink_ingest_to_stored_seconds` p99 climbs.
- `ep_ch_sink_paused_partitions` > 0, or `/readyz` of sink-clickhouse (:8030) returns 503.
- Dashboards show old numbers while ingest is healthy.

**What it means:** events are safe in Kafka (`events.raw`, acks=all). Ingest is not affected. What suffers is freshness: `events_raw`, and everything built on it, falls behind. The sink never dead-letters records because ClickHouse is down. It retries the same batch, with the same dedup token, until ClickHouse accepts it.

## 1. Look

```bash
make sink-ch-stats        # per partition: buffered, paused, retrying, attempt, last token, last error; dedup hits; lag
curl -s localhost:8030/metrics | grep -E 'ep_ch_sink_(retries|batches|paused|clickhouse_up|consumer_lag)'
make ch-parts             # parts per partition
```

| Signal | Meaning | Go to |
| --- | --- | --- |
| `clickhouse_up` = 0, `retries_total{error="ECONNREFUSED"/"Timeout..."}` rising | ClickHouse down or unreachable | 2 |
| `retries_total{error="TOO_MANY_PARTS"}` or `"MEMORY_LIMIT_EXCEEDED"` | ClickHouse up but refusing or overloaded | 3 |
| `retries_total{error="UNKNOWN_TABLE"/"NO_SUCH_COLUMN_IN_TABLE"/"AUTHENTICATION_FAILED"}` | Config error: schema not migrated, wrong credentials | 4 |
| `retries_total{error="poison_blocked"}` | A poison record with `SINK_DLQ_ENABLED=false` | 5 |
| No retries, lag rising, `batch_rows` p50 near `CH_BATCH_MAX_ROWS` | The sink is the bottleneck (throughput) | 6 |

## 2. ClickHouse down

```bash
docker ps --filter name=ep-clickhouse; docker logs --tail 50 ep-clickhouse
curl -s localhost:8123/ping
```

Bring it back (`make ch-up`). The sink resumes on its own. Retries back off up to `CH_RETRY_MAX_MS`, so the first retry after recovery can take that long. Expect the drain to take `lag / insert rate`. Nothing needs replaying: the paused partitions were never committed past the failed batch.

## 3. ClickHouse refusing inserts

- **TOO_MANY_PARTS:** merges cannot keep up with the number of inserts. Check `make ch-parts` and `SELECT * FROM system.merges`. The usual cause is batches that are too small (many partitions × short `CH_FLUSH_INTERVAL_MS` × low traffic), or late data spread over many day partitions. **Do not lower the batch size under pressure**: it makes this worse. Raise `CH_FLUSH_INTERVAL_MS` (freshness gets worse, part count gets better), or lower the number of sink instances × partitions.
- **MEMORY_LIMIT_EXCEEDED:** a huge batch or a heavy concurrent query. Lower `CH_BATCH_MAX_BYTES`, and look in `system.query_log` for the expensive query (`clickhouse/queries/diagnostics/query-cost.sql`).

## 4. Config errors

These block, by design, instead of dead-lettering good data. Run `make ch-status` (are migrations pending?) and `make ch-migrate`, then check `CLICKHOUSE_USER` and `CLICKHOUSE_PASSWORD` in `services/sink-clickhouse/.env` against `infra/compose/.env`. The sink resumes on the next retry.

## 5. Poison with the DLQ off

`SINK_DLQ_ENABLED=false` makes a poison record block its partition (the Stage 2 behavior). Turn the DLQ back on and restart the sink. The record goes to `events.dlq` and `dlq_meta`, and from there to [DLQ triage and replay](dlq-triage-and-replay.md).

## 6. Throughput

- More partitions in parallel: `CONSUMER_PARTITIONS_CONCURRENTLY` (default 6), or more sink instances (up to the partition count of `events.raw`).
- Bigger batches: `CH_BATCH_MAX_ROWS`. Each INSERT costs a part, so fewer, bigger inserts are cheaper for ClickHouse.
- `CH_ASYNC_INSERT=true` lets ClickHouse batch server-side. Measure it (W6) and read ADR 0010 on dedup with async inserts first.

## Afterwards

- Raw rows are exact under `FINAL` (ADR 0010). A crash or retry during the incident leaves no copies, except for batches cut by the time trigger, which merges collapse. `clickhouse/queries/diagnostics/sink-inserts.sql` shows how many blocks were dropped by their dedup token.
- If the outage lasted longer than the retention of `events.raw` (`EVENTS_RAW_RETENTION_MS`), records older than that were deleted from Kafka before the sink read them. That is the one way this incident loses data. Check the lag against the retention early.

## On Kubernetes (Stage 7)

The `make` targets above talk to the compose host ports. Against the k3d cluster (or the cloud, with its context) the
same checks are:

| Compose | Kubernetes |
| --- | --- |
| docker logs ep-clickhouse | `kubectl --context k3d-eventpulse -n ep-data logs clickhouse-0 --tail 100` |
| make ch-status / ch-parts | `kubectl --context k3d-eventpulse -n ep-data exec clickhouse-0 -- clickhouse-client -q "SELECT table, count() FROM system.parts WHERE active GROUP BY table"` |
| make sink-ch-stats | `kubectl --context k3d-eventpulse -n ep-app port-forward deploy/sink-clickhouse 8030` then `curl localhost:8030/debug/stats` |
| scripts/lag.sh | `make k8s-status` (consumer lag from kafka-exporter) |

Logs of any service: `kubectl --context k3d-eventpulse -n ep-app logs deploy/<service> --tail 200`, or Loki `{service="<service>"}` in Grafana.
