#!/usr/bin/env bash
# CLEAN SLATE (destructive), S4-F9 layout: empties the analytics store (ClickHouse events_raw, late_events, the Path A
# targets and the Path B tables), deletes the processor's checkpoints, deletes + recreates events.raw / events.dlq /
# events.late / aggregates.out, and deletes the consumer groups that read them. Postgres metadata (tenants, config,
# outbox, dlq_meta) is kept.
# Asks for confirmation. Refuses while any pipeline service is running (make down first).
set -euo pipefail
cd "$(dirname "$0")/.."
for port in 8000 8030 8040; do
  if curl -sf "localhost:$port/healthz" >/dev/null 2>&1; then echo "something is running on :$port: stop the pipeline first (make down)"; exit 1; fi
done
set -a; . infra/compose/.env; set +a
CH_DB="${CLICKHOUSE_DB:-eventpulse}"
TABLES="events_raw late_events agg_1m_mv_target agg_1h_mv_target agg_1m agg_1h agg_5m_s1m"
KGROUPS="sink-clickhouse sink-clickhouse-late sink-clickhouse-agg processor"
TOPICS="events.raw events.dlq events.late aggregates.out"
echo "This DELETES every row of ClickHouse ${CH_DB}.{$(echo $TABLES | tr ' ' ',')}, the processor's checkpoints,"
echo "all records of $(echo $TOPICS | tr ' ' ',') and the groups $(echo $KGROUPS | tr ' ' ',')."
read -r -p 'Type "reset" to continue: ' answer
[ "$answer" = reset ] || { echo "aborted"; exit 1; }
for t in $TABLES; do
  docker exec ep-clickhouse clickhouse-client --user "${CLICKHOUSE_USER:-eventpulse}" --password "$CLICKHOUSE_PASSWORD" -d "$CH_DB" -q "TRUNCATE TABLE IF EXISTS $t" && echo "clickhouse $t truncated"
done
docker exec ep-postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -qc "DELETE FROM processor_state; DELETE FROM processor_checkpoint;" && echo "processor checkpoints deleted"
K="docker exec ep-kafka1 /opt/kafka/bin"
for g in $KGROUPS; do
  $K/kafka-consumer-groups.sh --bootstrap-server kafka1:19092 --delete --group "$g" >/dev/null 2>&1 && echo "group $g deleted" || echo "group $g did not exist"
done
for t in $TOPICS; do $K/kafka-topics.sh --bootstrap-server kafka1:19092 --delete --topic "$t" >/dev/null 2>&1 || true; done
for _ in $(seq 1 30); do $K/kafka-topics.sh --bootstrap-server kafka1:19092 --list | grep -qE '^(events\.(raw|dlq|late)|aggregates\.out)$' || break; sleep 1; done
docker start -a ep-kafka-init | tail -n 12   # recreates the topics and prints leader / ISR
