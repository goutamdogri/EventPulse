#!/usr/bin/env bash
# Stage 7 step 3a (make k8s-data-health [RESILIENCE=1]): is the data plane in the cluster healthy?
#   - every StatefulSet / Deployment of ep-data ready
#   - Kafka: every topic of packages/kafka-config exists with its partitions and RF 3, none under-replicated
#   - Postgres: the core replica streams from the primary (and the exporter publishes its lag); every instance answers
#   - Redis: the Sentinels agree on a primary of ep-main; every ring node answers
#   - ClickHouse answers
# RESILIENCE=1 also deletes one Kafka broker pod and the Postgres replica pod and checks both come back with their
# data (same PVC, broker back in every ISR, the replica resumes streaming without a new base backup).
# Summary: .run/k8s/data-health.json.
set -euo pipefail
cd "$(dirname "$0")/../.."
export LOG_TAG=data-health
# shellcheck source=scripts/k8s/lib.sh
. scripts/k8s/lib.sh
NS=${DATA_NS:-ep-data}
OUT=.run/k8s; mkdir -p "$OUT"
declare -A R=(); fail=0
check() { R[$1]="$2"; [ "$2" = ok ] || fail=1; log "$( [ "$2" = ok ] && echo PASS || echo FAIL ) $1${3:+: $3}"; }
psql_in() { k -n "$NS" exec "$1" -c postgres -- sh -c "psql -U \"\$POSTGRES_USER\" -d '$2' -Atqc \"$3\""; }
broker() { k -n "$NS" get pods -l strimzi.io/broker-role=true -o jsonpath="{.items[${1:-0}].metadata.name}"; }
topics() { k -n "$NS" exec "$(broker)" -c kafka -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 "$@"; }

# workloads
nr=$(k get deploy,sts -n "$NS" -o json | jq -r '.items[] | select((.status.readyReplicas // 0) < .spec.replicas) | "\(.kind)/\(.metadata.name)"')
[ -z "$nr" ] && check workloads_ready ok "$(k get sts -n "$NS" --no-headers | wc -l) StatefulSets, $(k get deploy -n "$NS" --no-headers | wc -l) Deployments" || check workloads_ready fail "$nr"
k -n "$NS" get kafka eventpulse -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' | grep -qx True && check kafka_cr_ready ok || check kafka_cr_ready fail

# Kafka topics: the KafkaTopic CRs say what must exist; the brokers say what does
want=$(k -n "$NS" get kafkatopics -o json | jq -r '.items[] | select(.spec.topicName | startswith("_") | not) | "\(.spec.topicName) \(.spec.partitions) \(.spec.replicas)"' | sort)
desc=$(topics --describe 2>/dev/null)
bad=""
while read -r t p rf; do
  [ -z "$t" ] && continue
  line=$(grep -E "^Topic: $t\s" <<<"$desc" | head -1)
  [ -n "$line" ] || { bad+="$t(missing) "; continue; }
  hp=$(grep -oE 'PartitionCount: [0-9]+' <<<"$line" | awk '{print $2}'); hr=$(grep -oE 'ReplicationFactor: [0-9]+' <<<"$line" | awk '{print $2}')
  [ "$hp" = "$p" ] && [ "$hr" = "$rf" ] || bad+="$t($hp/$hr want $p/$rf) "
done <<<"$want"
[ -z "$bad" ] && check kafka_topics ok "$(wc -l <<<"$want") topics, partitions and RF as configured" || check kafka_topics fail "$bad"
urp=$(topics --describe --under-replicated-partitions 2>/dev/null | grep -c Topic || true)
[ "$urp" = 0 ] && check kafka_isr ok "no under-replicated partitions" || check kafka_isr fail "$urp under-replicated partitions"

# Postgres
streaming=$(psql_in postgres-0 postgres "SELECT count(*) FROM pg_stat_replication WHERE application_name = 'postgres-replica' AND state = 'streaming'" 2>/dev/null || echo 0)
[ "$streaming" = 1 ] && check pg_replica_streaming ok "$(psql_in postgres-0 postgres "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn) || ' bytes behind' FROM pg_stat_replication WHERE application_name = 'postgres-replica'")" || check pg_replica_streaming fail "postgres-replica is not streaming from postgres"
lagm=$(k -n "$NS" exec postgres-replica-0 -c exporter -- wget -qO- localhost:9187/metrics 2>/dev/null | grep -c '^pg_replication_lag' || true)
[ "${lagm:-0}" -ge 1 ] && check pg_lag_metric ok "pg_replication_lag* exported by the replica" || check pg_lag_metric fail "no pg_replication_lag metric on the replica's exporter"
down=""
for p in postgres-0 postgres-replica-0 pg-directory-0 pg-shard-2-0 pg-shard-3-0 pg-shard-4-0; do
  k -n "$NS" get pod "$p" >/dev/null 2>&1 || continue
  [ "$(psql_in "$p" postgres 'SELECT 1' 2>/dev/null)" = 1 ] || down+="$p "
done
[ -z "$down" ] && check pg_instances ok || check pg_instances fail "not answering: $down"

# Redis
masters=$(for i in 0 1 2; do k -n "$NS" exec "redis-sentinel-$i" -- redis-cli -p 26379 SENTINEL get-master-addr-by-name ep-main 2>/dev/null | head -1; done | sort -u)
[ "$(wc -l <<<"$masters")" = 1 ] && [ -n "$masters" ] && check sentinel_primary ok "ep-main primary: $masters (3 Sentinels agree)" || check sentinel_primary fail "Sentinels report: $(tr '\n' ' ' <<<"$masters")"
rd=""
for p in $(k -n "$NS" get pods -l 'app.kubernetes.io/component in (redis-ring-limiter,redis-ring-cache)' -o jsonpath='{.items[*].metadata.name}'); do
  [ "$(k -n "$NS" exec "$p" -c redis -- redis-cli ping 2>/dev/null)" = PONG ] || rd+="$p "
done
[ -z "$rd" ] && check redis_rings ok || check redis_rings fail "not answering: $rd"

# ClickHouse
[ "$(k -n "$NS" exec clickhouse-0 -- clickhouse-client -q 'SELECT 1' 2>/dev/null)" = 1 ] && check clickhouse ok "$(k -n "$NS" exec clickhouse-0 -- clickhouse-client -q 'SELECT version()')" || check clickhouse fail

# Resilience: a broker and the Postgres replica come back with their data
if [ "${RESILIENCE:-0}" = 1 ]; then
  b=$(broker 1); pvc_before=$(k -n "$NS" get pod "$b" -o jsonpath='{.spec.volumes[?(@.persistentVolumeClaim)].persistentVolumeClaim.claimName}')
  uid=$(k -n "$NS" get pod "$b" -o jsonpath='{.metadata.uid}')
  log "deleting Kafka broker pod $b (PVC $pvc_before)"
  k -n "$NS" delete pod "$b" --wait=false >/dev/null
  end=$(( $(date +%s) + 300 ))
  until [ "$(k -n "$NS" get pod "$b" -o jsonpath='{.metadata.uid}' 2>/dev/null)" != "$uid" ] && \
        [ "$(k -n "$NS" get pod "$b" -o jsonpath='{.status.containerStatuses[0].ready}' 2>/dev/null)" = true ]; do
    [ "$(date +%s)" -lt "$end" ] || break; sleep 3
  done
  pvc_after=$(k -n "$NS" get pod "$b" -o jsonpath='{.spec.volumes[?(@.persistentVolumeClaim)].persistentVolumeClaim.claimName}' 2>/dev/null)
  for _ in $(seq 1 60); do [ "$(topics --describe --under-replicated-partitions 2>/dev/null | grep -c Topic || true)" = 0 ] && break; sleep 3; done
  urp=$(topics --describe --under-replicated-partitions 2>/dev/null | grep -c Topic || true)
  [ "$pvc_after" = "$pvc_before" ] && [ "$urp" = 0 ] && check broker_restart ok "$b back on $pvc_after, every partition fully in sync again" || check broker_restart fail "PVC $pvc_before -> ${pvc_after:-none}, $urp under-replicated"

  # (admin-api rewrites replication_heartbeat every few seconds, so a marker row would be overwritten: compare WAL
  # positions) the primary keeps writing while the replica is gone; the replica must replay past that point
  log "deleting the Postgres replica pod postgres-replica-0"
  k -n "$NS" delete pod postgres-replica-0 --wait=true >/dev/null
  psql_in postgres-0 eventpulse "UPDATE replication_heartbeat SET writer = 'data-health', ts = clock_timestamp() WHERE id = 1" >/dev/null
  lsn=$(psql_in postgres-0 postgres 'SELECT pg_current_wal_lsn()')
  k -n "$NS" wait --for=condition=Ready pod/postgres-replica-0 --timeout=180s >/dev/null 2>&1 || true
  ok=0
  for _ in $(seq 1 60); do
    [ "$(psql_in postgres-replica-0 postgres "SELECT pg_last_wal_replay_lsn() >= '$lsn'" 2>/dev/null)" = t ] && { ok=1; break; }; sleep 2
  done
  rebased=$(k -n "$NS" logs postgres-replica-0 -c postgres 2>/dev/null | grep -c 'pg_basebackup from' || true)
  [ $ok = 1 ] && [ "$rebased" = 0 ] && check replica_restart ok "postgres-replica resumed from its own volume (no new base backup) and replayed past $lsn, written while it was down" \
    || check replica_restart fail "replayed past $lsn: $ok, base backups in the log: $rebased"
fi

{ printf '{"passed":%s,"checks":{' "$([ $fail = 0 ] && echo true || echo false)"
  first=1; for c in "${!R[@]}"; do [ $first = 1 ] || printf ','; printf '"%s":"%s"' "$c" "${R[$c]}"; first=0; done
  printf '},"at":"%s"}\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"; } | jq . >"$OUT/data-health.json"
log "$([ $fail = 0 ] && echo PASSED || echo FAILED) (.run/k8s/data-health.json)"
exit $fail
