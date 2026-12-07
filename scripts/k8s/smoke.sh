#!/usr/bin/env bash
# Stage 7 step 3b (make k8s-smoke; the last step of make k8s-up; reused by CD in step 7b): is the deployed system
# alive end to end? Exit 0 = yes. Summary: .run/k8s/smoke.json.
#
#   1. every Deployment and StatefulSet of ep-app / ep-data is fully ready (their /readyz is the readiness probe)
#   2. through the edge: a new tenant through admin-api, an API key for it, one event with x-ep-trace: 1 to
#      ingest-api, then query-api until the event is in the raw lookup and in the 1-minute aggregate (Path A, the
#      ClickHouse MV): both within the freshness SLO (FRESHNESS_SLO_S, default 5 s, PRD)
#   3. every consumer group of the pipeline has members (Kafka, from a broker pod)
#   4. no pod of ep-app / ep-data restarted during the smoke
#   SMOKE_ALERT=1: also the alert path (a rule fires, the notifier delivers to webhook-sim; the delivery SLI has data)
# "The edge" is Envoy (step 5): EDGE_URL, default http://localhost:18080 (k3d maps it to Envoy's NodePort). EDGE_URL=
# (empty) falls back to a kubectl port-forward to each API Service, bypassing Envoy (to tell an edge problem apart).
set -euo pipefail
cd "$(dirname "$0")/../.."
export LOG_TAG=smoke
# shellcheck source=scripts/k8s/lib.sh
. scripts/k8s/lib.sh
SLO_S=${FRESHNESS_SLO_S:-5}
DATA_NS=${DATA_NS:-ep-data}
OUT=.run/k8s; mkdir -p "$OUT"
GROUPS_EXPECTED=${GROUPS_EXPECTED:-sink-clickhouse sink-clickhouse-agg processor rule-engine notifier}
declare -A R=()   # results
fail=0
check() { # name ok|fail detail
  R[$1]="$2"; [ "$2" = ok ] || fail=1
  log "$( [ "$2" = ok ] && echo PASS || echo FAIL ) $1${3:+: $3}"
}
# restart count per pod uid: pods replaced meanwhile (a rollout that just finished) are left out of the comparison
restarts() { for ns in ep-app "$DATA_NS"; do k get pods -n "$ns" -o json | jq -r '.items[] | "\(.metadata.uid) \([.status.containerStatuses[]?.restartCount] | add // 0) \(.metadata.namespace)/\(.metadata.name)"'; done | sort; }
secret() { k -n ep-app get secret "$1" -o jsonpath="{.data.$2}" | base64 -d; }
t0=$(now_s)
r0=$(restarts)

# 1. readiness ------------------------------------------------------------------------------------------------------
not_ready=$(for ns in ep-app "$DATA_NS"; do
  k get deploy,sts -n "$ns" -o json | jq -r --arg ns "$ns" '.items[] | select((.status.readyReplicas // 0) < (.spec.replicas // 0)) | "\($ns)/\(.kind)/\(.metadata.name) \(.status.readyReplicas // 0)/\(.spec.replicas)"'
done)
[ -z "$not_ready" ] && check workloads_ready ok "$(k get deploy,sts -n ep-app -o name | wc -l) in ep-app, $(k get deploy,sts -n "$DATA_NS" -o name | wc -l) in $DATA_NS" || check workloads_ready fail "$not_ready"

# 2. the edge -------------------------------------------------------------------------------------------------------
PF_PIDS=()
cleanup() { for p in "${PF_PIDS[@]}"; do kill "$p" 2>/dev/null || true; done; }
trap cleanup EXIT
EDGE_URL=${EDGE_URL-http://localhost:18080}
if [ -n "$EDGE_URL" ]; then
  for _ in $(seq 1 30); do curl -s -o /dev/null "$EDGE_URL/v1/freshness" && break; sleep 1; done
  INGEST=$EDGE_URL; QUERY=$EDGE_URL; ADMIN=$EDGE_URL
else
  pf() { # service local-port remote-port
    k -n ep-app port-forward "svc/$1" "$2:$3" >/dev/null 2>&1 & PF_PIDS+=($!)
  }
  pf ingest-api 18000 8000; pf query-api 18050 8050; pf admin-api 18020 8020
  INGEST=http://127.0.0.1:18000; QUERY=http://127.0.0.1:18050; ADMIN=http://127.0.0.1:18020
  for u in $INGEST $QUERY $ADMIN; do
    for _ in $(seq 1 50); do curl -sf -o /dev/null "$u/readyz" && break; sleep 0.2; done
  done
fi
ADMIN_KEY=$(secret ep-app ADMIN_API_KEY)
tenant="smoke-$(date +%s)-$RANDOM"
# right after a helmfile apply the pods are Ready before Envoy has their endpoints (503 "no healthy upstream" on
# 2026-12-07): wait up to 60 s for the edge to route to admin-api before the first write
for _ in $(seq 1 30); do [ "$(curl -s -o /dev/null -w '%{http_code}' "$ADMIN/v1/admin/tenants/none" -H "authorization: Bearer $ADMIN_KEY")" != 503 ] && break; sleep 2; done
code=$(curl -s -o "$OUT/tenant.json" -w '%{http_code}' -X POST "$ADMIN/v1/admin/tenants" -H "authorization: Bearer $ADMIN_KEY" -H 'content-type: application/json' -H 'x-ep-operator: smoke' -d "{\"tenant_id\":\"$tenant\",\"name\":\"k8s smoke\"}")
[[ $code =~ ^20[01]$ ]] && check tenant_created ok "$tenant on $(jq -r '.shard_id // .placement.shard_id // "?"' "$OUT/tenant.json" 2>/dev/null)" || check tenant_created fail "HTTP $code $(head -c 300 "$OUT/tenant.json")"
key=$(curl -s -X POST "$ADMIN/v1/admin/tenants/$tenant/api-keys" -H "authorization: Bearer $ADMIN_KEY" -H 'content-type: application/json' -d '{"label":"k8s smoke"}' | jq -r '.api_key // empty')
[ -n "$key" ] && check api_key_created ok || check api_key_created fail "no api_key in the response"

event_id=$(cat /proc/sys/kernel/random/uuid)
etype=smoke.k8s
sent_ms=$(date +%s%3N)
code=$(curl -s -o "$OUT/ingest.json" -w '%{http_code}' -X POST "$INGEST/v1/events" -H "authorization: Bearer ${key:-none}" -H 'content-type: application/json' -H 'x-ep-trace: 1' \
  -d "{\"event_id\":\"$event_id\",\"type\":\"$etype\",\"occurred_at\":\"$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)\",\"schema_version\":1,\"payload\":{\"smoke\":true}}")
[ "$code" = 202 ] && check event_accepted ok "$event_id" || check event_accepted fail "HTTP $code $(head -c 300 "$OUT/ingest.json")"

raw_ms=-1; agg_ms=-1
from=$(date -u -d '-5 min' +%Y-%m-%dT%H:%M:00Z); to=$(date -u -d '+2 min' +%Y-%m-%dT%H:%M:00Z)
deadline=$(( sent_ms + 30000 ))   # keep polling past the SLO, to report how late it was
while [ "$(date +%s%3N)" -lt "$deadline" ] && { [ "$raw_ms" = -1 ] || [ "$agg_ms" = -1 ]; }; do
  if [ "$raw_ms" = -1 ] && [ "$(curl -s -o /dev/null -w '%{http_code}' "$QUERY/v1/events/$event_id" -H "authorization: Bearer ${key:-none}")" = 200 ]; then
    raw_ms=$(( $(date +%s%3N) - sent_ms ))
  fi
  if [ "$agg_ms" = -1 ]; then
    n=$(curl -s "$QUERY/v1/aggregates?window=1m&source=mv&type=$etype&from=$from&to=$to" -H "authorization: Bearer ${key:-none}" | jq '[.rows[]? | (.cnt // 0)] | add // 0' 2>/dev/null || echo 0)
    [ "${n:-0}" -ge 1 ] 2>/dev/null && agg_ms=$(( $(date +%s%3N) - sent_ms ))
  fi
  sleep 0.2
done
slo_ms=$(( SLO_S * 1000 ))
[ "$raw_ms" -ge 0 ] && [ "$raw_ms" -le "$slo_ms" ] && check raw_visible ok "${raw_ms} ms" || check raw_visible fail "${raw_ms} ms (SLO ${SLO_S} s; -1 = not seen in 30 s)"
[ "$agg_ms" -ge 0 ] && [ "$agg_ms" -le "$slo_ms" ] && check aggregate_visible ok "${agg_ms} ms" || check aggregate_visible fail "${agg_ms} ms (SLO ${SLO_S} s; -1 = not seen in 30 s)"

# 2b. the alert path (SMOKE_ALERT=1; minutes, not seconds: a 1-minute window must close): an endpoint on webhook-sim,
# a rule that fires on any event of a type, a few such events through the edge -> rule-engine -> outbox -> notifier
# -> the webhook; then the notification-delivery SLI's histogram has data (S7-F9)
if [ "${SMOKE_ALERT:-0}" = 1 ]; then
  pf_sim() { k -n ep-app port-forward svc/webhook-sim 18090:8090 >/dev/null 2>&1 & PF_PIDS+=($!); }
  pf_sim; k -n ep-app port-forward deploy/notifier 18070:8070 >/dev/null 2>&1 & PF_PIDS+=($!)
  ep=$(curl -s -X POST "$ADMIN/v1/admin/tenants/$tenant/endpoints" -H "authorization: Bearer $ADMIN_KEY" -H 'content-type: application/json' \
    -d '{"url":"http://webhook-sim.ep-app.svc:8090/hook/smoke"}' | jq -r '.endpoint_id // empty')
  rule=$(curl -s -X POST "$ADMIN/v1/admin/tenants/$tenant/rules" -H "authorization: Bearer $ADMIN_KEY" -H 'content-type: application/json' \
    -d "{\"name\":\"k8s smoke alert\",\"metric\":\"count\",\"event_type\":\"smoke.alert\",\"window\":\"1m\",\"condition\":{\"op\":\">\",\"value\":0},\"for_windows\":1,\"clear_windows\":1,\"cooldown_s\":0,\"action\":{\"type\":\"webhook\",\"endpoint_id\":\"$ep\"},\"severity\":\"warning\"}" | jq -r '.rule_id // empty')
  [ -n "$ep" ] && [ -n "$rule" ] && check alert_rule_created ok "$rule -> $ep" || check alert_rule_created fail "endpoint '$ep' rule '$rule'"
  alert_t0=$(now_s)
  for _ in 1 2 3 4 5; do
    curl -s -o /dev/null -X POST "$INGEST/v1/events" -H "authorization: Bearer ${key:-none}" -H 'content-type: application/json' \
      -d "{\"event_id\":\"$(cat /proc/sys/kernel/random/uuid)\",\"type\":\"smoke.alert\",\"occurred_at\":\"$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)\",\"schema_version\":1,\"payload\":{}}"
  done
  delivered=0
  for _ in $(seq 1 "${ALERT_TIMEOUT_S:-300}"); do
    [ "$(curl -s 'http://127.0.0.1:18090/_received?path=/hook/smoke' | jq '.deliveries | length' 2>/dev/null)" -ge 1 ] 2>/dev/null && { delivered=1; break; }
    sleep 1
  done
  [ $delivered = 1 ] && check alert_delivered ok "webhook received $(( $(now_s) - alert_t0 )) s after the events" || check alert_delivered fail "no webhook within ${ALERT_TIMEOUT_S:-300} s"
  n=$(curl -s http://127.0.0.1:18070/metrics | awk '/^ep_notifier_first_attempt_delay_seconds_count/ {print $2}')
  [ "${n:-0}" != 0 ] && check delivery_sli_data ok "ep_notifier_first_attempt_delay_seconds_count = $n" || check delivery_sli_data fail "the delivery SLI histogram is empty"
fi

# 3. consumer groups ------------------------------------------------------------------------------------------------
broker=$(k -n "$DATA_NS" get pods -l strimzi.io/broker-role=true -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)
if [ -n "$broker" ]; then
  missing=""
  for g in $GROUPS_EXPECTED; do
    members=$(k -n "$DATA_NS" exec "$broker" -c kafka -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group "$g" --members 2>/dev/null | awk 'NR>1 && NF>0 && $1 != "GROUP"' | wc -l)
    [ "$members" -ge 1 ] || missing+="$g "
  done
  [ -z "$missing" ] && check consumer_groups ok "$GROUPS_EXPECTED" || check consumer_groups fail "no members: $missing"
else
  check consumer_groups fail "no Kafka broker pod in $DATA_NS"
fi

# 4. restarts -------------------------------------------------------------------------------------------------------
r1=$(restarts)
grew=$(join <(echo "$r0") <(echo "$r1") | awk '$4 > $2 {print $3 " +" ($4 - $2)}')
[ -z "$grew" ] && check no_restarts ok "$(wc -l <<<"$r1") pods, none restarted during the smoke" || check no_restarts fail "restarted during the smoke: $(tr '\n' ' ' <<<"$grew")"

{
  printf '{"passed":%s,"seconds":%s,"tenant":"%s","event_id":"%s","raw_visible_ms":%s,"aggregate_visible_ms":%s,"slo_s":%s,"checks":{' \
    "$([ $fail = 0 ] && echo true || echo false)" "$(( $(now_s) - t0 ))" "$tenant" "$event_id" "$raw_ms" "$agg_ms" "$SLO_S"
  first=1; for c in "${!R[@]}"; do [ $first = 1 ] || printf ','; printf '"%s":"%s"' "$c" "${R[$c]}"; first=0; done
  printf '},"at":"%s"}\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
} | jq . >"$OUT/smoke.json"
log "$([ $fail = 0 ] && echo PASSED || echo FAILED) in $(( $(now_s) - t0 )) s (.run/k8s/smoke.json)"
exit $fail
