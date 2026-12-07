#!/usr/bin/env bash
# Stage 7 step 6a (S7-F4; the measurement docs/design/autoscaling.md needs for I11, not the experiment): CPU-based HPA
# does not see an I/O-bound slowdown. One ingest-api (compose: make infra-up kafka-up toxiproxy, services built) whose
# idempotency Redis goes through Toxiproxy; the same fixed rate twice: without and with LATENCY_MS on that Redis.
# Prints and writes docs/generated/autoscaling-io-bound.json: CPU per pod (and as % of the chart's 100m request, the
# HPA's metric) next to p50 / p99. Expected: latency climbs, CPU does not (it falls): the HPA would not add a pod.
#
#   RATE (50/s: below the 60% target at baseline)  DURATION (40s)  LATENCY_MS (30, under REDIS_COMMAND_TIMEOUT_MS 50 so nothing fails open)
#   CPU_REQUEST_M (100: ingest-api's request in the chart)
# Toxiproxy has no Kafka proxy (the brokers advertise their own addresses): Redis is the I/O dependency here.
set -euo pipefail
cd "$(dirname "$0")/../.."
RATE=${RATE:-50}; DURATION=${DURATION:-40s}; LATENCY_MS=${LATENCY_MS:-30}; CPU_REQUEST_M=${CPU_REQUEST_M:-100}
PORT=${PORT:-18700}; TOXI=${TOXI_URL:-http://localhost:8474}
OUT=docs/generated/autoscaling-io-bound.json; RUN=$PWD/.run/autoscaling; mkdir -p "$RUN" loadtests/k6/results
log() { echo "[io-bound] $*" >&2; }
topic="autoscaling-io-$(date +%s)"
docker exec ep-kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic "$topic" --partitions 6 --replication-factor 3 >/dev/null 2>&1 \
  || docker exec ep-kafka1 kafka-topics --bootstrap-server localhost:9092 --create --topic "$topic" --partitions 6 --replication-factor 3 >/dev/null
cleanup() {
  curl -s -X DELETE "$TOXI/proxies/redis/toxics/io_latency" >/dev/null || true
  [ -n "${pid:-}" ] && kill "$pid" 2>/dev/null || true
  timeout 30 docker exec ep-kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic "$topic" >/dev/null 2>&1 || true
}
trap cleanup EXIT
curl -s -X DELETE "$TOXI/proxies/redis/toxics/io_latency" >/dev/null || true
key=ep_io_bound_key
db=$(grep '^DATABASE_URL=' services/ingest-api/.env.test | cut -d= -f2-)
( cd services/ingest-api && exec env -i PATH="$PATH" HOME="$HOME" PORT="$PORT" DATABASE_URL="$db" AUTH_SOURCE=env API_KEYS="$key:io_bound" \
    RATE_LIMIT_ENABLED=false SALTING=false REDIS_RINGS=off REDIS_MODE=standalone REDIS_URL=redis://localhost:16379/15 \
    KAFKA_TOPIC="$topic" LOG_LEVEL=warn OTEL_SDK_DISABLED=true node dist/main.js >"$RUN/io-bound-ingest.log" 2>&1 ) & pid=$!
for _ in $(seq 1 100); do curl -sf "localhost:$PORT/readyz" >/dev/null && break; sleep 0.3; done
curl -sf "localhost:$PORT/readyz" >/dev/null || { log "ingest-api not ready"; tail -20 "$RUN/io-bound-ingest.log"; exit 1; }
cpu() { curl -s "localhost:$PORT/metrics" | awk '/^process_cpu_seconds_total /{print $2}'; }
secs() { local d=$1; case $d in *s) echo "${d%s}";; *m) echo $(( ${d%m} * 60 ));; esac; }
phase() { # name
  local c0 c1 t0 t1
  k6 run -q -e BASE_URL="http://localhost:$PORT" -e API_KEYS="$key" -e STAGES="10s:$RATE" -e SUMMARY="$RUN/io-warm.json" loadtests/k6/stage-7/ingest-stages.js >/dev/null 2>&1
  c0=$(cpu); t0=$(date +%s.%N)
  k6 run -q -e BASE_URL="http://localhost:$PORT" -e API_KEYS="$key" -e STAGES="$DURATION:$RATE" -e SUMMARY="$RUN/io-$1.json" loadtests/k6/stage-7/ingest-stages.js >/dev/null 2>&1
  c1=$(cpu); t1=$(date +%s.%N)
  jq -n --arg name "$1" --argjson c0 "$c0" --argjson c1 "$c1" --argjson t0 "$t0" --argjson t1 "$t1" --argjson req "$CPU_REQUEST_M" --slurpfile k "$RUN/io-$1.json" \
    '{phase: $name, cpu_millicores: ((($c1 - $c0) / ($t1 - $t0)) * 1000 | round), hpa_utilization_pct: ((($c1 - $c0) / ($t1 - $t0)) * 100000 / $req | round),
      p50_ms: $k[0].latency_ms["p(50)"], p99_ms: $k[0].latency_ms["p(99)"], requests: $k[0].requests, failed: $k[0].failed}'
}
log "baseline: $RATE/s for $DURATION, no added latency"
a=$(phase baseline)
log "$a"
curl -sf -X POST "$TOXI/proxies/redis/toxics" -H 'content-type: application/json' -d "{\"name\":\"io_latency\",\"type\":\"latency\",\"stream\":\"downstream\",\"attributes\":{\"latency\":$LATENCY_MS,\"jitter\":0}}" >/dev/null
log "with ${LATENCY_MS} ms on every Redis reply (idempotency): $RATE/s for $DURATION"
b=$(phase latency)
log "$b"
jq -n --argjson a "$a" --argjson b "$b" --arg rate "$RATE" --arg lat "$LATENCY_MS" --arg req "${CPU_REQUEST_M}m" \
  '{generated_at: (now | todate), what: "CPU-based HPA vs an I/O-bound slowdown (step 6a, for I11)", rate_per_s: ($rate | tonumber), added_redis_latency_ms: ($lat | tonumber), cpu_request: $req,
    phases: [$a, $b], cpu_change_pct: ((($b.cpu_millicores - $a.cpu_millicores) * 100 / $a.cpu_millicores) | round),
    p50_ratio: (($b.p50_ms / $a.p50_ms) * 10 | round / 10), p99_ratio: (($b.p99_ms / $a.p99_ms) * 10 | round / 10),
    hpa_target_pct: 60, hpa_would_scale: ($b.hpa_utilization_pct > 60), caveat: "one laptop: k6, ingest-api and the data plane share the CPU; compose, not k3d (Toxiproxy); re-measure in the cloud (Appendix A)"}' | tee "$OUT"
