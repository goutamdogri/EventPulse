#!/usr/bin/env bash
# C5: Redis loss and failure policy
# ONE command runs everything:
#     ./run.sh            3 repeats x 8 cells (4 faults x 2 policies), one 90 s k6 pass per cell, about 50 min in total
#
# The API's idempotency keys live only in Redis, and Redis is a cache (no persistence). C5 breaks Redis in the middle
# of a steady stream of new events plus client retries, once per fault and once per IDEM_FAILURE_POLICY, and records
# what each layer did: did ingest stay available, how many retries were produced again to Kafka (duplicates), what
# it did to latency, and did the sink keep storage correct.
#
# The faults (FAULT_AT_S after the API saw the first request of the pass):
#   flush    FLUSHALL. Instant: every key is gone, Redis stays up. Retries of events sent in the RETRY_LAG_S before the
#            flush find no key and are produced again
#   kill     docker kill ep-redis, wait FAULT_S, docker start ep-redis. Redis is down for FAULT_S and comes back EMPTY
#   slow     toxiproxy latency toxic of SLOW_MS (20 ms) on the "redis" proxy for FAULT_S. Below the API's Redis command
#            timeout (REDIS_COMMAND_TIMEOUT_MS, 50 ms): nothing fails, every Redis call is just slower
#   timeout  the same toxic with TIMEOUT_MS (200 ms) for FAULT_S. Above the command timeout: every call times out
#            until the API's breaker opens, then the policy is applied without asking Redis
# The ingest-api reaches Redis through toxiproxy (localhost:16379 -> redis:6379) in EVERY cell, so all cells have the
# same path and only the fault differs.
#
# What one cell does (fresh ingest-api with the cell's policy, fresh RUN_ID, same topic and sinks for the repeat):
#   1. start k6 (90 s at RATE, 80 % new events, 20 % retries of the new event sent RETRY_LAG_S earlier)
#   2. wait until the API has seen the first request, sleep FAULT_AT_S, snapshot every counter, apply the fault
#   3. end the fault (flush: RETRY_LAG_S after it, the time its duplicates take to arrive), snapshot again
#   4. measure how long the API needs to use Redis again (ep_idem_redis_connected = 1 and ep_idem_breaker_state = 0)
#   5. wait for k6, wait until the group's lag is 0, snapshot, count rows; one line in cells.tsv, one in summary.tsv
#
# Usage:  DRY_RUN=1 ./run.sh                                                            print the plan, run nothing
#         FAULT_LIST=kill POLICIES=open REPEATS=1 RESULTS_NAME=c5-trial ./run.sh             small trial (never quote it)
#
# Env knobs: RATE, DURATION_S, RETRY_EVERY, RETRY_LAG_S, FAULT_AT_S, FAULT_S, FAULT_LIST, POLICIES, SLOW_MS, TIMEOUT_MS,
#            REPEATS, IDEM_TTL_S, BATCH, RESULTS_NAME, PARTITIONS, DRAIN_TIMEOUT_S, GAP_S, DRY_RUN (see README).
set -euo pipefail

# ---- 1. Settings (override from the environment) ------------------------------
RATE="${RATE:-1000}"                            # requests/s of every pass (new + retries)
DURATION_S="${DURATION_S:-90}"
DURATION="${DURATION_S}s"
RETRY_EVERY="${RETRY_EVERY:-5}"                 # every 5th slot is a retry -> 20 % retries, 80 % new events
RETRY_LAG_S="${RETRY_LAG_S:-10}"                # a retry re-sends the new event of 10 s earlier
FAULT_AT_S="${FAULT_AT_S:-30}"                  # the fault starts 30 s into the pass (20 s of retries are already flowing)
FAULT_S="${FAULT_S:-30}"                        # how long kill / slow / timeout last (flush is instant)
FAULT_LIST="${FAULT_LIST:-flush kill slow timeout}"   # not FAULTS: that name is the services' debug fault injector
POLICIES="${POLICIES:-open closed}"             # the order flips on every other repeat (drift hits both equally)
SLOW_MS="${SLOW_MS:-20}"                        # latency toxic below the command timeout
TIMEOUT_MS="${TIMEOUT_MS:-200}"                 # latency toxic above the command timeout
REPEATS="${REPEATS:-3}"
RESULTS_NAME="${RESULTS_NAME:-c5-redis-loss}"
# The window of a done key. Longer than any cell (so no key expires during the cell it was written in) and short
# enough that the keys of 24 cells (~72,000 each) never pile up in Redis: at most ~5 cells' keys are alive at once.
IDEM_TTL_S_RUN="${IDEM_TTL_S:-600}"
# The API's Redis settings, written explicitly (all are the config.ts defaults) so env.txt records what was used.
REDIS_COMMAND_TIMEOUT_MS_RUN=50; REDIS_CONNECT_TIMEOUT_MS_RUN=1000; IDEM_BREAKER_FAILURES_RUN=5; IDEM_BREAKER_COOLDOWN_MS_RUN=2000
PARTITIONS="${PARTITIONS:-6}"
BATCH="${BATCH:-500}"                           # rows per chunk in the sink (CONSUMER_MAX_BATCH_SIZE and SINK_MAX_ROWS)
GAP_S="${GAP_S:-10}"                            # quiet seconds between cells, so the cells are separate in Grafana
SESSION_TIMEOUT_MS="${SESSION_TIMEOUT_MS:-6000}"
HEARTBEAT_MS="${HEARTBEAT_MS:-1000}"
REBALANCE_TIMEOUT_MS="${REBALANCE_TIMEOUT_MS:-8000}"
BASE_PORT="${BASE_PORT:-8000}"                  # consumer n listens on BASE_PORT+n (8001..8003 are scraped by Prometheus)
N_SINKS=3
JOIN_TIMEOUT_S="${JOIN_TIMEOUT_S:-60}"
DRAIN_TIMEOUT_S="${DRAIN_TIMEOUT_S:-300}"
RECOVER_TIMEOUT_S="${RECOVER_TIMEOUT_S:-30}"    # longest wait for the API to use Redis again after the fault ended
BASE_URL="${BASE_URL:-http://localhost:8000}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
TOXI_URL="${TOXI_URL:-http://localhost:8474}"
REDIS_VIA_PROXY="redis://localhost:16379/0"     # toxiproxy proxy "redis" (make toxiproxy) -> redis:6379, database 0
PG_CONTAINER="${PG_CONTAINER:-ep-postgres}"; PG_USER="${PG_USER:-eventpulse}"; PG_DB="${PG_DB:-eventpulse}"
REDIS_CONTAINER="${REDIS_CONTAINER:-ep-redis}"
# Pinning (same as C1 to C4): server 0,6 | consumer-sinks 1 and 7 (the 3rd one shares cpu 1) | brokers 2,8,3,9 |
# k6 4,10 | monitoring + Postgres + Redis + toxiproxy 5,11.
SERVER_CPUS="${SERVER_CPUS:-0,6}"
SINK_CPU_LIST=(${SINK_CPU_LIST:-1 7 1})
KAFKA_CPUS="${KAFKA_CPUS:-2,8,3,9}"
export K6_CPUS="${K6_CPUS:-4,10}"
MON_CPUS="${MON_CPUS:-5,11}"
KEEP_PINNING="${KEEP_PINNING:-0}"
DRY_RUN="${DRY_RUN:-0}"
RETENTION_MS="${RETENTION_MS:-86400000}"
K_BROKERS="${KAFKA_BROKERS:-localhost:9092,localhost:9094,localhost:9096}"
BOOTSTRAP_INT="kafka1:19092,kafka2:19092,kafka3:19092"        # for the CLI tools inside the containers
TENANT="c5-t1"; API_KEY="c5key"
TOXIC="c5_latency"                              # name of the one toxic this script adds (and always removes)

# The API settings: the same producer settings as C1 to C4 (acks=all, idempotent producer, key = event_id).
# Idempotency ON, Redis through toxiproxy. IDEM_FAILURE_POLICY is added per cell.
API_ENV="KAFKA_ACKS=-1 KAFKA_IDEMPOTENT=true KAFKA_COMPRESSION=none KAFKA_LINGER_MS=0 BATCH_MAX_MESSAGES=500 BATCH_MAX_WAIT_MS=5 BATCH_MAX_BYTES=900000 BATCH_MAX_IN_FLIGHT=1 KAFKA_KEY_MODE=event IDEM_ENABLED=true IDEM_TTL_S=$IDEM_TTL_S_RUN REDIS_URL=$REDIS_VIA_PROXY REDIS_COMMAND_TIMEOUT_MS=$REDIS_COMMAND_TIMEOUT_MS_RUN REDIS_CONNECT_TIMEOUT_MS=$REDIS_CONNECT_TIMEOUT_MS_RUN IDEM_BREAKER_FAILURES=$IDEM_BREAKER_FAILURES_RUN IDEM_BREAKER_COOLDOWN_MS=$IDEM_BREAKER_COOLDOWN_MS_RUN"
# The consumer-sink settings. SINK_DEDUP=true: INSERT ... ON CONFLICT (tenant_id, event_id) DO NOTHING into events, the real sink.
SINK_ENV="CONSUMER_FROM_BEGINNING=true CONSUMER_PARTITIONS_CONCURRENTLY=2 CONSUMER_MAX_BATCH_SIZE=$BATCH SINK_MAX_ROWS=$BATCH PG_POOL_MAX=6 LAG_POLL_MS=1000 LOG_ENABLED=true CONSUMER_SESSION_TIMEOUT_MS=$SESSION_TIMEOUT_MS CONSUMER_HEARTBEAT_INTERVAL_MS=$HEARTBEAT_MS CONSUMER_REBALANCE_TIMEOUT_MS=$REBALANCE_TIMEOUT_MS SINK_DEDUP=true"
# Anything of my shell that could change a run is removed (node --env-file .env does not override variables that are
# already set). IDEM_TTL_S was copied into IDEM_TTL_S_RUN above, so unsetting it here is safe.
for k in KAFKA_ACKS KAFKA_IDEMPOTENT KAFKA_COMPRESSION KAFKA_LINGER_MS BATCH_MAX_MESSAGES BATCH_MAX_WAIT_MS BATCH_MAX_BYTES BATCH_MAX_IN_FLIGHT BATCH_MAX_QUEUE KAFKA_TOPIC KAFKA_KEY_MODE API_KEYS \
         IDEM_ENABLED IDEM_TTL_S IDEM_INFLIGHT_TTL_S IDEM_FAILURE_POLICY IDEM_KEY_PREFIX IDEM_BREAKER_FAILURES IDEM_BREAKER_COOLDOWN_MS \
         REDIS_URL REDIS_COMMAND_TIMEOUT_MS REDIS_CONNECT_TIMEOUT_MS \
         CONSUMER_TOPIC CONSUMER_GROUP_ID CONSUMER_FROM_BEGINNING CONSUMER_ASSIGNOR CONSUMER_PARTITIONS_CONCURRENTLY CONSUMER_MAX_BATCH_SIZE \
         CONSUMER_SESSION_TIMEOUT_MS CONSUMER_HEARTBEAT_INTERVAL_MS CONSUMER_REBALANCE_TIMEOUT_MS SINK_MAX_ROWS SINK_PROCESSING_DELAY_MS \
         SINK_PROCESSING_DELAY_CHUNKS SINK_PROCESSING_DELAY_SKIP_CHUNKS SINK_DEDUP SINK_NODEDUP_TABLE \
         CRASH_AT CRASH_AFTER_BATCHES DEBUG_FAULTS FAULTS PG_POOL_MAX LAG_POLL_MS METRICS_PORT KAFKA_CLIENT_ID KAFKA_HEALTH_MIN_ISR; do unset "$k" || true; done

for f in $FAULT_LIST; do case "$f" in flush|kill|slow|timeout) ;; *) echo "ERROR: unknown fault '$f' (flush kill slow timeout)" >&2; exit 1;; esac; done
for p in $POLICIES; do case "$p" in open|closed) ;; *) echo "ERROR: unknown policy '$p' (open closed)" >&2; exit 1;; esac; done
[ $(( RETRY_LAG_S * RATE % RETRY_EVERY )) = 0 ] || { echo "ERROR: RETRY_LAG_S x RATE must be a multiple of RETRY_EVERY" >&2; exit 1; }
[ "$FAULT_AT_S" -gt "$RETRY_LAG_S" ] || { echo "ERROR: FAULT_AT_S must be > RETRY_LAG_S (retries must already flow when the fault starts)" >&2; exit 1; }
# Everything the fault causes must land inside the pass: the fault, then RETRY_LAG_S of retries of events sent during
# it, then a few seconds for the API to reconnect.
[ $(( FAULT_AT_S + FAULT_S + RETRY_LAG_S + 10 )) -le "$DURATION_S" ] \
  || { echo "ERROR: DURATION_S=$DURATION_S too short: need FAULT_AT_S + FAULT_S + RETRY_LAG_S + 10 = $(( FAULT_AT_S + FAULT_S + RETRY_LAG_S + 10 ))" >&2; exit 1; }
[ "$IDEM_TTL_S_RUN" -gt $(( DURATION_S + 60 )) ] || { echo "ERROR: IDEM_TTL_S must outlive a cell (> DURATION_S + 60)" >&2; exit 1; }

# RUN_ID of a cell: 8 hex chars = c5 + repeat (1 hex) + cell number in the repeat (1 hex) + 4 hex of this invocation's
# start time. It is the first block of every event_id, so cells never meet each other's keys or rows.
INVOCATION="$(printf '%04x' $(( $(date +%s) & 0xffff )))"
run_id() { printf 'c5%01x%01x%s' "$1" "$2" "$INVOCATION"; }
policies_for() {   # the policy order of repeat $1: as given on odd repeats, reversed on even ones
  if [ $(( $1 % 2 )) = 1 ]; then echo "$POLICIES"; else tr ' ' '\n' <<<"$POLICIES" | tac | tr '\n' ' ' | sed 's/ $//'; fi
}

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"      # loadtests/k6/stage-3/C5
STAGE_DIR="$(dirname "$HERE")"
RUNNER_DIR="$(dirname "$STAGE_DIR")"
ANALYZE="$RUNNER_DIR/analyze.py"
REPO="$(cd "$RUNNER_DIR/../.." && pwd)"
API_DIR="$REPO/services/ingest-api"
SINK_DIR="$REPO/services/consumer-sink"
OUT="$HERE/results/$RESULTS_NAME"
CAP="$OUT/captures"; RUNS_TSV="$OUT/runs.tsv"; SUMMARY="$OUT/summary.tsv"; CELLS_TSV="$OUT/cells.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }

# ---- 3. Plan / dry run ---------------------------------------------------------
n_cells=$(( $(wc -w <<<"$FAULT_LIST") * $(wc -w <<<"$POLICIES") ))
per_cell=$(( DURATION_S + 10 + GAP_S + 15 ))      # pass + drain + gap + API start and recovery check
echo "== C5: $REPEATS repeats x $n_cells cells (faults [$FAULT_LIST] x policies [$POLICIES]), one k6 pass of $DURATION at $RATE req/s per cell =="
echo "== stream: 1 retry every $RETRY_EVERY slots, retry lag ${RETRY_LAG_S}s; fault at ${FAULT_AT_S}s for ${FAULT_S}s (flush: instant); slow ${SLOW_MS} ms, timeout ${TIMEOUT_MS} ms =="
echo "== expected total time: about $(( (REPEATS*(n_cells*per_cell + 40) + 59)/60 )) min; results in $OUT =="
if [ "$DRY_RUN" = 1 ]; then
  echo "  API:   KAFKA_BROKERS=$K_BROKERS KAFKA_TOPIC=c5-events-r<n> API_KEYS=$API_KEY:$TENANT IDEM_FAILURE_POLICY=<policy> $API_ENV"
  echo "         taskset -c $SERVER_CPUS node --env-file=.env dist/main.js   (in services/ingest-api, restarted for every cell)"
  echo "  sinks: $N_SINKS x consumer-sink on cpus ${SINK_CPU_LIST[*]}, ports $((BASE_PORT+1))..$((BASE_PORT+N_SINKS)), group c5-r<n>-<epoch>, $SINK_ENV"
  echo "  k6:    pinned to $K6_CPUS, via loadtests/k6/runner.sh (SCRIPT=stage-3/C5/script.js)"
  echo "  pinning: brokers -> $KAFKA_CPUS, monitoring/Postgres/Redis/toxiproxy -> $MON_CPUS (docker update, restored at exit)"
  for rep in $(seq 1 "$REPEATS"); do
    c=0
    for f in $FAULT_LIST; do for p in $(policies_for "$rep"); do
      c=$((c+1))
      case "$f" in
        flush)   what="redis-cli FLUSHALL at +${FAULT_AT_S}s";;
        kill)    what="docker kill $REDIS_CONTAINER at +${FAULT_AT_S}s, docker start after ${FAULT_S}s";;
        slow)    what="toxiproxy latency ${SLOW_MS} ms on proxy redis from +${FAULT_AT_S}s for ${FAULT_S}s";;
        timeout) what="toxiproxy latency ${TIMEOUT_MS} ms on proxy redis from +${FAULT_AT_S}s for ${FAULT_S}s";;
      esac
      echo "  repeat $rep cell $c: c5-r${rep}-c${c}-${f}-${p}  RUN_ID $(run_id "$rep" "$c")  policy $p  fault: $what"
    done; done
  done
  exit 0
fi

# ---- 4. Helpers -----------------------------------------------------------------
KAFKA_CONTAINERS=""; MON_CONTAINERS=""
live_broker() { docker ps --format '{{.Names}}' | grep -E '^ep-kafka[0-9]+$' | sort | head -1; }
kt() { timeout "${TMO:-20}" docker exec "$(live_broker)" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP_INT" "$@"; }
kg() { timeout "${TMO:-20}" docker exec "$(live_broker)" /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP_INT" "$@"; }
pgq() { docker exec "$PG_CONTAINER" psql -U "$PG_USER" -d "$PG_DB" -tAc "$1"; }
redis() { docker exec "$REDIS_CONTAINER" redis-cli "$@"; }
redis_ok() { [ "$(timeout 2 docker exec "$REDIS_CONTAINER" redis-cli ping 2>/dev/null | tr -d '\r')" = PONG ]; }
redis_running() { [ "$(docker inspect -f '{{.State.Running}}' "$REDIS_CONTAINER" 2>/dev/null)" = true ]; }
RANGE() { echo "event_id BETWEEN '$1-0000-0000-0000-000000000000' AND '$1-ffff-ffff-ffff-ffffffffffff'"; }
alive() { [ -r "/proc/$1/stat" ] && ! awk '{exit ($3=="Z")?0:1}' "/proc/$1/stat"; }   # a killed child waiting to be reaped is not alive
now_s() { date +%s.%N | cut -c1-14; }                                                 # epoch with 3 decimals
since() { awk -v a="$1" -v b="$(now_s)" 'BEGIN{printf "%.1f", b-a}'; }

# Sum of one metric on one /metrics page: name must match exactly (labels ignored), and the line must contain the label
# filter if one is given, e.g.  msum 8000 ep_idem_requests_total 'result="fail_open"'
msum() {
  curl -fsS --max-time 1 "localhost:$1/metrics" 2>/dev/null \
    | awk -v n="$2" -v f="${3:-}" '$1 !~ /^#/ { split($1, a, "{"); if (a[1]==n && (f=="" || index($1, f)>0)) s+=$NF } END{printf "%d", s+0}'
}
mval() {   # value of a gauge on the API page, exactly as printed (can be negative), or NA
  curl -fsS --max-time 1 "localhost:$BASE_PORT/metrics" 2>/dev/null | awk -v n="$1" '$1==n {v=$2} END{print (v=="" ? "NA" : v)}'
}
smetric() { msum "$((BASE_PORT+$1))" "$2" "${3:-}"; }        # one consumer, used while it starts
sinks_sum() { local n s=0; for n in $(seq 1 "$N_SINKS"); do s=$(( s + $(msum "$((BASE_PORT+n))" "$1" "${2:-}") )); done; echo "$s"; }
api_sum() { msum "$BASE_PORT" "$1" "${2:-}"; }

# --- toxiproxy (control API on :8474) ----------------------------------------------
toxi_proxy_json() { curl -fsS --max-time 3 "$TOXI_URL/proxies/redis"; }
toxic_add() {   # toxic_add <latency ms>: one latency toxic on the replies (Redis -> API), every reply delayed
  curl -fsS --max-time 3 -X POST "$TOXI_URL/proxies/redis/toxics" -H 'Content-Type: application/json' \
    -d "{\"name\":\"$TOXIC\",\"type\":\"latency\",\"stream\":\"downstream\",\"toxicity\":1.0,\"attributes\":{\"latency\":$1,\"jitter\":0}}" >/dev/null
}
toxic_del() { curl -fsS --max-time 3 -X DELETE "$TOXI_URL/proxies/redis/toxics/$TOXIC" >/dev/null 2>&1 || true; }
toxi_clean() {   # proxy enabled, no toxics at all (a leftover toxic from an aborted test would change every cell)
  curl -fsS --max-time 3 -X POST "$TOXI_URL/proxies/redis" -H 'Content-Type: application/json' -d '{"enabled":true}' >/dev/null
  toxic_del
  [ "$(toxi_proxy_json | jq '.toxics | length')" = 0 ] || die "toxiproxy proxy redis still has toxics: $(toxi_proxy_json | jq -c '.toxics')"
}

detect_containers() {
  KAFKA_CONTAINERS=$(docker ps -a --format '{{.Names}}' | grep -E '^ep-kafka[0-9]+$' | sort | tr '\n' ' ')
  [ "$(wc -w <<<"$KAFKA_CONTAINERS")" = 3 ] || die "expected 3 broker containers, found [$KAFKA_CONTAINERS]"
  MON_CONTAINERS=$(docker ps --format '{{.Names}} {{.Image}}' \
    | awk '$2 ~ /prometheus|grafana|node-exporter|node_exporter|kafka-exporter|postgres-exporter|redis_exporter|redis-exporter|toxiproxy/ || $1=="'"$PG_CONTAINER"'" || $1=="'"$REDIS_CONTAINER"'" {print $1}' | tr '\n' ' ')
}

preflight() {
  for c in k6 taskset curl docker python3 awk node jq timeout ss tac; do command -v "$c" >/dev/null || die "'$c' not found in PATH"; done
  [ -x "$RUNNER_DIR/runner.sh" ] || die "$RUNNER_DIR/runner.sh missing or not executable"
  [ -f "$ANALYZE" ] || die "$ANALYZE missing"
  curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null \
    || die "Prometheus not ready at $PROM_URL (start the stack: docker compose -f infra/compose/docker-compose.yml -f infra/compose/docker-compose.kafka.yml up -d)"
  detect_containers
  for c in $KAFKA_CONTAINERS; do [ "$(docker inspect -f '{{.State.Health.Status}}' "$c")" = healthy ] || die "$c is not healthy"; done
  kt --list >/dev/null || die "kafka-topics.sh inside a broker failed"
  docker exec "$(live_broker)" test -x /opt/kafka/bin/kafka-get-offsets.sh || die "kafka-get-offsets.sh not found inside a broker (needed for records added per cell)"
  pgq "select 1" >/dev/null || die "cannot run psql in container $PG_CONTAINER"
  pgq "select 1 from information_schema.tables where table_name='sink_offsets'" | grep -q 1 || die "table sink_offsets missing: run the migrations (pnpm --filter @eventpulse/consumer-sink migrate:up)"
  redis_ok || die "redis-cli ping in $REDIS_CONTAINER failed (the API's idempotency store)"
  # Keys must disappear ONLY because of the fault. With an eviction policy Redis could also drop them under memory
  # pressure, and an evicted key looks exactly like a flushed one at the API.
  [ "$(redis config get maxmemory-policy | tail -1 | tr -d '\r')" = noeviction ] || die "Redis maxmemory-policy is not noeviction"
  # kill must start from a Redis that comes back empty: with persistence on, the restarted Redis would reload the keys.
  [ "$(redis config get appendonly | tail -1 | tr -d '\r')" = no ] || die "Redis appendonly is not 'no' (a killed Redis would come back with its keys)"
  [ -z "$(redis config get save | tail -1 | tr -d '\r')" ] || die "Redis 'save' is set (RDB snapshots: a killed Redis could come back with its keys)"
  toxi_proxy_json >/dev/null || die "toxiproxy proxy 'redis' missing at $TOXI_URL: run 'make toxiproxy'"
  [ "$(toxi_proxy_json | jq -r .upstream)" = "redis:6379" ] || die "toxiproxy proxy redis does not point at redis:6379"
  toxi_clean
  timeout 2 bash -c 'exec 3<>/dev/tcp/127.0.0.1/16379' 2>/dev/null || die "nothing listens on localhost:16379 (the toxiproxy redis port)"
  local p
  for p in "$BASE_PORT" $(seq $((BASE_PORT+1)) $((BASE_PORT+N_SINKS))); do
    ss -ltn "sport = :$p" | grep -q LISTEN && die "something already listens on :$p (an old ingest-api or consumer-sink?). Stop it first"
  done
  [ -f "$SINK_DIR/dist/main.js" ] || die "$SINK_DIR/dist/main.js missing: run 'pnpm --filter @eventpulse/consumer-sink build'"
  grep -rq "ep_sink_duplicates_total" "$SINK_DIR/dist" || die "consumer-sink dist has no ep_sink_duplicates_total: rebuild it"
  [ -f "$SINK_DIR/.env" ] || die "$SINK_DIR/.env missing"
  [ -f "$API_DIR/dist/main.js" ] || die "$API_DIR/dist/main.js missing: run 'pnpm --filter @eventpulse/ingest-api build'"
  grep -rq "ep_idem_breaker_state" "$API_DIR/dist" || die "ingest-api dist has no ep_idem_breaker_state (added for C5): run 'pnpm --filter @eventpulse/ingest-api build'"
  [ -f "$API_DIR/.env" ] || die "$API_DIR/.env missing"
}

declare -A OLD_CPUSET=()
pin_container() {
  local c="$1" cpus="$2"
  OLD_CPUSET["$c"]="$(docker inspect -f '{{.HostConfig.CpusetCpus}}' "$c")"
  docker update --cpuset-cpus "$cpus" "$c" >/dev/null && echo "pinned $c -> $cpus (was '${OLD_CPUSET[$c]}')"
}
restore_pinning() {
  [ "$KEEP_PINNING" = 1 ] && return 0
  local c old
  for c in "${!OLD_CPUSET[@]}"; do
    old="${OLD_CPUSET[$c]}"; [ -n "$old" ] || old="0-$(( $(nproc) - 1 ))"
    docker update --cpuset-cpus "$old" "$c" >/dev/null 2>&1 || true
  done
}

full_isr_count() {
  kt --describe --topic "$1" 2>/dev/null | awk '/Partition:/ { r=""; s=""; l=-1; for(k=1;k<=NF;k++){ if($k=="Replicas:") r=$(k+1); if($k=="Isr:") s=$(k+1); if($k=="Leader:") l=$(k+1) } if (l>=0 && split(r,a,",")==split(s,b,",")) n++ } END{print n+0}'
}
wait_full_isr() { local t="$1" lim="$2" i; for i in $(seq 1 "$lim"); do [ "$(full_isr_count "$t")" = "$PARTITIONS" ] && return 0; sleep 1; done; return 1; }
recreate_topic() {
  local t="$1" i
  kt --delete --topic "$t" >/dev/null 2>&1 || true
  for i in $(seq 1 60); do kt --list 2>/dev/null | grep -qx "$t" || break; sleep 1; done
  for i in $(seq 1 30); do
    kt --create --topic "$t" --partitions "$PARTITIONS" --replication-factor 3 \
       --config min.insync.replicas=2 --config retention.ms="$RETENTION_MS" >/dev/null 2>&1 && break
    [ "$i" = 30 ] && die "could not create topic $t"; sleep 1
  done
  wait_full_isr "$t" 30 || die "topic $t: not all partitions have a full ISR after 30 s"
}

# --- ingest-api (one process per cell: the policy is a startup setting, and a fresh process starts with a closed breaker)
SERVER_PID=""
start_server() {   # start_server <policy>
  stop_server
  # shellcheck disable=SC2086
  ( cd "$API_DIR" && exec env KAFKA_BROKERS="$K_BROKERS" KAFKA_TOPIC="$TOPIC" API_KEYS="$API_KEY:$TENANT" IDEM_FAILURE_POLICY="$1" $API_ENV \
      taskset -c "$SERVER_CPUS" node --env-file=.env dist/main.js ) >>"$CAP/r$rep.server.out" 2>&1 &
  SERVER_PID=$!
  local _
  for _ in $(seq 1 30); do curl -fsS --max-time 1 "$BASE_URL/healthz" >/dev/null 2>&1 && break; sleep 1; done
  for _ in $(seq 1 20); do curl -fsS --max-time 2 "$BASE_URL/readyz" >/dev/null 2>&1 && break; sleep 1; done
  curl -fsS --max-time 2 "$BASE_URL/readyz" >/dev/null 2>&1 || die "ingest-api not ready (see $CAP/r$rep.server.out)"
  # Redis is not part of /readyz (policy open works without it). A cell must START with the API using Redis.
  for _ in $(seq 1 50); do [ "$(mval ep_idem_redis_connected)" = 1 ] && return 0; sleep 0.2; done
  die "ingest-api never connected to Redis through $REDIS_VIA_PROXY (see $CAP/r$rep.server.out)"
}
stop_server() {
  if [ -n "${SERVER_PID:-}" ] && kill -0 "$SERVER_PID" 2>/dev/null; then kill "$SERVER_PID" 2>/dev/null || true; wait "$SERVER_PID" 2>/dev/null || true; fi
  SERVER_PID=""
}

# --- consumers: SINK_PIDS[n] is consumer n (1..3), port BASE_PORT+n -----------------
declare -A SINK_PIDS=()
start_sink() {   # start_sink <n>
  local n="$1" cpu="${SINK_CPU_LIST[$(( $1 - 1 ))]}"
  # shellcheck disable=SC2086
  ( cd "$SINK_DIR" && exec env KAFKA_BROKERS="$K_BROKERS" CONSUMER_TOPIC="$TOPIC" CONSUMER_GROUP_ID="$GROUP" CONSUMER_ASSIGNOR=roundRobin \
      METRICS_PORT="$((BASE_PORT+n))" KAFKA_CLIENT_ID="c5-sink-$n" $SINK_ENV \
      taskset -c "$cpu" node --env-file=.env dist/main.js ) >>"$CAP/r$rep.sink$n.out" 2>&1 &
  SINK_PIDS[$n]=$!
}
wait_assigned() {   # wait_assigned <n>: consumer n has had its first assignment
  local n="$1" i
  for i in $(seq 1 $((JOIN_TIMEOUT_S*10))); do
    [ "$(smetric "$n" ep_consumer_rebalances_total)" -ge 1 ] && return 0
    alive "${SINK_PIDS[$n]}" || die "consumer $n died before it joined (see $CAP/r$rep.sink$n.out)"; sleep 0.1
  done
  die "consumer $n was not assigned a partition in ${JOIN_TIMEOUT_S}s (see $CAP/r$rep.sink$n.out)"
}
start_sinks() { local n; for n in $(seq 1 "$N_SINKS"); do start_sink "$n"; done; for n in $(seq 1 "$N_SINKS"); do wait_assigned "$n"; done; }
stop_sinks() {   # SIGTERM (leave the group, commit), wait up to 10 s, then SIGKILL
  local n p i any
  for n in "${!SINK_PIDS[@]}"; do p="${SINK_PIDS[$n]}"; kill -TERM "$p" 2>/dev/null || true; done
  for i in $(seq 1 100); do
    any=0; for n in "${!SINK_PIDS[@]}"; do alive "${SINK_PIDS[$n]}" && any=1; done
    [ "$any" = 0 ] && break; sleep 0.1
  done
  for n in "${!SINK_PIDS[@]}"; do p="${SINK_PIDS[$n]}"; kill -KILL "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; done
  SINK_PIDS=()
}

K6_PID=""
# Undo every fault, whatever state the script stopped in (also Ctrl+C): no toxic left, Redis running, proxy enabled.
undo_faults() {
  toxic_del
  curl -fsS --max-time 3 -X POST "$TOXI_URL/proxies/redis" -H 'Content-Type: application/json' -d '{"enabled":true}' >/dev/null 2>&1 || true
  redis_running || docker start "$REDIS_CONTAINER" >/dev/null 2>&1 || true
}
# k6 runs as subshell -> runner.sh -> taskset/k6: stop the whole tree this script started, children first.
kill_tree() { local c; for c in $(pgrep -P "$1" 2>/dev/null); do kill_tree "$c"; done; kill -TERM "$1" 2>/dev/null || true; }
cleanup() {
  if [ -n "${K6_PID:-}" ] && kill -0 "$K6_PID" 2>/dev/null; then kill_tree "$K6_PID"; wait "$K6_PID" 2>/dev/null || true; fi
  undo_faults; stop_sinks; stop_server; restore_pinning
}
trap cleanup EXIT

record() { printf '%s\t%s\t%s\t%s\t%s\n' "$testid" "$1" "$2" "$3" "$4" >>"$RUNS_TSV"; }

group_lag() { kg --describe --group "$GROUP" 2>/dev/null | awk -v t="$TOPIC" '$2==t && $6 ~ /^[0-9]+$/ {l+=$6; p++} END{print l+0, p+0}'; }
end_offsets() {
  docker exec "$(live_broker)" /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server "$BOOTSTRAP_INT" --topic "$TOPIC" --time -1 2>/dev/null \
    | awk -F: '{s+=$3} END{printf "%d", s+0}'
}
drain_topic() {   # wait until the group's lag is 0 on all partitions; prints the seconds it took. Returns 1 on timeout.
  local t0 i lag parts
  t0=$(now_s)
  for i in $(seq 1 "$DRAIN_TIMEOUT_S"); do
    read -r lag parts < <(group_lag) || { lag=-1; parts=0; }
    if [ "${parts:-0}" -ge "$PARTITIONS" ] && [ "${lag:--1}" = 0 ]; then since "$t0"; return 0; fi
    sleep 1
  done
  echo NA; return 1
}

# All the counters, read three times per cell: B (before k6), F (fault starts), O (fault ends), A (after the drain).
# Segments: before = F-B, during = O-F, after = A-O. Processes: the API is fresh per cell, the sinks run per repeat,
# so "B" is always read, never assumed to be zero.
#   fail_open / fail_closed = the API could not use Redis (error, timeout or breaker open) and applied the policy
#   http503_idem           = ep_http_503_total{reason="idempotency_unavailable"} (policy closed only)
#   consumed               = records the sinks read, BEFORE dedup (what a pre-sink counter would count)
#   dups                   = ep_sink_duplicates_total, all causes: copies the sink found already stored
declare -A B=() F=() O=() A=()
snap() {   # snap <array name>
  local -n S="$1"
  S[idem_new]=$(api_sum ep_idem_requests_total 'result="new"')
  S[idem_replayed]=$(api_sum ep_idem_requests_total 'result="replayed"')
  S[idem_in_progress]=$(api_sum ep_idem_requests_total 'result="in_progress"')
  S[idem_fail_open]=$(api_sum ep_idem_requests_total 'result="fail_open"')
  S[idem_fail_closed]=$(api_sum ep_idem_requests_total 'result="fail_closed"')
  S[http503_idem]=$(api_sum ep_http_503_total 'reason="idempotency_unavailable"')
  S[complete_err]=$(api_sum ep_idem_complete_failures_total 'reason="error"')
  S[complete_lost]=$(api_sum ep_idem_complete_failures_total 'reason="lost_ownership"')
  S[redis_errors]=$(api_sum ep_idem_redis_errors_total)
  S[acked]=$(api_sum ep_kafka_messages_acked_total)
  S[consumed]=$(sinks_sum ep_consumer_messages_consumed_total)
  S[inserted]=$(sinks_sum ep_sink_rows_inserted_total)
  S[dups]=$(sinks_sum ep_sink_duplicates_total)
  S[conflicts]=$(sinks_sum ep_sink_conflicting_duplicates_total)
}
seg() { local -n X="$1" Y="$2"; echo $(( ${Y[$3]} - ${X[$3]} )); }   # seg <from> <to> <counter>

rows_now() { pgq "SELECT count(*) FROM events WHERE tenant_id='$TENANT' AND $(RANGE "$rid")" | tr -d ' \r'; }

run_k6() {   # run_k6 <testid> <fault> <policy> <during_s>   (extra env names are forwarded to k6 by runner.sh)
  ( cd "$RUNNER_DIR" && env RESULTS_ROOT="$HERE/results" RESULTS_NAME="$RESULTS_NAME" LABEL="$1" SCRIPT="stage-3/C5/script.js" \
      RUN_ID="$rid" BASE_MS="$BASE_MS" FAULT="$2" POLICY="$3" FAULT_AT_S="$FAULT_AT_S" DURING_S="$4" \
      RATE="$RATE" DURATION="$DURATION" RETRY_EVERY="$RETRY_EVERY" RETRY_LAG_S="$RETRY_LAG_S" PHASE=measured \
      API_KEY="$API_KEY" BASE_URL="$BASE_URL" ROUTE="/healthz" ./runner.sh )
}

# The epoch at which the API received the first /v1/events request of this cell (polls its request counter).
wait_first_request() {
  local i base
  base=$(api_sum http_requests_total 'route="/v1/events"')
  for i in $(seq 1 300); do
    [ "$(api_sum http_requests_total 'route="/v1/events"')" -gt "$base" ] && { now_s; return 0; }
    kill -0 "$K6_PID" 2>/dev/null || break
    sleep 0.1
  done
  return 1
}
sleep_until() { local d; d=$(awk -v t="$1" -v n="$(now_s)" 'BEGIN{d=t-n; print (d>0)?d:0}'); sleep "$d"; }

# Seconds from the end of the fault until the API uses Redis again: client ready AND breaker closed.
wait_recovered() {
  local t0="$1" i
  for i in $(seq 1 $(( RECOVER_TIMEOUT_S * 10 ))); do
    [ "$(mval ep_idem_redis_connected)" = 1 ] && [ "$(mval ep_idem_breaker_state)" = 0 ] && { since "$t0"; return 0; }
    sleep 0.1
  done
  echo NA; return 1
}

# ---- 5. One cell -------------------------------------------------------------------
fault_on() {   # fault_on <fault>; for kill, also checks Docker did not restart Redis by itself
  case "$1" in
    flush)   redis FLUSHALL >/dev/null ;;
    kill)    docker kill "$REDIS_CONTAINER" >/dev/null ;;
    slow)    toxic_add "$SLOW_MS" ;;
    timeout) toxic_add "$TIMEOUT_MS" ;;
  esac
}
fault_off() {   # fault_off <fault>: returns when the dependency is back (kill: Redis answers PING again)
  local i
  case "$1" in
    flush)   : ;;
    kill)
      redis_running && { echo "!! $REDIS_CONTAINER was running again before docker start (restart policy?)" >&2; AUTORESTART=1; }
      docker start "$REDIS_CONTAINER" >/dev/null
      for i in $(seq 1 300); do redis_ok && return 0; sleep 0.1; done
      die "Redis did not answer PING 30 s after docker start"
      ;;
    slow|timeout) toxic_del ;;
  esac
}

one_cell() {   # one_cell <cell no> <fault> <policy>
  local no="$1" fault="$2" policy="$3" status=ok t0 t1 t_first t_on t_off outage recover=NA drain=NA during_s j="" rows kafka0 kafka1
  local sent_new=NA new_ok=NA new_ref=NA sent_retry=NA retry_ok=NA retry_ref=NA replayed=NA audit
  testid="c5-r${rep}-c${no}-${fault}-${policy}"; rid=$(run_id "$rep" "$no"); AUTORESTART=0
  BASE_MS=$(( $(date +%s) * 1000 ))
  # For flush the "during" window is the RETRY_LAG_S after it: that is when the retries of the flushed keys arrive.
  if [ "$fault" = flush ]; then during_s=$RETRY_LAG_S; else during_s=$FAULT_S; fi
  echo; echo "== repeat $rep cell $no: $fault / $policy ($testid, RUN_ID $rid) =="
  CAP_FILE="$CAP/$testid.txt"; : >"$CAP_FILE"

  redis_running || docker start "$REDIS_CONTAINER" >/dev/null
  for _ in $(seq 1 100); do redis_ok && break; sleep 0.1; done
  toxi_clean
  start_server "$policy"
  echo "=== $testid start $(date -Is): redis dbsize $(redis dbsize | tr -d '\r'), proxy $(toxi_proxy_json | jq -c '{enabled, toxics: (.toxics|length)}')" >>"$CAP_FILE"

  snap B; kafka0=$(end_offsets)
  t0=$(date +%s)
  run_k6 "$testid" "$fault" "$policy" "$during_s" &
  K6_PID=$!
  t_first=$(wait_first_request) || { status=NO_TRAFFIC; t_first=$(now_s); echo "!! the API saw no request from k6"; }
  sleep_until "$(awk -v a="$t_first" -v b="$FAULT_AT_S" 'BEGIN{printf "%.3f", a+b}')"

  snap F; t_on=$(now_s)
  fault_on "$fault"
  echo "=== fault $fault ON $(date -Is) (+$(awk -v a="$t_first" -v b="$t_on" 'BEGIN{printf "%.1f", b-a}')s after the first request)" >>"$CAP_FILE"
  if [ "$fault" = flush ]; then
    t_off=$t_on
    sleep_until "$(awk -v a="$t_on" -v b="$RETRY_LAG_S" 'BEGIN{printf "%.3f", a+b}')"
  else
    sleep_until "$(awk -v a="$t_on" -v b="$FAULT_S" 'BEGIN{printf "%.3f", a+b}')"
    fault_off "$fault"; t_off=$(now_s)
    [ "$AUTORESTART" = 1 ] && status=REDIS_AUTORESTARTED
  fi
  outage=$(awk -v a="$t_on" -v b="$t_off" 'BEGIN{printf "%.1f", b-a}')
  snap O
  echo "=== fault $fault OFF $(date -Is) (outage ${outage}s): breaker $(mval ep_idem_breaker_state) connected $(mval ep_idem_redis_connected), redis dbsize $(redis dbsize 2>/dev/null | tr -d '\r')" >>"$CAP_FILE"
  recover=$(wait_recovered "$t_off") || { status=NOT_RECOVERED; echo "!! the API did not use Redis again within ${RECOVER_TIMEOUT_S}s"; }

  wait "$K6_PID" || { [ "$status" = ok ] && status=FAILED; echo "!! $testid: k6 failed (dropped iterations or a threshold?) - check its manifest.md"; }
  K6_PID=""
  drain=$(drain_topic) || { status=DRAIN_TIMEOUT; echo "!! lag did not reach 0 in ${DRAIN_TIMEOUT_S}s"; }
  t1=$(date +%s)
  snap A; kafka1=$(end_offsets); rows=$(rows_now)
  echo "=== $testid end $(date -Is): rows $rows, redis dbsize $(redis dbsize | tr -d '\r') used_memory $(redis info memory | awk -F: '/^used_memory:/ {gsub("\r",""); print $2}')" >>"$CAP_FILE"
  stop_server

  j=$(find "$OUT" -name "${testid}_*-lap.json" 2>/dev/null | sort | tail -1)
  if [ -n "$j" ]; then
    k() { jq -r ".metrics.$1.count // .metrics.$1.values.count // 0" "$j"; }
    sent_new=$(k c5_new_sent); new_ok=$(k c5_new_ok); new_ref=$(k c5_new_refused)
    sent_retry=$(k c5_retry_sent); retry_ok=$(k c5_retry_ok); retry_ref=$(k c5_retry_refused); replayed=$(k c5_replayed)
  fi
  # No loss: every first attempt that got a 202 must be stored (rows can be higher: a refused first attempt whose
  # retry was accepted later is stored too). Rows can never exceed the distinct events sent.
  if [ "$new_ok" = NA ]; then audit=NA
  elif [ "$rows" -ge "$new_ok" ] && [ "$rows" -le "$sent_new" ]; then audit=ok
  else audit=MISMATCH; fi

  record "$fault/$policy" "$t0" "$t1" "$status"
  local tot_open tot_closed
  tot_open=$(seg B A idem_fail_open); tot_closed=$(seg B A idem_fail_closed)
  printf '%s\n' "$testid	$rep	$fault	$policy	$t0	$t1	$t_first	$t_on	$t_off	$outage	$recover	$status	$sent_new	$new_ok	$new_ref	$sent_retry	$retry_ok	$retry_ref	$replayed	$rows	$audit	$(seg B A idem_new)	$(seg B A idem_replayed)	$(seg B A idem_in_progress)	$tot_open	$tot_closed	$(seg F O idem_fail_open)	$(seg F O idem_fail_closed)	$(seg O A idem_fail_open)	$(seg O A idem_fail_closed)	$(seg B A http503_idem)	$(seg B A complete_err)	$(seg B A complete_lost)	$(seg B A redis_errors)	$(seg B A acked)	$((kafka1-kafka0))	$(seg B A consumed)	$(seg B A inserted)	$(seg B F dups)	$(seg F O dups)	$(seg O A dups)	$(seg B A dups)	$(seg B A conflicts)	$drain" >>"$CELLS_TSV"
  echo "  rows=$rows (audit $audit)  503 new/retry=$new_ref/$retry_ref  fail_open=$tot_open fail_closed=$tot_closed  kafka +$((kafka1-kafka0))  dups=$(seg B A dups)  outage ${outage}s recover ${recover}s  drain ${drain}s  [$status]"

  if [ -n "$j" ]; then
    python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase measured --rate "$RATE" --var "fault=$fault" --var "policy=$policy" \
      --extra "repeat=$rep" --extra "new_refused=$new_ref" --extra "retry_refused=$retry_ref" --extra "replayed=$replayed" \
      --extra "fail_open=$tot_open" --extra "kafka_added=$((kafka1-kafka0))" --extra "rows=$rows" --extra "dups=$(seg B A dups)" \
      --extra "audit=$audit" --extra "recover_s=$recover" --ok-code 202 --fail-code 503 --out "$SUMMARY" \
      || echo "WARN: analyze.py failed for $testid" >&2
  fi
  sleep "$GAP_S"
}

# ---- 6. Main ------------------------------------------------------------------
preflight
mkdir -p "$CAP"
{
  echo "experiment: C5   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo n/a) $(git -C "$REPO" status --porcelain 2>/dev/null | wc -l) dirty files"
  echo "kernel: $(uname -r)   node: $(node -v 2>/dev/null)   k6: $(k6 version 2>/dev/null | head -1)"
  echo "settings: RATE=$RATE DURATION=$DURATION RETRY_EVERY=$RETRY_EVERY RETRY_LAG_S=$RETRY_LAG_S FAULT_AT_S=$FAULT_AT_S FAULT_S=$FAULT_S SLOW_MS=$SLOW_MS TIMEOUT_MS=$TIMEOUT_MS IDEM_TTL_S=$IDEM_TTL_S_RUN REPEATS=$REPEATS BATCH=$BATCH PARTITIONS=$PARTITIONS FAULT_LIST=[$FAULT_LIST] POLICIES=[$POLICIES]"
  echo "pinning: api $SERVER_CPUS | sinks ${SINK_CPU_LIST[*]} | brokers $KAFKA_CPUS | k6 $K6_CPUS | monitoring/pg/redis/toxiproxy $MON_CPUS"
  echo "api env: $API_ENV"
  echo "sink env: $SINK_ENV"
  echo "redis: $(redis info server | grep '^redis_version:' | tr -d '\r')  maxmemory-policy $(redis config get maxmemory-policy | tail -1 | tr -d '\r')  appendonly $(redis config get appendonly | tail -1 | tr -d '\r')  restart policy $(docker inspect -f '{{.HostConfig.RestartPolicy.Name}}' "$REDIS_CONTAINER")"
  echo "toxiproxy: $(toxi_proxy_json | jq -c '{name, listen, upstream, enabled}')   postgres: $(pgq 'show server_version' | tr -d ' ')"
  echo "invocation: $INVOCATION (RUN_ID = c5 + repeat + cell + this)"
} >"$OUT/env.txt"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
[ -f "$CELLS_TSV" ] || printf 'testid\trepeat\tfault\tpolicy\tstart_epoch\tend_epoch\tt_first\tt_fault_on\tt_fault_off\toutage_s\trecover_s\tstatus\tsent_new\tnew_ok\tnew_refused\tsent_retry\tretry_ok\tretry_refused\treplayed\trows\taudit\tidem_new\tidem_replayed\tidem_in_progress\tfail_open\tfail_closed\tfail_open_during\tfail_closed_during\tfail_open_after\tfail_closed_after\thttp503_idem\tcomplete_err\tcomplete_lost\tredis_errors\tacked\tkafka_added\tconsumed\tinserted\tdups_before\tdups_during\tdups_after\tdups\tconflicts\tdrain_s\n' >"$CELLS_TSV"

for c in $KAFKA_CONTAINERS; do pin_container "$c" "$KAFKA_CPUS"; done
for c in $MON_CONTAINERS; do pin_container "$c" "$MON_CPUS"; done

for rep in $(seq 1 "$REPEATS"); do
  TOPIC="c5-events-r$rep"; GROUP="c5-r$rep-$(date +%s)"
  echo; echo "######## repeat $rep: topic $TOPIC, group $GROUP, policy order [$(policies_for "$rep")] ########"
  stop_sinks; stop_server
  for c in $KAFKA_CONTAINERS; do for _ in $(seq 1 60); do [ "$(docker inspect -f '{{.State.Health.Status}}' "$c")" = healthy ] && break; sleep 1; done; done
  recreate_topic "$TOPIC"
  start_sinks
  no=0
  for f in $FAULT_LIST; do for p in $(policies_for "$rep"); do no=$((no+1)); one_cell "$no" "$f" "$p"; done; done
  stop_sinks
  kt --delete --topic "$TOPIC" >/dev/null 2>&1 || true
done

echo; echo "== cells ($CELLS_TSV) =="; column -t -s $'\t' "$CELLS_TSV" 2>/dev/null || cat "$CELLS_TSV"
echo; echo "== k6 passes ($SUMMARY) =="; python3 "$ANALYZE" table "$SUMMARY" 2>/dev/null || echo "(no summary rows)"
echo; echo "Done. Zoom Grafana to the times in $RUNS_TSV (epoch seconds); fault on/off epochs are in $CELLS_TSV."
