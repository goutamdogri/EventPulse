#!/usr/bin/env bash
# C7: Concurrent identical requests
# ONE command runs everything:
#     ./run.sh            part 1 (bursts): 3 repeats x IDEM on/off, one 60 s k6 pass each
#                         part 2 (crash):  3 repeats x IDEM_INFLIGHT_TTL_S 10/30, one crash-and-recover trial each
#                         about 25 min in total
#
# The API's idempotency key is taken with a Redis SET NX (one Lua script). C7 sends 50 byte-for-byte identical
# requests with one key at the same moment and asks: does exactly one of them produce the event? What do the other 49
# get (409 while the key is inflight, or the stored result once it is done)? And when the request that won dies
# between "produced" and "marked done", how long are the others locked out (the inflight TTL), and what happens after?
#
# Part 1, bursts. The variable is IDEM (the API's IDEM_ENABLED):
#   on    the real setup: one winner per burst, 49 losers answered from Redis; the 409s retry once after Retry-After
#   off   no API dedup: all 50 produce, the sink's primary key keeps one row. The control
# One pass (fresh topic, sinks, group, API, RUN_ID): snapshot counters, k6 RATE bursts/s for DURATION_S, drain the
# sinks, snapshot again, dump every Kafka key (records per event_id), count rows per event_id in Postgres.
#
# Part 2, crash. The variable is IDEM_INFLIGHT_TTL_S (how long an abandoned inflight key blocks its key). One trial:
#   1. fresh topic and sinks; the API started armed: DEBUG_FAULTS=true FAULTS=api:after-produce-before-complete@1
#   2. k6 PHASE=crash: CRASH_KEYS keys x 50 identical requests at the same moment; the first winner whose event Kafka
#      acknowledged SIGKILLs the API before it marks its key done
#   3. right after the kill: every crash key in Redis (state, PTTL, inflight start time) and Kafka's end offsets
#   4. the API restarted without the fault (same TTL), like a supervisor would
#   5. k6 PHASE=recover: every key retried each POLL_MS until a 202; time from the kill, 409s seen on the way
#   6. drain, then Kafka records and Postgres rows per crash key
#
# Usage:  DRY_RUN=1 ./run.sh                                                         print the plan, run nothing
#         PARTS=burst IDEM_LIST=on REPEATS=1 DURATION_S=20 RESULTS_NAME=c7-trial ./run.sh   small trial (never quote it)
#         PARTS=crash TTL_LIST=10 CRASH_REPEATS=1 RESULTS_NAME=c7-trial ./run.sh            one crash trial
#
# Env knobs: PARTS, RATE, CONC, DURATION_S, IDEM_LIST, REPEATS, TTL_LIST, CRASH_REPEATS, CRASH_KEYS, POLL_MS,
#            RECOVER_MAX_S, IDEM_TTL_S, BATCH, PARTITIONS, RESULTS_NAME, GAP_S, DRAIN_TIMEOUT_S, DRY_RUN (see README).
set -euo pipefail

# ---- 1. Settings (override from the environment) ------------------------------
PARTS="${PARTS:-burst crash}"
RATE="${RATE:-6}"                               # bursts/s; 6 x 50 = 300 requests/s, plus the retries of the 409s
CONC="${CONC:-50}"                              # identical requests per burst (the PRD's 50)
DURATION_S="${DURATION_S:-60}"
DURATION="${DURATION_S}s"
IDEM_LIST="${IDEM_LIST:-on off}"                # the order flips on every other repeat (drift hits both equally)
REPEATS="${REPEATS:-3}"
TTL_LIST="${TTL_LIST:-10 30}"                   # IDEM_INFLIGHT_TTL_S of the crash trials (30 = the API default)
CRASH_REPEATS="${CRASH_REPEATS:-3}"
CRASH_KEYS="${CRASH_KEYS:-20}"                  # keys in one crash burst (each with CONC requests): 1000 requests at once
POLL_MS="${POLL_MS:-250}"                       # retry interval of the recover phase
RECOVER_MAX_S="${RECOVER_MAX_S:-90}"
RESULTS_NAME="${RESULTS_NAME:-c7-concurrent-identical}"
# Window of a done key: longer than any pass, short enough that the keys of old passes leave Redis by themselves.
IDEM_TTL_S_RUN="${IDEM_TTL_S:-600}"
BURST_INFLIGHT_TTL_S=30                         # part 1 runs with the API default inflight TTL
PARTITIONS="${PARTITIONS:-6}"
BATCH="${BATCH:-500}"                           # rows per chunk in the sink (CONSUMER_MAX_BATCH_SIZE and SINK_MAX_ROWS)
GAP_S="${GAP_S:-10}"                            # quiet seconds between passes, so they are separate in Grafana
SESSION_TIMEOUT_MS="${SESSION_TIMEOUT_MS:-6000}"
HEARTBEAT_MS="${HEARTBEAT_MS:-1000}"
REBALANCE_TIMEOUT_MS="${REBALANCE_TIMEOUT_MS:-8000}"
BASE_PORT="${BASE_PORT:-8000}"                  # consumer n listens on BASE_PORT+n (8001..8003 are scraped by Prometheus)
N_SINKS=3
JOIN_TIMEOUT_S="${JOIN_TIMEOUT_S:-60}"
DRAIN_TIMEOUT_S="${DRAIN_TIMEOUT_S:-300}"
CRASH_WAIT_S="${CRASH_WAIT_S:-20}"              # longest wait for the armed API to die after the crash burst started
BASE_URL="${BASE_URL:-http://localhost:8000}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
REDIS_URL_RUN="redis://localhost:6379/0"        # ep-redis directly (no toxiproxy: C7 has no Redis fault)
PG_CONTAINER="${PG_CONTAINER:-ep-postgres}"; PG_USER="${PG_USER:-eventpulse}"; PG_DB="${PG_DB:-eventpulse}"
REDIS_CONTAINER="${REDIS_CONTAINER:-ep-redis}"
# Pinning (same as C1 to C6): server 0,6 | consumer-sinks 1 and 7 (the 3rd one shares cpu 1) | brokers 2,8,3,9 |
# k6 4,10 | monitoring + Postgres + Redis 5,11.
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
TENANT="c7-t1"; API_KEY="c7key"
FAULT_POINT="api:after-produce-before-complete"

# The API settings: the same producer settings as C1 to C6 (acks=all, idempotent producer, key = event_id, so all
# copies of one event_id go to the same partition). BATCH_MAX_WAIT_MS=5: the winner's produce waits up to 5 ms for
# its batch, which is part of how long its key stays inflight. KAFKA_SEND_TIMEOUT_MS stays at its default (5000);
# the API refuses an inflight TTL that is not longer than it, so 10 s is the shortest level that starts.
# IDEM_FAILURE_POLICY=closed: a Redis failure is a visible 503, never an unchecked produce that looks like a 2nd winner.
# RETRY_AFTER_S=1 (the default, written out): the Retry-After of a 409, used by the k6 retry.
API_ENV="KAFKA_ACKS=-1 KAFKA_IDEMPOTENT=true KAFKA_COMPRESSION=none KAFKA_LINGER_MS=0 BATCH_MAX_MESSAGES=500 BATCH_MAX_WAIT_MS=5 BATCH_MAX_BYTES=900000 BATCH_MAX_IN_FLIGHT=1 KAFKA_KEY_MODE=event IDEM_TTL_S=$IDEM_TTL_S_RUN IDEM_FAILURE_POLICY=closed RETRY_AFTER_S=1 REDIS_URL=$REDIS_URL_RUN"
# The consumer-sink settings. SINK_DEDUP=true: INSERT ... ON CONFLICT (tenant_id, event_id) DO NOTHING into events.
SINK_ENV="CONSUMER_FROM_BEGINNING=true CONSUMER_PARTITIONS_CONCURRENTLY=2 CONSUMER_MAX_BATCH_SIZE=$BATCH SINK_MAX_ROWS=$BATCH PG_POOL_MAX=6 LAG_POLL_MS=1000 LOG_ENABLED=true CONSUMER_SESSION_TIMEOUT_MS=$SESSION_TIMEOUT_MS CONSUMER_HEARTBEAT_INTERVAL_MS=$HEARTBEAT_MS CONSUMER_REBALANCE_TIMEOUT_MS=$REBALANCE_TIMEOUT_MS SINK_DEDUP=true"
# Anything of my shell that could change a run is removed (node --env-file .env does not override variables that are
# already set). IDEM_TTL_S was copied into IDEM_TTL_S_RUN above, so unsetting it here is safe.
for k in KAFKA_ACKS KAFKA_IDEMPOTENT KAFKA_COMPRESSION KAFKA_LINGER_MS BATCH_MAX_MESSAGES BATCH_MAX_WAIT_MS BATCH_MAX_BYTES BATCH_MAX_IN_FLIGHT BATCH_MAX_QUEUE BATCH_MAX_QUEUE_BYTES KAFKA_TOPIC KAFKA_KEY_MODE API_KEYS \
         KAFKA_SEND_TIMEOUT_MS KAFKA_DELIVERY_TIMEOUT_MS KAFKA_ACK_TIMEOUT_MS RETRY_AFTER_S \
         IDEM_ENABLED IDEM_TTL_S IDEM_INFLIGHT_TTL_S IDEM_FAILURE_POLICY IDEM_KEY_PREFIX IDEM_BREAKER_FAILURES IDEM_BREAKER_COOLDOWN_MS \
         REDIS_URL REDIS_COMMAND_TIMEOUT_MS REDIS_CONNECT_TIMEOUT_MS OCCURRED_AT_MAX_FUTURE_S OCCURRED_AT_MAX_PAST_DAYS \
         CONSUMER_TOPIC CONSUMER_GROUP_ID CONSUMER_FROM_BEGINNING CONSUMER_ASSIGNOR CONSUMER_PARTITIONS_CONCURRENTLY CONSUMER_MAX_BATCH_SIZE \
         CONSUMER_SESSION_TIMEOUT_MS CONSUMER_HEARTBEAT_INTERVAL_MS CONSUMER_REBALANCE_TIMEOUT_MS SINK_MAX_ROWS SINK_PROCESSING_DELAY_MS \
         SINK_PROCESSING_DELAY_CHUNKS SINK_PROCESSING_DELAY_SKIP_CHUNKS SINK_DEDUP SINK_NODEDUP_TABLE \
         CRASH_AT CRASH_AFTER_BATCHES DEBUG_FAULTS FAULTS FAULT_ERRORS PG_POOL_MAX LAG_POLL_MS METRICS_PORT KAFKA_CLIENT_ID KAFKA_HEALTH_MIN_ISR; do unset "$k" || true; done

die() { echo "ERROR: $*" >&2; exit 1; }
for p in $PARTS; do case "$p" in burst|crash) ;; *) die "unknown part '$p' (burst crash)";; esac; done
for v in $IDEM_LIST; do case "$v" in on|off) ;; *) die "unknown IDEM value '$v' (on off)";; esac; done
for t in $TTL_LIST; do
  [[ "$t" =~ ^[0-9]+$ ]] && [ "$t" -ge 6 ] || die "TTL_LIST value '$t': must be an integer > 5 (the API needs IDEM_INFLIGHT_TTL_S x 1000 > KAFKA_SEND_TIMEOUT_MS = 5000)"
  [ $(( t + 20 )) -lt "$RECOVER_MAX_S" ] || die "RECOVER_MAX_S ($RECOVER_MAX_S) must exceed every TTL + 20"
done
[ "$IDEM_TTL_S_RUN" -gt $(( DURATION_S + 60 )) ] || die "IDEM_TTL_S must outlive a pass (> DURATION_S + 60)"
has_part() { [[ " $PARTS " == *" $1 "* ]]; }

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"      # loadtests/k6/stage-3/C7
STAGE_DIR="$(dirname "$HERE")"
RUNNER_DIR="$(dirname "$STAGE_DIR")"
ANALYZE="$RUNNER_DIR/analyze.py"
REPO="$(cd "$RUNNER_DIR/../.." && pwd)"
API_DIR="$REPO/services/ingest-api"
SINK_DIR="$REPO/services/consumer-sink"
OUT="$HERE/results/$RESULTS_NAME"
CAP="$OUT/captures"; RUNS_TSV="$OUT/runs.tsv"; SUMMARY="$OUT/summary.tsv"; PASSES_TSV="$OUT/passes.tsv"; CRASH_TSV="$OUT/crash.tsv"

# RUN_ID of a pass or trial: 8 hex chars = c7 + one letter for part and pass (b = burst pass 1, d = burst pass 2,
# c = crash trial 1, e = crash trial 2) + repeat (1 hex) + 4 hex of this invocation's start time. It is the first
# block of every event_id, so passes and trials never share keys or rows.
INVOCATION="$(printf '%04x' $(( $(date +%s) & 0xffff )))"
run_id() {   # run_id <burst|crash> <repeat> <pass no 1|2>
  local p; case "$1/$3" in burst/1) p=b;; crash/1) p=c;; burst/2) p=d;; crash/2) p=e;; *) die "run_id $*";; esac
  printf 'c7%s%01x%s' "$p" "$2" "$INVOCATION"
}
flip() {   # the variant order of repeat $1: as given on odd repeats, reversed on even ones
  if [ $(( $1 % 2 )) = 1 ]; then echo "$2"; else tr ' ' '\n' <<<"$2" | tac | tr '\n' ' ' | sed 's/ $//'; fi
}

# ---- 3. Plan / dry run ---------------------------------------------------------
n_idem=$(wc -w <<<"$IDEM_LIST"); n_ttl=$(wc -w <<<"$TTL_LIST")
burst_s=0; crash_s=0
has_part burst && burst_s=$(( REPEATS * n_idem * (DURATION_S + 30 + 20 + 30 + GAP_S) ))   # pass + start + drain + dump + gap
if has_part crash; then for t in $TTL_LIST; do crash_s=$(( crash_s + CRASH_REPEATS * (30 + 5 + 10 + t + 20 + 15 + GAP_S) )); done; fi
echo "== C7: parts [$PARTS], results in $OUT =="
has_part burst && echo "== part 1: $REPEATS repeats x IDEM [$IDEM_LIST]: $RATE bursts/s x $CONC identical requests for $DURATION ($(( RATE * DURATION_S )) bursts, $(( RATE * DURATION_S * CONC )) first requests per pass), about $(( (burst_s + 59) / 60 )) min =="
has_part crash && echo "== part 2: $CRASH_REPEATS repeats x IDEM_INFLIGHT_TTL_S [$TTL_LIST]: $CRASH_KEYS keys x $CONC requests at once, crash at $FAULT_POINT@1, recover polling every ${POLL_MS} ms, about $(( (crash_s + 59) / 60 )) min =="
echo "== expected total time: about $(( (burst_s + crash_s + 59) / 60 )) min =="
if [ "$DRY_RUN" = 1 ]; then
  echo "  API:   KAFKA_BROKERS=$K_BROKERS KAFKA_TOPIC=<topic> API_KEYS=$API_KEY:$TENANT IDEM_ENABLED=<true|false> IDEM_INFLIGHT_TTL_S=<ttl> $API_ENV"
  echo "         crash trials add DEBUG_FAULTS=true FAULTS=$FAULT_POINT@1 to the first start only"
  echo "         taskset -c $SERVER_CPUS node --env-file=.env dist/main.js   (in services/ingest-api, restarted for every pass)"
  echo "  sinks: $N_SINKS x consumer-sink on cpus ${SINK_CPU_LIST[*]}, ports $((BASE_PORT+1))..$((BASE_PORT+N_SINKS)), fresh group per pass, $SINK_ENV"
  echo "  k6:    pinned to $K6_CPUS, via loadtests/k6/runner.sh (SCRIPT=stage-3/C7/script.js, PHASE measured | crash | recover)"
  echo "  pinning: brokers -> $KAFKA_CPUS, monitoring/Postgres/Redis -> $MON_CPUS (docker update, restored at exit)"
  if has_part burst; then for rep in $(seq 1 "$REPEATS"); do
    p=0; for v in $(flip "$rep" "$IDEM_LIST"); do
      p=$((p+1)); echo "  burst repeat $rep pass $p: c7-b-r${rep}-p${p}-idem-${v}  RUN_ID $(run_id burst "$rep" "$p")  topic c7-b-r${rep}-p${p}  IDEM_ENABLED=$([ "$v" = on ] && echo true || echo false) IDEM_INFLIGHT_TTL_S=$BURST_INFLIGHT_TTL_S"
    done
  done; fi
  if has_part crash; then for rep in $(seq 1 "$CRASH_REPEATS"); do
    p=0; for t in $(flip "$rep" "$TTL_LIST"); do
      p=$((p+1)); echo "  crash repeat $rep trial $p: c7-c-r${rep}-p${p}-ttl-${t}  RUN_ID $(run_id crash "$rep" "$p")  topic c7-c-r${rep}-p${p}  IDEM_INFLIGHT_TTL_S=$t"
    done
  done; fi
  exit 0
fi

# ---- 4. Helpers -----------------------------------------------------------------
KAFKA_CONTAINERS=""; MON_CONTAINERS=""; FMT_OPT=""
live_broker() { docker ps --format '{{.Names}}' | grep -E '^ep-kafka[0-9]+$' | sort | head -1; }
kt() { timeout "${TMO:-20}" docker exec "$(live_broker)" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP_INT" "$@"; }
kg() { timeout "${TMO:-20}" docker exec "$(live_broker)" /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP_INT" "$@"; }
pgq() { docker exec "$PG_CONTAINER" psql -U "$PG_USER" -d "$PG_DB" -tAc "$1"; }
redis() { docker exec "$REDIS_CONTAINER" redis-cli "$@"; }
redis_ok() { [ "$(timeout 2 docker exec "$REDIS_CONTAINER" redis-cli ping 2>/dev/null | tr -d '\r')" = PONG ]; }
RANGE() { echo "event_id BETWEEN '$1-0000-0000-0000-000000000000' AND '$1-ffff-ffff-ffff-ffffffffffff'"; }
alive() { [ -r "/proc/$1/stat" ] && ! awk '{exit ($3=="Z")?0:1}' "/proc/$1/stat"; }   # a killed child waiting to be reaped is not alive
now_s() { date +%s.%N | cut -c1-14; }                                                 # epoch with 3 decimals
now_ms() { date +%s%3N; }
since() { awk -v a="$1" -v b="${2:-$(now_s)}" 'BEGIN{printf "%.1f", b-a}'; }

# Sum of one metric on one /metrics page: name must match exactly (labels ignored), and the line must contain the label
# filter if one is given, e.g.  msum 8000 ep_idem_requests_total 'result="in_progress"'
msum() {
  curl -fsS --max-time 1 "localhost:$1/metrics" 2>/dev/null \
    | awk -v n="$2" -v f="${3:-}" '$1 !~ /^#/ { split($1, a, "{"); if (a[1]==n && (f=="" || index($1, f)>0)) s+=$NF } END{printf "%d", s+0}'
}
mval() {   # value of a gauge on the API page, exactly as printed, or NA
  curl -fsS --max-time 1 "localhost:$BASE_PORT/metrics" 2>/dev/null | awk -v n="$1" '$1==n {v=$2} END{print (v=="" ? "NA" : v)}'
}
smetric() { msum "$((BASE_PORT+$1))" "$2" "${3:-}"; }        # one consumer, used while it starts
sinks_sum() { local n s=0; for n in $(seq 1 "$N_SINKS"); do s=$(( s + $(msum "$((BASE_PORT+n))" "$1" "${2:-}") )); done; echo "$s"; }
api_sum() { msum "$BASE_PORT" "$1" "${2:-}"; }

detect_containers() {
  KAFKA_CONTAINERS=$(docker ps -a --format '{{.Names}}' | grep -E '^ep-kafka[0-9]+$' | sort | tr '\n' ' ')
  [ "$(wc -w <<<"$KAFKA_CONTAINERS")" = 3 ] || die "expected 3 broker containers, found [$KAFKA_CONTAINERS]"
  MON_CONTAINERS=$(docker ps --format '{{.Names}} {{.Image}}' \
    | awk '$2 ~ /prometheus|grafana|node-exporter|node_exporter|kafka-exporter|postgres-exporter|redis_exporter|redis-exporter/ || $1=="'"$PG_CONTAINER"'" || $1=="'"$REDIS_CONTAINER"'" {print $1}' | tr '\n' ' ')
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
  docker exec "$(live_broker)" test -x /opt/kafka/bin/kafka-get-offsets.sh || die "kafka-get-offsets.sh not found inside a broker"
  # The console consumer's formatter options were renamed in Kafka 4.x (--property -> --formatter-property).
  if docker exec "$(live_broker)" /opt/kafka/bin/kafka-console-consumer.sh --help 2>&1 | grep -q -- '--formatter-property'; then FMT_OPT=--formatter-property; else FMT_OPT=--property; fi
  pgq "select 1" >/dev/null || die "cannot run psql in container $PG_CONTAINER"
  pgq "select 1 from information_schema.tables where table_name='events'" | grep -q 1 \
    || die "table events missing: run the migrations (pnpm --filter @eventpulse/consumer-sink migrate:up)"
  redis_ok || die "redis-cli ping in $REDIS_CONTAINER failed (the API's idempotency store)"
  local p
  for p in "$BASE_PORT" $(seq $((BASE_PORT+1)) $((BASE_PORT+N_SINKS))); do
    ss -ltn "sport = :$p" | grep -q LISTEN && die "something already listens on :$p (an old ingest-api or consumer-sink?). Stop it first"
  done
  [ -f "$SINK_DIR/dist/main.js" ] || die "$SINK_DIR/dist/main.js missing: run 'pnpm --filter @eventpulse/consumer-sink build'"
  [ -f "$SINK_DIR/.env" ] || die "$SINK_DIR/.env missing"
  [ -f "$API_DIR/dist/main.js" ] || die "$API_DIR/dist/main.js missing: run 'pnpm --filter @eventpulse/ingest-api build'"
  grep -rq "ep_idem_inflight_age_seconds" "$API_DIR/dist" || die "ingest-api dist has no ep_idem_inflight_age_seconds (added for C7): run 'pnpm --filter @eventpulse/ingest-api build'"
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

# --- ingest-api (one process per pass: IDEM_ENABLED and IDEM_INFLIGHT_TTL_S are read at startup) ------------------
SERVER_PID=""; SERVER_LOG=""
start_server() {   # start_server <true|false> <inflight ttl s> [fault spec]
  stop_server
  local f=()
  [ -n "${3:-}" ] && f=(DEBUG_FAULTS=true "FAULTS=$3")
  # shellcheck disable=SC2086
  ( cd "$API_DIR" && exec env KAFKA_BROKERS="$K_BROKERS" KAFKA_TOPIC="$TOPIC" API_KEYS="$API_KEY:$TENANT" IDEM_ENABLED="$1" IDEM_INFLIGHT_TTL_S="$2" \
      "${f[@]}" $API_ENV taskset -c "$SERVER_CPUS" node --env-file=.env dist/main.js ) >>"$SERVER_LOG" 2>&1 &
  SERVER_PID=$!
}
wait_server_ready() {   # wait_server_ready <true|false>: /readyz, and with IDEM on the Redis connection
  local _
  for _ in $(seq 1 300); do curl -fsS --max-time 1 "$BASE_URL/readyz" >/dev/null 2>&1 && break; alive "$SERVER_PID" || return 1; sleep 0.1; done
  curl -fsS --max-time 2 "$BASE_URL/readyz" >/dev/null 2>&1 || return 1
  # Redis is not part of /readyz. With IDEM on the API must be using Redis before anything is sent.
  [ "$1" = true ] || return 0
  for _ in $(seq 1 50); do [ "$(mval ep_idem_redis_connected)" = 1 ] && return 0; sleep 0.1; done
  return 1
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
      METRICS_PORT="$((BASE_PORT+n))" KAFKA_CLIENT_ID="c7-sink-$n" $SINK_ENV \
      taskset -c "$cpu" node --env-file=.env dist/main.js ) >>"$CAP/$LOGP.sink$n.out" 2>&1 &
  SINK_PIDS[$n]=$!
}
wait_assigned() {   # wait_assigned <n>: consumer n has had its first assignment
  local n="$1" i
  for i in $(seq 1 $((JOIN_TIMEOUT_S*10))); do
    [ "$(smetric "$n" ep_consumer_rebalances_total)" -ge 1 ] && return 0
    alive "${SINK_PIDS[$n]}" || die "consumer $n died before it joined (see $CAP/$LOGP.sink$n.out)"; sleep 0.1
  done
  die "consumer $n was not assigned a partition in ${JOIN_TIMEOUT_S}s (see $CAP/$LOGP.sink$n.out)"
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
# k6 runs as subshell -> runner.sh -> taskset/k6: stop the whole tree this script started, children first.
kill_tree() { local c; for c in $(pgrep -P "$1" 2>/dev/null); do kill_tree "$c"; done; kill -TERM "$1" 2>/dev/null || true; }
cleanup() {
  if [ -n "${K6_PID:-}" ] && kill -0 "$K6_PID" 2>/dev/null; then kill_tree "$K6_PID"; wait "$K6_PID" 2>/dev/null || true; fi
  stop_sinks; stop_server; restore_pinning
}
trap cleanup EXIT

record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }   # testid phase start end status

group_lag() { kg --describe --group "$GROUP" 2>/dev/null | awk -v t="$TOPIC" '$2==t && $6 ~ /^[0-9]+$/ {l+=$6; p++} END{print l+0, p+0}'; }
end_offsets_by_partition() {   # "partition end_offset" lines
  docker exec "$(live_broker)" /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server "$BOOTSTRAP_INT" --topic "$TOPIC" --time -1 2>/dev/null \
    | awk -F: '{print $2, $3}'
}
topic_total() { end_offsets_by_partition | awk '{s+=$2} END{print s+0}'; }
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

# Every Kafka key of the topic as "partition<TAB>key" lines, into $1. One console consumer per partition, reading
# from offset 0 exactly as many records as the partition holds (--max-messages), so the count is exact. --partition
# makes the tool use manual assignment: no consumer group is created. print.value=false: the Avro value is binary.
# Prints the total number of keys written.
dump_keys() {
  local f="$1" p end
  : >"$f"
  while read -r p end; do
    [ "${end:-0}" -gt 0 ] || continue
    TMO=120 timeout 120 docker exec "$(live_broker)" /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server "$BOOTSTRAP_INT" \
        --topic "$TOPIC" --partition "$p" --offset earliest --max-messages "$end" --timeout-ms 60000 \
        "$FMT_OPT" print.key=true "$FMT_OPT" print.value=false 2>/dev/null \
      | tr -d '\r' | awk -v p="$p" 'NF {print p "\t" $1}' >>"$f" || true
  done < <(end_offsets_by_partition)
  wc -l <"$f" | tr -d ' '
}
# Records per event_id from a key dump: "k1 k_many k_max" = event_ids with exactly 1 record, with more than 1, and
# the most records one event_id has.
per_key_stats() { awk -F'\t' '{n[tolower($2)]++} END{for (k in n) { if (n[k]==1) one++; else many++; if (n[k]>mx) mx=n[k] } print one+0, many+0, mx+0}' "$1"; }

# The counters, read before k6 (B) and after the drain (A).
#   idem_*      ep_idem_requests_total by result: new | replayed | in_progress | disabled | fail_* (API process only)
#   acked       records Kafka acknowledged to the API
#   consumed    records the sinks read, BEFORE dedup; inserted / dups = new rows / copies the sink found stored
declare -A B=() A=()
snap() {   # snap <array name>
  local -n S="$1"
  local r
  for r in new replayed in_progress payload_mismatch disabled fail_open fail_closed; do S[idem_$r]=$(api_sum ep_idem_requests_total "result=\"$r\""); done
  S[http409]=$(api_sum http_requests_total 'status="409"')
  S[acked]=$(api_sum ep_kafka_messages_acked_total)
  S[complete_fail]=$(api_sum ep_idem_complete_failures_total)
  S[consumed]=$(sinks_sum ep_consumer_messages_consumed_total)
  S[inserted]=$(sinks_sum ep_sink_rows_inserted_total)
  S[dups]=$(sinks_sum ep_sink_duplicates_total)
}
seg() { local -n X="$1" Y="$2"; echo $(( ${Y[$3]} - ${X[$3]} )); }   # seg <from> <to> <counter>

run_k6() {   # run_k6 <label> <phase> [extra VAR=value ...]   (extra env names are forwarded to k6 by runner.sh)
  local label="$1" phase="$2"; shift 2
  ( cd "$RUNNER_DIR" && env RESULTS_ROOT="$HERE/results" RESULTS_NAME="$RESULTS_NAME" LABEL="$label" SCRIPT="stage-3/C7/script.js" \
      RUN_ID="$rid" BASE_MS="$BASE_MS" PHASE="$phase" CONC="$CONC" CRASH_KEYS="$CRASH_KEYS" POLL_MS="$POLL_MS" RECOVER_MAX_S="$RECOVER_MAX_S" \
      API_KEY="$API_KEY" BASE_URL="$BASE_URL" ROUTE="/healthz" "$@" ./runner.sh ) >>"$CAP/$label.k6.out" 2>&1
}
lap_json() { find "$OUT" -name "${1}_*-lap.json" 2>/dev/null | sort | tail -1; }
# A sub-metric's count (Counter) or one of its stats (Trend) from a lap JSON, or NA.
jc() { [ -n "$1" ] && jq -r --arg m "$2" '.metrics[$m].count // .metrics[$m].values.count // 0' "$1" || echo NA; }
jt() { [ -n "$1" ] && jq -r --arg m "$2" --arg s "$3" '(.metrics[$m][$s] // .metrics[$m].values[$s] // "NA") | if type=="number" then (.*10|round/10) else . end' "$1" || echo NA; }

# ---- 5. Part 1: one burst pass ----------------------------------------------------------
burst_pass() {   # burst_pass <pass no> <idem on|off>
  local no="$1" idem="$2" status=ok t0 t1 drain=NA j keys_file nkeys kafka_total k1 kmany kmax rows ids o
  testid="c7-b-r${rep}-p${no}-idem-${idem}"; rid=$(run_id burst "$rep" "$no"); LOGP="$testid"
  TOPIC="c7-b-r${rep}-p${no}"; GROUP="${TOPIC}-$(date +%s)"; SERVER_LOG="$CAP/$testid.server.out"
  BASE_MS=$(( $(date +%s) * 1000 ))
  echo; echo "== burst repeat $rep pass $no: IDEM $idem ($testid, RUN_ID $rid, topic $TOPIC) =="
  CAP_FILE="$CAP/$testid.txt"; : >"$CAP_FILE"

  stop_sinks; stop_server
  for c in $KAFKA_CONTAINERS; do for _ in $(seq 1 60); do [ "$(docker inspect -f '{{.State.Health.Status}}' "$c")" = healthy ] && break; sleep 1; done; done
  recreate_topic "$TOPIC"
  start_sinks
  local on; on=$([ "$idem" = on ] && echo true || echo false)
  start_server "$on" "$BURST_INFLIGHT_TTL_S"
  wait_server_ready "$on" || die "ingest-api not ready (see $SERVER_LOG)"
  echo "=== $testid start $(date -Is): redis dbsize $(redis dbsize | tr -d '\r'), IDEM_ENABLED=$on" >>"$CAP_FILE"

  snap B
  t0=$(date +%s)
  run_k6 "$testid" measured IDEM="$idem" TTL="$BURST_INFLIGHT_TTL_S" RATE="$RATE" DURATION="$DURATION" RETRY=1 &
  K6_PID=$!
  wait "$K6_PID" || { status=FAILED; echo "!! $testid: k6 failed (dropped iterations?) - see $CAP/$testid.k6.out"; }
  K6_PID=""
  drain=$(drain_topic) || { status=DRAIN_TIMEOUT; echo "!! lag did not reach 0 in ${DRAIN_TIMEOUT_S}s"; }
  t1=$(date +%s)
  snap A
  stop_server; stop_sinks   # nothing writes to the topic or the table any more: the dump and the row counts are final

  keys_file="$CAP/$testid.keys.tsv"
  nkeys=$(dump_keys "$keys_file")
  kafka_total=$(topic_total)
  [ "$nkeys" = "$kafka_total" ] || { [ "$status" = ok ] && status=KAFKA_DUMP_SHORT; echo "!! dumped $nkeys keys, the topic holds $kafka_total"; }
  read -r k1 kmany kmax < <(per_key_stats "$keys_file")
  read -r rows ids < <(pgq "SELECT count(*), count(DISTINCT event_id) FROM events WHERE tenant_id='$TENANT' AND $(RANGE "$rid")" | tr '|' ' ' | tr -d '\r')
  echo "=== $testid end $(date -Is): kafka $kafka_total records ($nkeys keys dumped), redis dbsize $(redis dbsize | tr -d '\r')" >>"$CAP_FILE"

  j=$(lap_json "$testid")
  local g0 g1 gm f_new f_rep f_409 f_err f_oth r_new r_rep r_409 r_oth
  g0=$(jc "$j" 'c7_groups{new:0}'); g1=$(jc "$j" 'c7_groups{new:1}'); gm=$(jc "$j" 'c7_groups{new:many}')
  f_new=$(jc "$j" 'c7_requests{attempt:first,outcome:new}'); f_rep=$(jc "$j" 'c7_requests{attempt:first,outcome:replayed}')
  f_409=$(jc "$j" 'c7_requests{attempt:first,outcome:in_progress}'); f_err=$(jc "$j" 'c7_requests{attempt:first,outcome:conn_error}')
  f_oth=$(jc "$j" 'c7_requests{attempt:first,outcome:other}')
  r_new=$(jc "$j" 'c7_requests{attempt:retry,outcome:new}'); r_rep=$(jc "$j" 'c7_requests{attempt:retry,outcome:replayed}')
  r_409=$(jc "$j" 'c7_requests{attempt:retry,outcome:in_progress}')
  r_oth=$(( $(jc "$j" 'c7_requests{attempt:retry,outcome:conn_error}') + $(jc "$j" 'c7_requests{attempt:retry,outcome:other}') ))

  record "$testid" "burst idem=$idem" "$t0" "$t1" "$status"
  printf '%s\n' "$testid	$rep	$idem	$t0	$t1	$status	$(( g0 + g1 + gm ))	$g0	$g1	$gm	$f_new	$f_rep	$f_409	$f_err	$f_oth	$r_new	$r_rep	$r_409	$r_oth	$(seg B A idem_new)	$(seg B A idem_replayed)	$(seg B A idem_in_progress)	$(seg B A idem_disabled)	$(( $(seg B A idem_fail_open) + $(seg B A idem_fail_closed) ))	$(seg B A acked)	$kafka_total	$k1	$kmany	$kmax	$(seg B A consumed)	$(seg B A inserted)	$(seg B A dups)	$rows	$ids	$drain" >>"$PASSES_TSV"
  echo "  bursts=$(( g0 + g1 + gm )) (one winner $g1, none $g0, several $gm)  first: new $f_new replayed $f_rep 409 $f_409 conn $f_err other $f_oth  retry: replayed $r_rep new $r_new 409 $r_409"
  echo "  kafka=$kafka_total (keys with 1 record $k1, with more $kmany, max $kmax)  rows=$rows ids=$ids  dups=$(seg B A dups)  drain ${drain}s  [$status]"

  if [ -n "$j" ]; then
    python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase measured --rate "$RATE" --var "idem=$idem" \
      --extra "repeat=$rep" --extra "bursts=$(( g0 + g1 + gm ))" --extra "one_winner=$g1" --extra "multi_winner=$gm" \
      --extra "first_409=$f_409" --extra "first_replayed=$f_rep" --extra "kafka=$kafka_total" --extra "rows=$rows" \
      --extra "dups=$(seg B A dups)" --ok-code 202 --fail-code 409 --out "$SUMMARY" \
      || echo "WARN: analyze.py failed for $testid" >&2
  fi
  kt --delete --topic "$TOPIC" >/dev/null 2>&1 || true
  sleep "$GAP_S"
}

# ---- 6. Part 2: one crash-and-recover trial ------------------------------------------------
crash_trial() {   # crash_trial <trial no> <inflight ttl s>
  local no="$1" ttl="$2" status=ok t0 t1 t_kill kill_ms down_s=NA drain=NA fired=no jc_ jr keys_file nkeys kafka_total kafka_at_kill
  testid="c7-c-r${rep}-p${no}-ttl-${ttl}"; rid=$(run_id crash "$rep" "$no"); LOGP="$testid"
  TOPIC="c7-c-r${rep}-p${no}"; GROUP="${TOPIC}-$(date +%s)"; SERVER_LOG="$CAP/$testid.server.out"
  BASE_MS=$(( $(date +%s) * 1000 ))
  echo; echo "== crash repeat $rep trial $no: IDEM_INFLIGHT_TTL_S=$ttl ($testid, RUN_ID $rid, topic $TOPIC) =="
  CAP_FILE="$CAP/$testid.txt"; : >"$CAP_FILE"

  stop_sinks; stop_server
  for c in $KAFKA_CONTAINERS; do for _ in $(seq 1 60); do [ "$(docker inspect -f '{{.State.Health.Status}}' "$c")" = healthy ] && break; sleep 1; done; done
  recreate_topic "$TOPIC"
  start_sinks
  start_server true "$ttl" "$FAULT_POINT@1"
  wait_server_ready true || die "armed ingest-api not ready (see $SERVER_LOG)"
  grep -q "DEBUG FAULTS ARMED" "$SERVER_LOG" || die "the API did not log 'DEBUG FAULTS ARMED' (see $SERVER_LOG)"
  snap B
  local log0; log0=$(wc -c <"$SERVER_LOG")
  t0=$(date +%s)

  # 1. The crash burst. Watch the API pid while k6 runs; the kill time is when the pid is gone (+- 20 ms).
  run_k6 "$testid-crash" crash IDEM=on TTL="$ttl" &
  K6_PID=$!
  local deadline=$(( $(date +%s) + CRASH_WAIT_S ))
  while alive "$SERVER_PID" && [ "$(date +%s)" -lt "$deadline" ]; do sleep 0.02; done
  if alive "$SERVER_PID"; then
    status=NO_CRASH; echo "!! the API did not die within ${CRASH_WAIT_S}s"; t_kill=$(now_s); kill_ms=$(now_ms)
  else
    t_kill=$(now_s); kill_ms=$(now_ms); wait "$SERVER_PID" 2>/dev/null || true; SERVER_PID=""
    tail -c +"$((log0+1))" "$SERVER_LOG" | grep -q "\[fault\] CRASH_AT=$FAULT_POINT" && fired=yes
    [ "$fired" = yes ] || { status=DIED_OTHERWISE; echo "!! the API died without the fault line"; }
  fi
  echo "  API died at +$(since "$t0" "$t_kill")s (fault line: $fired)"

  # 2. Right after the kill, before anything else touches the keys: every crash key in Redis with its value and PTTL,
  # in ONE call (a Lua script), so the TTLs are read at one moment. Value: inflight:<hash>:<owner>:<startedMs> or done:...
  local redis_file="$CAP/$testid.redis.txt"
  redis EVAL "local o={} for _,k in ipairs(redis.call('KEYS', ARGV[1])) do o[#o+1]=k..' '..(redis.call('GET',k) or '-')..' '..redis.call('PTTL',k) end return o" \
    0 "idem:$TENANT:$rid-0002-*" 2>/dev/null | tr -d '\r' >"$redis_file" || true
  local inflight done_n absent ttl_min ttl_max age_max
  read -r inflight done_n ttl_min ttl_max age_max < <(awk -v km="$kill_ms" '
      { split($2, v, ":"); if (v[1]=="inflight") { n++; t=$3; if (mn=="" || t<mn) mn=t; if (t>mx) mx=t; a=km-v[4]; if (a>am) am=a } else if (v[1]=="done") d++ }
      END { print n+0, d+0, (mn=="" ? "NA" : mn), (mx=="" ? "NA" : mx), am+0 }' "$redis_file")
  absent=$(( CRASH_KEYS - inflight - done_n ))
  kafka_at_kill=$(topic_total)
  echo "  at the kill: inflight keys $inflight (PTTL ${ttl_min}..${ttl_max} ms, oldest acquired ${age_max} ms before the kill), done $done_n, absent $absent; kafka records $kafka_at_kill"
  { echo "=== $testid kill $(date -Is) kill_ms=$kill_ms: inflight $inflight done $done_n absent $absent pttl_ms ${ttl_min}..${ttl_max} kafka_at_kill $kafka_at_kill"; cat "$redis_file"; } >>"$CAP_FILE"
  wait "$K6_PID" || echo "  (crash-phase k6 exited non-zero; expected when its requests fail - see $CAP/$testid-crash.k6.out)"
  K6_PID=""

  # 3. Restart without the fault, same TTL, like a supervisor would. Then the recover phase.
  start_server true "$ttl"
  if wait_server_ready true; then down_s=$(since "$t_kill"); else status=NO_RESTART; echo "!! API not ready after the restart"; fi
  echo "  API back after ${down_s}s; recovering (poll every ${POLL_MS} ms, at most ${RECOVER_MAX_S}s)"
  run_k6 "$testid-recover" recover IDEM=on TTL="$ttl" KILL_MS="$kill_ms" &
  K6_PID=$!
  wait "$K6_PID" || { [ "$status" = ok ] && status=FAILED; echo "!! recover-phase k6 failed - see $CAP/$testid-recover.k6.out"; }
  K6_PID=""
  drain=$(drain_topic) || { [ "$status" = ok ] && status=DRAIN_TIMEOUT; echo "!! lag did not reach 0 in ${DRAIN_TIMEOUT_S}s"; }
  t1=$(date +%s)
  snap A    # the API counters are the restarted process's only; the sink counters cover the whole trial
  stop_server; stop_sinks

  # 4. Kafka records and rows per crash key.
  keys_file="$CAP/$testid.keys.tsv"
  nkeys=$(dump_keys "$keys_file")
  kafka_total=$(topic_total)
  [ "$nkeys" = "$kafka_total" ] || { [ "$status" = ok ] && status=KAFKA_DUMP_SHORT; echo "!! dumped $nkeys keys, the topic holds $kafka_total"; }
  local k1 kmany kmax rows ids
  read -r k1 kmany kmax < <(per_key_stats "$keys_file")
  read -r rows ids < <(pgq "SELECT count(*), count(DISTINCT event_id) FROM events WHERE tenant_id='$TENANT' AND $(RANGE "$rid")" | tr '|' ' ' | tr -d '\r')

  jc_=$(lap_json "$testid-crash"); jr=$(lap_json "$testid-recover")
  local c_409 c_err c_new c_rep c_oth rk_new rk_rep rk_gave p_409 p_err a_rep a_new rec_med_y rec_max_y rec_min_y rec_med_n
  c_409=$(jc "$jc_" 'c7_requests{attempt:crash,outcome:in_progress}'); c_err=$(jc "$jc_" 'c7_requests{attempt:crash,outcome:conn_error}')
  c_new=$(jc "$jc_" 'c7_requests{attempt:crash,outcome:new}'); c_rep=$(jc "$jc_" 'c7_requests{attempt:crash,outcome:replayed}')
  c_oth=$(jc "$jc_" 'c7_requests{attempt:crash,outcome:other}')
  rk_new=$(jc "$jr" 'c7_keys{result:new}'); rk_rep=$(jc "$jr" 'c7_keys{result:replayed}'); rk_gave=$(jc "$jr" 'c7_keys{result:gave_up}')
  p_409=$(jc "$jr" 'c7_requests{attempt:recover,outcome:in_progress}')
  p_err=$(( $(jc "$jr" 'c7_requests{attempt:recover,outcome:conn_error}') + $(jc "$jr" 'c7_requests{attempt:recover,outcome:other}') ))
  a_rep=$(jc "$jr" 'c7_requests{attempt:after,outcome:replayed}'); a_new=$(jc "$jr" 'c7_requests{attempt:after,outcome:new}')
  rec_min_y=$(jt "$jr" 'c7_recover_ms{waited:yes}' min); rec_med_y=$(jt "$jr" 'c7_recover_ms{waited:yes}' med); rec_max_y=$(jt "$jr" 'c7_recover_ms{waited:yes}' max)
  rec_med_n=$(jt "$jr" 'c7_recover_ms{waited:no}' med)

  record "$testid" "crash ttl=$ttl" "$t0" "$t1" "$status"
  printf '%s\n' "$testid	$rep	$ttl	$t0	$t1	$status	$fired	$kill_ms	$c_409	$c_err	$c_new	$c_rep	$c_oth	$inflight	$done_n	$absent	$ttl_min	$ttl_max	$age_max	$kafka_at_kill	$down_s	$rk_new	$rk_rep	$rk_gave	$p_409	$p_err	$rec_min_y	$rec_med_y	$rec_max_y	$rec_med_n	$a_rep	$a_new	$(seg B A idem_new)	$kafka_total	$k1	$kmany	$kmax	$(seg B A consumed)	$(seg B A inserted)	$(seg B A dups)	$rows	$ids	$drain" >>"$CRASH_TSV"
  echo "  losers during the crash: 409 $c_409, no answer $c_err (new $c_new, replayed $c_rep, other $c_oth)"
  echo "  recover: keys new $rk_new, replayed $rk_rep, gave up $rk_gave; 409s while polling $p_409; kill -> 202 (waited) min/med/max ${rec_min_y}/${rec_med_y}/${rec_max_y} ms; after: replayed $a_rep new $a_new"
  echo "  kafka=$kafka_total (keys with 1 record $k1, with more $kmany)  rows=$rows ids=$ids  sink dups=$(seg B A dups)  [$status]"
  kt --delete --topic "$TOPIC" >/dev/null 2>&1 || true
  sleep "$GAP_S"
}

# ---- 7. Main ------------------------------------------------------------------
preflight
mkdir -p "$CAP"
{
  echo "experiment: C7   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo n/a) $(git -C "$REPO" status --porcelain 2>/dev/null | wc -l) dirty files"
  echo "kernel: $(uname -r)   node: $(node -v 2>/dev/null)   k6: $(k6 version 2>/dev/null | head -1)"
  echo "settings: PARTS=[$PARTS] RATE=$RATE bursts/s CONC=$CONC DURATION=$DURATION IDEM_LIST=[$IDEM_LIST] REPEATS=$REPEATS TTL_LIST=[$TTL_LIST] CRASH_REPEATS=$CRASH_REPEATS CRASH_KEYS=$CRASH_KEYS POLL_MS=$POLL_MS RECOVER_MAX_S=$RECOVER_MAX_S IDEM_TTL_S=$IDEM_TTL_S_RUN BURST_INFLIGHT_TTL_S=$BURST_INFLIGHT_TTL_S BATCH=$BATCH PARTITIONS=$PARTITIONS"
  echo "pinning: api $SERVER_CPUS | sinks ${SINK_CPU_LIST[*]} | brokers $KAFKA_CPUS | k6 $K6_CPUS | monitoring/pg/redis $MON_CPUS"
  echo "api env: $API_ENV"
  echo "crash fault: DEBUG_FAULTS=true FAULTS=$FAULT_POINT@1 (first start of a crash trial only)"
  echo "sink env: $SINK_ENV"
  echo "redis: $(redis info server | grep '^redis_version:' | tr -d '\r')   postgres: $(pgq 'show server_version' | tr -d ' ')   console consumer option: $FMT_OPT"
  echo "invocation: $INVOCATION (RUN_ID = c7 + part/pass letter + repeat + this)"
} >"$OUT/env.txt"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
[ -f "$PASSES_TSV" ] || printf 'testid\trepeat\tidem\tstart_epoch\tend_epoch\tstatus\tbursts\tbursts_new0\tbursts_new1\tbursts_new_many\tfirst_new\tfirst_replayed\tfirst_409\tfirst_conn_error\tfirst_other\tretry_new\tretry_replayed\tretry_409\tretry_other\tidem_new\tidem_replayed\tidem_in_progress\tidem_disabled\tidem_fail\tacked\tkafka\tkeys_1rec\tkeys_more\tkeys_max_rec\tconsumed\tinserted\tdups\trows\tdistinct_ids\tdrain_s\n' >"$PASSES_TSV"
[ -f "$CRASH_TSV" ] || printf 'testid\trepeat\tttl_s\tstart_epoch\tend_epoch\tstatus\tfault_line\tkill_ms\tcrash_409\tcrash_conn_error\tcrash_new\tcrash_replayed\tcrash_other\tinflight_at_kill\tdone_at_kill\tabsent_at_kill\tpttl_min_ms\tpttl_max_ms\toldest_inflight_age_ms\tkafka_at_kill\tdown_s\tkeys_recovered_new\tkeys_recovered_replayed\tkeys_gave_up\trecover_409\trecover_err\trecover_ms_min\trecover_ms_med\trecover_ms_max\trecover_ms_med_nowait\tafter_replayed\tafter_new\tidem_new_after_restart\tkafka\tkeys_1rec\tkeys_more\tkeys_max_rec\tconsumed\tinserted\tdups\trows\tdistinct_ids\tdrain_s\n' >"$CRASH_TSV"

for c in $KAFKA_CONTAINERS; do pin_container "$c" "$KAFKA_CPUS"; done
for c in $MON_CONTAINERS; do pin_container "$c" "$MON_CPUS"; done

if has_part burst; then
  for rep in $(seq 1 "$REPEATS"); do
    echo; echo "######## burst repeat $rep: variant order [$(flip "$rep" "$IDEM_LIST")] ########"
    no=0; for v in $(flip "$rep" "$IDEM_LIST"); do no=$((no+1)); burst_pass "$no" "$v"; done
  done
fi
if has_part crash; then
  for rep in $(seq 1 "$CRASH_REPEATS"); do
    echo; echo "######## crash repeat $rep: TTL order [$(flip "$rep" "$TTL_LIST")] ########"
    no=0; for t in $(flip "$rep" "$TTL_LIST"); do no=$((no+1)); crash_trial "$no" "$t"; done
  done
fi

if has_part burst; then echo; echo "== burst passes ($PASSES_TSV) =="; column -t -s $'\t' "$PASSES_TSV" 2>/dev/null || cat "$PASSES_TSV"; fi
if has_part crash; then echo; echo "== crash trials ($CRASH_TSV) =="; column -t -s $'\t' "$CRASH_TSV" 2>/dev/null || cat "$CRASH_TSV"; fi
if has_part burst; then echo; echo "== k6 burst passes ($SUMMARY) =="; python3 "$ANALYZE" table "$SUMMARY" 2>/dev/null || echo "(no summary rows)"; fi
echo; echo "Done. Zoom Grafana to the times in $RUNS_TSV (epoch seconds)."
