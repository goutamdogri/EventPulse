#!/usr/bin/env bash
# C4: Dedup window expiry
# ONE command runs everything:
#     ./run.sh            3 repeats x 5 steps (4 k6 passes + 1 timed wait), about 10 min per repeat, about 31 min in total
#
# The API's Redis idempotency key lives only IDEM_TTL_S seconds. C4 makes that window short (300 s instead of the
# default 3600 s) so I can replay the same events once inside the window and once after it, and see which layer
# stops each copy and what the copy cost on its way.
#
# What one repeat does (a fresh topic, a fresh consumer group, a fresh RUN_ID so nothing is shared with other repeats):
#   S1 first             k6 sends N_EVENTS new events through the ingest-api. Each one leaves a Redis key that expires
#                        IDEM_TTL_S seconds after its Kafka ack
#   S2 replay-in-window  the SAME events again (same event_id, same body), about 2 minutes later: every key is still
#                        there, so the API should answer from Redis and produce nothing
#   S3 wait-expiry       no traffic. Sleep until IDEM_TTL_S + EXPIRY_MARGIN_S seconds after the START of S1. The keys of
#                        S1 die one by one over the 102 s it lasted, so at this moment only the oldest ones are gone; but
#                        S4 sends event i at the same offset i/RATE as S1 did, so each copy arrives EXPIRY_MARGIN_S after
#                        its own key expired. Then count the keys of the run still in Redis (a snapshot, not 0)
#   S4 replay-expired    the same events a third time. The API finds no key, treats every copy as new and produces it
#                        to Kafka; only the sink's ON CONFLICT (tenant_id, event_id) is left to stop it
#   S5 replay-rearmed    and once more, right after S4: S4 wrote fresh keys, so the API should stop these again
# After every step: wait until the group's lag is 0, then read every counter (API, sinks, Kafka end offsets and bytes,
# Redis keys of the run, rows in Postgres) and write one line to steps.tsv. The k6 passes also get one line in
# summary.tsv (shared analyze.py).
#
# Usage:  DRY_RUN=1 ./run.sh                                                              print the plan, run nothing
#         N_EVENTS=5000 RATE=500 IDEM_TTL_S=90 REPEATS=1 RESULTS_NAME=c4-trial ./run.sh   small trial (never quote it)
#
# Env knobs: N_EVENTS, RATE, IDEM_TTL_S, EXPIRY_MARGIN_S, STEPS, REPEATS, BATCH, RESULTS_NAME, PARTITIONS,
#            DRAIN_TIMEOUT_S, GAP_S, DRY_RUN (see README).
set -euo pipefail

# ---- 1. Settings (override from the environment) ------------------------------
N_EVENTS="${N_EVENTS:-100000}"                  # distinct events of one repeat; every pass sends exactly these
RATE="${RATE:-1000}"                            # req/s of every pass
# RATE x DURATION must cover N_EVENTS: 2 s more than needed, the extra iterations send nothing (see script.js)
DURATION_S="${DURATION_S:-$(( (N_EVENTS + RATE - 1) / RATE + 2 ))}"
DURATION="${DURATION_S}s"
# The window under test. 300 s is long enough for S2 to start well inside it (S2 starts about DURATION + drain + GAP
# = ~125 s after S1) and short enough that waiting for the expiry costs only ~1.5 min per repeat.
IDEM_TTL_S_RUN="${IDEM_TTL_S:-300}"
# Safety margin on both sides of the window: a "replay-in-window" pass must start at least this long BEFORE the
# keys expire, and "replay-expired" at least this long AFTER. It covers the k6 start-up time (1 to 2 s), the time from
# a request to its Kafka ack (the key's TTL starts at the ack, not at the request) and Redis expiry being a few ms late.
EXPIRY_MARGIN_S="${EXPIRY_MARGIN_S:-30}"
STEPS="${STEPS:-first replay-in-window wait-expiry replay-expired replay-rearmed}"
REPEATS="${REPEATS:-3}"
RESULTS_NAME="${RESULTS_NAME:-c4-window-expiry}"
PARTITIONS="${PARTITIONS:-6}"
BATCH="${BATCH:-500}"                           # rows per chunk in the sink (CONSUMER_MAX_BATCH_SIZE and SINK_MAX_ROWS)
GAP_S="${GAP_S:-10}"                            # quiet seconds between steps, so the steps are separate in Grafana
SESSION_TIMEOUT_MS="${SESSION_TIMEOUT_MS:-6000}"
HEARTBEAT_MS="${HEARTBEAT_MS:-1000}"
REBALANCE_TIMEOUT_MS="${REBALANCE_TIMEOUT_MS:-8000}"
BASE_PORT="${BASE_PORT:-8000}"                  # consumer n listens on BASE_PORT+n (8001..8003 are scraped by Prometheus)
N_SINKS=3
JOIN_TIMEOUT_S="${JOIN_TIMEOUT_S:-60}"
DRAIN_TIMEOUT_S="${DRAIN_TIMEOUT_S:-300}"
BASE_URL="${BASE_URL:-http://localhost:8000}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
PG_CONTAINER="${PG_CONTAINER:-ep-postgres}"; PG_USER="${PG_USER:-eventpulse}"; PG_DB="${PG_DB:-eventpulse}"
REDIS_CONTAINER="${REDIS_CONTAINER:-ep-redis}"
# Pinning (same as C1): server 0,6 | consumer-sinks 1 and 7 (the 3rd one shares cpu 1) | brokers 2,8,3,9 | k6 4,10 |
# monitoring + Postgres + Redis 5,11.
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
TENANT="c4-t1"; API_KEY="c4key"

# The API settings: the same producer settings as C1 (acks=all, idempotent producer, key = event_id). Idempotency is
# ON for the whole repeat; only the window is short. IDEM_INFLIGHT_TTL_S stays at its default (30 s), which is
# below IDEM_TTL_S as config.ts requires.
API_ENV="KAFKA_ACKS=-1 KAFKA_IDEMPOTENT=true KAFKA_COMPRESSION=none KAFKA_LINGER_MS=0 BATCH_MAX_MESSAGES=500 BATCH_MAX_WAIT_MS=5 BATCH_MAX_BYTES=900000 BATCH_MAX_IN_FLIGHT=1 KAFKA_KEY_MODE=event IDEM_ENABLED=true IDEM_TTL_S=$IDEM_TTL_S_RUN"
# The consumer-sink settings. SINK_DEDUP=true: INSERT ... ON CONFLICT (tenant_id, event_id) DO NOTHING into events, the real sink.
SINK_ENV="CONSUMER_FROM_BEGINNING=true CONSUMER_PARTITIONS_CONCURRENTLY=2 CONSUMER_MAX_BATCH_SIZE=$BATCH SINK_MAX_ROWS=$BATCH PG_POOL_MAX=6 LAG_POLL_MS=1000 LOG_ENABLED=true CONSUMER_SESSION_TIMEOUT_MS=$SESSION_TIMEOUT_MS CONSUMER_HEARTBEAT_INTERVAL_MS=$HEARTBEAT_MS CONSUMER_REBALANCE_TIMEOUT_MS=$REBALANCE_TIMEOUT_MS SINK_DEDUP=true"
# Anything of my shell that could change a run is removed (node --env-file .env does not override variables that are
# already set). IDEM_TTL_S was copied into IDEM_TTL_S_RUN above, so unsetting it here is safe.
for k in KAFKA_ACKS KAFKA_IDEMPOTENT KAFKA_COMPRESSION KAFKA_LINGER_MS BATCH_MAX_MESSAGES BATCH_MAX_WAIT_MS BATCH_MAX_BYTES BATCH_MAX_IN_FLIGHT BATCH_MAX_QUEUE KAFKA_TOPIC KAFKA_KEY_MODE API_KEYS \
         IDEM_ENABLED IDEM_TTL_S IDEM_INFLIGHT_TTL_S IDEM_FAILURE_POLICY IDEM_KEY_PREFIX \
         CONSUMER_TOPIC CONSUMER_GROUP_ID CONSUMER_FROM_BEGINNING CONSUMER_ASSIGNOR CONSUMER_PARTITIONS_CONCURRENTLY CONSUMER_MAX_BATCH_SIZE \
         CONSUMER_SESSION_TIMEOUT_MS CONSUMER_HEARTBEAT_INTERVAL_MS CONSUMER_REBALANCE_TIMEOUT_MS SINK_MAX_ROWS SINK_PROCESSING_DELAY_MS \
         SINK_PROCESSING_DELAY_CHUNKS SINK_PROCESSING_DELAY_SKIP_CHUNKS SINK_DEDUP SINK_NODEDUP_TABLE \
         CRASH_AT CRASH_AFTER_BATCHES DEBUG_FAULTS FAULTS PG_POOL_MAX LAG_POLL_MS METRICS_PORT KAFKA_CLIENT_ID KAFKA_HEALTH_MIN_ISR; do unset "$k" || true; done

for s in $STEPS; do case "$s" in first|replay-in-window|wait-expiry|replay-expired|replay-rearmed) ;; *) echo "ERROR: unknown step '$s'" >&2; exit 1;; esac; done
[ "${STEPS%% *}" = first ] || { echo "ERROR: STEPS must start with 'first' (the other steps replay what it stored)" >&2; exit 1; }
# The in-window pass starts about DURATION + ~10 s drain + GAP after the first one; it must still be EXPIRY_MARGIN_S
# before the keys expire. Checked again at run time (window_check), this is only the early, obvious case.
[ $(( DURATION_S + 10 + GAP_S + EXPIRY_MARGIN_S )) -lt "$IDEM_TTL_S_RUN" ] \
  || { echo "ERROR: IDEM_TTL_S=$IDEM_TTL_S_RUN is too short for a pass of ${DURATION_S}s: an in-window replay cannot start inside the window" >&2; exit 1; }
[ "$IDEM_TTL_S_RUN" -ge 30 ] || { echo "ERROR: IDEM_TTL_S must be >= 30 (the default IDEM_INFLIGHT_TTL_S, config.ts rejects a smaller one)" >&2; exit 1; }

# RUN_ID of a repeat: 8 hex chars = c4 + repeat (1 hex) + 5 hex of this invocation's start time. It is the first block of
# every event_id, so a repeat (or a second run of this script) never meets keys or rows of another one.
INVOCATION="$(printf '%05x' $(( $(date +%s) & 0xfffff )))"
run_id() { printf 'c4%01x%s' "$1" "$INVOCATION"; }

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"      # loadtests/k6/stage-3/C4
STAGE_DIR="$(dirname "$HERE")"
RUNNER_DIR="$(dirname "$STAGE_DIR")"
ANALYZE="$RUNNER_DIR/analyze.py"
REPO="$(cd "$RUNNER_DIR/../.." && pwd)"
API_DIR="$REPO/services/ingest-api"
SINK_DIR="$REPO/services/consumer-sink"
OUT="$HERE/results/$RESULTS_NAME"
CAP="$OUT/captures"; RUNS_TSV="$OUT/runs.tsv"; SUMMARY="$OUT/summary.tsv"; STEPS_TSV="$OUT/steps.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }

# ---- 3. Plan / dry run ---------------------------------------------------------
n_steps=$(wc -w <<<"$STEPS"); n_k6=$(tr ' ' '\n' <<<"$STEPS" | grep -vc '^wait-expiry$' || true)
# rough time: a pass = DURATION + ~10 s drain + GAP; the expired pass cannot start before TTL + margin after the first
# pass started, so a repeat with it lasts at least TTL + margin + one more pass after it; + ~30 s topic and process starts
per_rep=$(( n_k6*(DURATION_S+10+GAP_S) + 30 ))
if grep -qw replay-expired <<<"$STEPS"; then
  after=$(( $(tr ' ' '\n' <<<"$STEPS" | sed -n '/^replay-expired$/,$p' | grep -vc '^wait-expiry$') * (DURATION_S+10+GAP_S) ))
  min_rep=$(( IDEM_TTL_S_RUN + EXPIRY_MARGIN_S + after + 30 )); [ "$min_rep" -gt "$per_rep" ] && per_rep=$min_rep
fi
echo "== C4: $REPEATS repeats x $n_steps steps ($n_k6 k6 passes of $N_EVENTS events at $RATE req/s for $DURATION), IDEM_TTL_S=$IDEM_TTL_S_RUN, margin ${EXPIRY_MARGIN_S}s =="
echo "== expected total time: about $(( (REPEATS*per_rep + 59)/60 )) min; results in $OUT =="
if [ "$DRY_RUN" = 1 ]; then
  echo "  API:   KAFKA_BROKERS=$K_BROKERS KAFKA_TOPIC=c4-events-r<n> API_KEYS=$API_KEY:$TENANT $API_ENV"
  echo "         taskset -c $SERVER_CPUS node --env-file=.env dist/main.js   (in services/ingest-api)"
  echo "  sinks: $N_SINKS x consumer-sink on cpus ${SINK_CPU_LIST[*]}, ports $((BASE_PORT+1))..$((BASE_PORT+N_SINKS)), group c4-r<n>-<epoch>, $SINK_ENV"
  echo "  k6:    pinned to $K6_CPUS, via loadtests/k6/runner.sh (SCRIPT=stage-3/C4/script.js)"
  echo "  pinning: brokers -> $KAFKA_CPUS, monitoring/Postgres/Redis -> $MON_CPUS (docker update, restored at exit)"
  for rep in $(seq 1 "$REPEATS"); do
    i=0
    for s in $STEPS; do
      i=$((i+1))
      case "$s" in
        wait-expiry) echo "  repeat $rep step $i: $s  (no traffic until first-start + ${IDEM_TTL_S_RUN}s + ${EXPIRY_MARGIN_S}s, then count keys idem:$TENANT:$(run_id "$rep")-* in Redis)";;
        replay-expired) echo "  repeat $rep step $i: $s  (k6 $N_EVENTS events, RUN_ID $(run_id "$rep"), starts no earlier than first-start + $(( IDEM_TTL_S_RUN + EXPIRY_MARGIN_S ))s)";;
        replay-in-window|replay-rearmed) echo "  repeat $rep step $i: $s  (k6 $N_EVENTS events, RUN_ID $(run_id "$rep"), must start before the keys it replays are $(( IDEM_TTL_S_RUN - EXPIRY_MARGIN_S ))s old)";;
        *) echo "  repeat $rep step $i: $s  (k6 $N_EVENTS events, RUN_ID $(run_id "$rep"))";;
      esac
    done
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
RANGE() { echo "event_id BETWEEN '$1-0000-0000-0000-000000000000' AND '$1-ffff-ffff-ffff-ffffffffffff'"; }
alive() { [ -r "/proc/$1/stat" ] && ! awk '{exit ($3=="Z")?0:1}' "/proc/$1/stat"; }   # a killed child waiting to be reaped is not alive

# Sum of one metric on one /metrics page: name must match exactly (labels ignored), and the line must contain the label
# filter if one is given, e.g.  msum 8000 ep_idem_requests_total 'result="replayed"'
msum() {
  curl -fsS --max-time 1 "localhost:$1/metrics" 2>/dev/null \
    | awk -v n="$2" -v f="${3:-}" '$1 !~ /^#/ { split($1, a, "{"); if (a[1]==n && (f=="" || index($1, f)>0)) s+=$NF } END{printf "%d", s+0}'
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
  for c in k6 taskset curl docker python3 awk node jq timeout ss; do command -v "$c" >/dev/null || die "'$c' not found in PATH"; done
  [ -x "$RUNNER_DIR/runner.sh" ] || die "$RUNNER_DIR/runner.sh missing or not executable"
  [ -f "$ANALYZE" ] || die "$ANALYZE missing"
  curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null \
    || die "Prometheus not ready at $PROM_URL (start the stack: docker compose -f infra/compose/docker-compose.yml -f infra/compose/docker-compose.kafka.yml up -d)"
  detect_containers
  for c in $KAFKA_CONTAINERS; do [ "$(docker inspect -f '{{.State.Health.Status}}' "$c")" = healthy ] || die "$c is not healthy"; done
  kt --list >/dev/null || die "kafka-topics.sh inside a broker failed"
  docker exec "$(live_broker)" test -x /opt/kafka/bin/kafka-get-offsets.sh || die "kafka-get-offsets.sh not found inside a broker (needed for records added per step)"
  docker exec "$(live_broker)" test -x /opt/kafka/bin/kafka-log-dirs.sh || die "kafka-log-dirs.sh not found inside a broker (needed for bytes added per step)"
  pgq "select 1" >/dev/null || die "cannot run psql in container $PG_CONTAINER"
  pgq "select 1 from information_schema.tables where table_name='sink_offsets'" | grep -q 1 || die "table sink_offsets missing: run the migrations (pnpm --filter @eventpulse/consumer-sink migrate:up)"
  [ "$(redis ping 2>/dev/null | tr -d '\r')" = PONG ] || die "redis-cli ping in $REDIS_CONTAINER failed (the API's idempotency store)"
  # Keys must disappear ONLY because their TTL ran out. With an eviction policy Redis could also drop them under
  # memory pressure, and then "expired" and "evicted" would look the same at the API.
  [ "$(redis config get maxmemory-policy | tail -1 | tr -d '\r')" = noeviction ] || die "Redis maxmemory-policy is not noeviction (keys could be evicted, not expired)"
  local p
  for p in "$BASE_PORT" $(seq $((BASE_PORT+1)) $((BASE_PORT+N_SINKS))); do
    ss -ltn "sport = :$p" | grep -q LISTEN && die "something already listens on :$p (an old ingest-api or consumer-sink?). Stop it first"
  done
  [ -f "$SINK_DIR/dist/main.js" ] || die "$SINK_DIR/dist/main.js missing: run 'pnpm --filter @eventpulse/consumer-sink build'"
  grep -rq "ep_sink_duplicates_total" "$SINK_DIR/dist" || die "consumer-sink dist has no ep_sink_duplicates_total: rebuild it"
  [ -f "$SINK_DIR/.env" ] || die "$SINK_DIR/.env missing"
  [ -f "$API_DIR/dist/main.js" ] || die "$API_DIR/dist/main.js missing: run 'pnpm --filter @eventpulse/ingest-api build'"
  grep -q "IDEM_TTL_S" "$API_DIR/dist/config.js" || die "ingest-api dist has no IDEM_TTL_S: rebuild it"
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

# --- ingest-api (one process for the whole repeat; idempotency always on) ----------
SERVER_PID=""
start_server() {
  stop_server
  # shellcheck disable=SC2086
  ( cd "$API_DIR" && exec env KAFKA_BROKERS="$K_BROKERS" KAFKA_TOPIC="$TOPIC" API_KEYS="$API_KEY:$TENANT" $API_ENV \
      taskset -c "$SERVER_CPUS" node --env-file=.env dist/main.js ) >>"$CAP/r$rep.server.out" 2>&1 &
  SERVER_PID=$!
  local _
  for _ in $(seq 1 30); do curl -fsS --max-time 1 "$BASE_URL/healthz" >/dev/null 2>&1 && break; sleep 1; done
  for _ in $(seq 1 20); do curl -fsS --max-time 2 "$BASE_URL/readyz" >/dev/null 2>&1 && return 0; sleep 1; done
  die "ingest-api not ready (see $CAP/r$rep.server.out)"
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
      METRICS_PORT="$((BASE_PORT+n))" KAFKA_CLIENT_ID="c4-sink-$n" $SINK_ENV \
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

cleanup() { stop_sinks; stop_server; restore_pinning; }
trap cleanup EXIT

record() { printf '%s\t%s\t%s\t%s\t%s\n' "$testid" "$1" "$2" "$3" "$4" >>"$RUNS_TSV"; }

# Lag of the group and log-end offsets of the topic. Columns of kafka-consumer-groups --describe:
# GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG ...
group_lag() { kg --describe --group "$GROUP" 2>/dev/null | awk -v t="$TOPIC" '$2==t && $6 ~ /^[0-9]+$/ {l+=$6; p++} END{print l+0, p+0}'; }
end_offsets() {   # total records in the topic (sum of the log-end offsets of all partitions)
  docker exec "$(live_broker)" /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server "$BOOTSTRAP_INT" --topic "$TOPIC" --time -1 2>/dev/null \
    | awk -F: '{s+=$3} END{printf "%d", s+0}'
}
# Bytes of the topic on disk, summed over every partition of every replica (so about 3x the bytes of one copy, RF=3).
# kafka-log-dirs prints a few text lines and then one JSON line: keep only the line that starts with "{".
topic_bytes() {
  docker exec "$(live_broker)" /opt/kafka/bin/kafka-log-dirs.sh --bootstrap-server "$BOOTSTRAP_INT" --describe --topic-list "$TOPIC" 2>/dev/null \
    | grep '^{' | jq '[.brokers[].logDirs[].partitions[] | .size] | add // 0' 2>/dev/null || echo 0
}
# Wait until the group's total lag is 0 on all partitions; prints the seconds it took. Returns 1 on timeout.
drain_topic() {
  local t0 i lag parts
  t0=$(date +%s.%N)
  for i in $(seq 1 "$DRAIN_TIMEOUT_S"); do
    read -r lag parts < <(group_lag) || { lag=-1; parts=0; }
    if [ "${parts:-0}" -ge "$PARTITIONS" ] && [ "${lag:--1}" = 0 ]; then
      awk -v a="$t0" -v b="$(date +%s.%N)" 'BEGIN{printf "%.1f", b-a}'; return 0
    fi
    sleep 1
  done
  echo NA; return 1
}

# Keys of this repeat still in Redis. SCAN walks the keyspace in small steps (--count 1000 keys per call), so unlike
# KEYS it never blocks Redis for long. It runs only between passes, never while k6 is sending.
# An expired key is never returned by SCAN, even if Redis has not physically removed it yet.
run_keys() { redis --scan --count 1000 --pattern "idem:$TENANT:$rid-*" | wc -l | tr -d ' '; }
redis_mem() { redis info memory | awk -F: '/^used_memory:/ {gsub("\r",""); print $2}'; }

# All the counters of one step. Processes run for the whole repeat, so "before" is always read, never zero.
#   consumed  = ep_consumer_messages_consumed_total: every record the sinks read, BEFORE dedup. It stands for what a
#               stream processor in front of the sink (Stage 4) would count.
COUNTERS="idem_new idem_replayed idem_in_progress idem_fail_open acked consumed inserted attempted dup_reprocessed dup_redelivered dup_unknown conflicts"
declare -A B=() A=()
snap() {   # snap <array name>
  local -n S="$1"
  S[idem_new]=$(api_sum ep_idem_requests_total 'result="new"')
  S[idem_replayed]=$(api_sum ep_idem_requests_total 'result="replayed"')
  S[idem_in_progress]=$(api_sum ep_idem_requests_total 'result="in_progress"')
  S[idem_fail_open]=$(api_sum ep_idem_requests_total 'result="fail_open"')
  S[acked]=$(api_sum ep_kafka_messages_acked_total)
  S[consumed]=$(sinks_sum ep_consumer_messages_consumed_total)
  S[inserted]=$(sinks_sum ep_sink_rows_inserted_total)
  S[attempted]=$(sinks_sum ep_sink_rows_attempted_total)
  S[dup_reprocessed]=$(sinks_sum ep_sink_duplicates_total 'cause="reprocessed"')
  S[dup_redelivered]=$(sinks_sum ep_sink_duplicates_total 'cause="redelivered"')
  S[dup_unknown]=$(sinks_sum ep_sink_duplicates_total 'cause="unknown"')
  S[conflicts]=$(sinks_sum ep_sink_conflicting_duplicates_total)
}
d() { echo $(( ${A[$1]} - ${B[$1]} )); }   # delta of one counter in this step

rows_now() { pgq "SELECT count(*) FROM events WHERE tenant_id='$TENANT' AND $(RANGE "$rid")" | tr -d ' \r'; }

run_k6() {   # run_k6 <testid> <step>   (extra env names are forwarded to k6 by runner.sh)
  ( cd "$RUNNER_DIR" && env RESULTS_ROOT="$HERE/results" RESULTS_NAME="$RESULTS_NAME" LABEL="$1" SCRIPT="stage-3/C4/script.js" \
      RUN_ID="$rid" BASE_MS="$BASE_MS" STEP="$2" N_EVENTS="$N_EVENTS" RATE="$RATE" DURATION="$DURATION" PHASE=measured \
      API_KEY="$API_KEY" BASE_URL="$BASE_URL" ROUTE="/healthz" ./runner.sh )
}

# Sleep until IDEM_TTL_S + EXPIRY_MARGIN_S after the start of the pass that started at $1. A pass started then sends each
# event EXPIRY_MARGIN_S after that event's key expired (both passes send event i at offset i/RATE). Prints the seconds slept.
wait_until_expired() {
  local target=$(( $1 + IDEM_TTL_S_RUN + EXPIRY_MARGIN_S )) now
  now=$(date +%s)
  if [ "$now" -lt "$target" ]; then
    echo "  waiting $(( target - now ))s until the keys of the first pass have expired ($(date -d "@$target" +%T))" >&2
    sleep $(( target - now ))
  fi
  echo $(( target > now ? target - now : 0 ))
}
# An in-window replay of keys written by the pass that started at $1 is valid only if it starts at least
# EXPIRY_MARGIN_S before they expire. Returns 1 (and the step is marked WINDOW_MISSED) if it is too late.
window_check() { [ $(( $(date +%s) - $1 )) -lt $(( IDEM_TTL_S_RUN - EXPIRY_MARGIN_S )) ]; }

# ---- 5. One step ---------------------------------------------------------------
T_FIRST=""; T_REARM_BASE=""
one_step() {   # one_step <step no> <step>
  local no="$1" step="$2" t0 t1 status=ok drain=NA sent=NA kafka0 kafka1 bytes0 bytes1 rows keys mem waited=0 j=""
  testid="c4-r${rep}-s${no}-${step}"
  echo; echo "== repeat $rep step $no: $step ($testid, RUN_ID $rid) =="
  CAP_FILE="$CAP/$testid.txt"; : >"$CAP_FILE"

  snap B; kafka0=$(end_offsets); bytes0=$(topic_bytes)
  case "$step" in
    wait-expiry)
      t0=$(date +%s)
      echo "=== wait-expiry start $(date -Is): run keys $(run_keys), redis used_memory $(redis_mem)" >>"$CAP_FILE"
      waited=$(wait_until_expired "$T_FIRST")
      drain=0
      ;;
    *)
      if [ "$step" = replay-expired ]; then
        waited=$(wait_until_expired "$T_FIRST")     # 0 if wait-expiry already ran; makes STEPS without it still correct
        snap B; kafka0=$(end_offsets); bytes0=$(topic_bytes)
      fi
      t0=$(date +%s)
      case "$step" in
        replay-in-window) window_check "$T_FIRST" || { status=WINDOW_MISSED; echo "!! started too late: the keys of the first pass may have expired"; } ;;
        replay-rearmed)   window_check "${T_REARM_BASE:-$T_FIRST}" || { status=WINDOW_MISSED; echo "!! started too late: the keys may have expired"; } ;;
      esac
      [ "$step" = first ] && T_FIRST=$t0
      [ "$step" = replay-expired ] && T_REARM_BASE=$t0   # the keys a rearmed pass hits were written by this pass
      run_k6 "$testid" "$step" || { [ "$status" = ok ] && status=FAILED; echo "!! $testid: k6 failed (dropped iterations or a threshold?) - check its manifest.md"; }
      drain=$(drain_topic) || { status=DRAIN_TIMEOUT; echo "!! lag did not reach 0 in ${DRAIN_TIMEOUT_S}s"; }
      ;;
  esac
  t1=$(date +%s)
  snap A; kafka1=$(end_offsets); bytes1=$(topic_bytes); rows=$(rows_now); keys=$(run_keys); mem=$(redis_mem)
  echo "=== after $step $(date -Is): run keys $keys, redis dbsize $(redis dbsize | tr -d '\r'), used_memory $mem, expired_keys $(redis info stats | awk -F: '/^expired_keys:/ {gsub("\r",""); print $2}')" >>"$CAP_FILE"
  if [ "$step" != wait-expiry ]; then
    j=$(find "$OUT" -name "${testid}_*-lap.json" 2>/dev/null | sort | tail -1)
    [ -n "$j" ] && sent=$(jq -r '.metrics.c4_sent.count // .metrics.c4_sent.values.count // "NA"' "$j")
  fi
  record "$step" "$t0" "$t1" "$status"
  printf '%s' "$testid	$rep	$step	$t0	$t1	$status	$sent	$rows	$keys	$mem	$(d idem_new)	$(d idem_replayed)	$(d idem_in_progress)	$(d idem_fail_open)	$(d acked)	$((kafka1-kafka0))	$((bytes1-bytes0))	$(d consumed)	$(d inserted)	$(d attempted)	$(d dup_reprocessed)	$(d dup_redelivered)	$(d dup_unknown)	$(d conflicts)	$drain	$waited" >>"$STEPS_TSV"
  printf '\n' >>"$STEPS_TSV"
  echo "  rows=$rows  run keys=$keys  idem new/replayed=$(d idem_new)/$(d idem_replayed)  kafka +$((kafka1-kafka0)) records +$((bytes1-bytes0)) B  consumed +$(d consumed)  inserted +$(d inserted)  dup redelivered=$(d dup_redelivered)  conflicts=$(d conflicts)  drain ${drain}s  [$status]"

  # One row in summary.tsv per k6 pass (shared analyze.py). Every row uses the same flags and extras.
  if [ "$step" != wait-expiry ] && [ -n "$j" ]; then
    python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase measured --rate "$RATE" --var "step=$step" \
      --extra "repeat=$rep" --extra "sent=$sent" --extra "rows=$rows" --extra "idem_new=$(d idem_new)" --extra "idem_replayed=$(d idem_replayed)" \
      --extra "kafka_added=$((kafka1-kafka0))" --extra "kafka_bytes=$((bytes1-bytes0))" --extra "consumed=$(d consumed)" \
      --extra "dup_redelivered=$(d dup_redelivered)" --extra "drain_s=$drain" --ok-code 202 --fail-code 503 --out "$SUMMARY" \
      || echo "WARN: analyze.py failed for $testid" >&2
  fi
  [ "$step" = wait-expiry ] || sleep "$GAP_S"
}

# ---- 6. Main ------------------------------------------------------------------
preflight
mkdir -p "$CAP"
{
  echo "experiment: C4   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo n/a) $(git -C "$REPO" status --porcelain 2>/dev/null | wc -l) dirty files"
  echo "kernel: $(uname -r)   node: $(node -v 2>/dev/null)   k6: $(k6 version 2>/dev/null | head -1)"
  echo "settings: N_EVENTS=$N_EVENTS RATE=$RATE DURATION=$DURATION IDEM_TTL_S=$IDEM_TTL_S_RUN EXPIRY_MARGIN_S=$EXPIRY_MARGIN_S REPEATS=$REPEATS BATCH=$BATCH PARTITIONS=$PARTITIONS STEPS=[$STEPS]"
  echo "pinning: api $SERVER_CPUS | sinks ${SINK_CPU_LIST[*]} | brokers $KAFKA_CPUS | k6 $K6_CPUS | monitoring/pg/redis $MON_CPUS"
  echo "api env: $API_ENV"
  echo "sink env: $SINK_ENV"
  echo "redis: $(redis info server | grep '^redis_version:' | tr -d '\r')  hz $(redis config get hz | tail -1 | tr -d '\r')  maxmemory-policy $(redis config get maxmemory-policy | tail -1 | tr -d '\r')   postgres: $(pgq 'show server_version' | tr -d ' ')"
  echo "invocation: $INVOCATION (RUN_ID = c4 + repeat + this)"
} >"$OUT/env.txt"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
[ -f "$STEPS_TSV" ] || printf 'testid\trepeat\tstep\tstart_epoch\tend_epoch\tstatus\tsent\trows\trun_keys\tredis_used_bytes\tidem_new\tidem_replayed\tidem_in_progress\tidem_fail_open\tacked\tkafka_added\tkafka_bytes\tconsumed\tinserted\tattempted\tdup_reprocessed\tdup_redelivered\tdup_unknown\tconflicts\tdrain_s\twaited_s\n' >"$STEPS_TSV"

for c in $KAFKA_CONTAINERS; do pin_container "$c" "$KAFKA_CPUS"; done
for c in $MON_CONTAINERS; do pin_container "$c" "$MON_CPUS"; done

for rep in $(seq 1 "$REPEATS"); do
  rid=$(run_id "$rep"); TOPIC="c4-events-r$rep"; GROUP="c4-r$rep-$(date +%s)"; T_FIRST=""; T_REARM_BASE=""
  BASE_MS=$(( $(date +%s) * 1000 ))         # occurred_at of event 0; fixed for all passes of this repeat
  echo; echo "######## repeat $rep: topic $TOPIC, group $GROUP, RUN_ID $rid ########"
  stop_sinks; stop_server
  for c in $KAFKA_CONTAINERS; do for _ in $(seq 1 60); do [ "$(docker inspect -f '{{.State.Health.Status}}' "$c")" = healthy ] && break; sleep 1; done; done
  recreate_topic "$TOPIC"
  echo "=== repeat $rep start $(date -Is): redis dbsize $(redis dbsize | tr -d '\r') used_memory $(redis_mem)" >>"$CAP/redis.txt"
  start_server
  start_sinks
  no=0
  for s in $STEPS; do no=$((no+1)); one_step "$no" "$s"; done
  echo "=== repeat $rep end $(date -Is): redis dbsize $(redis dbsize | tr -d '\r') used_memory $(redis_mem)" >>"$CAP/redis.txt"
  stop_sinks; stop_server
  kt --delete --topic "$TOPIC" >/dev/null 2>&1 || true
done

echo; echo "== steps ($STEPS_TSV) =="; column -t -s $'\t' "$STEPS_TSV" 2>/dev/null || cat "$STEPS_TSV"
echo; echo "== k6 passes ($SUMMARY) =="; python3 "$ANALYZE" table "$SUMMARY" 2>/dev/null || echo "(no summary rows)"
echo; echo "Done. Zoom Grafana to the times in $RUNS_TSV (epoch seconds)."
