#!/usr/bin/env bash
# C2: Out-of-order and late events
# ONE command runs everything:
#     ./run.sh            3 repeats x 3 variants, about 8 min per repeat, about 25 min in total
#
# Every variant sends THE SAME dataset D (N_EVENTS events, 10 % of them "late" by 1 min, 1 h or 24 h in occurred_at,
# see script.js). Only the arrival changes:
#   ordered   D sorted by occurred_at, oldest first: arrival order == event-time order (the control)
#   shuffled  D in a random order (seed = repeat number), late and on-time events mixed
#   held      the on-time 90 % shuffled first; then a REAL wait of HOLD_S (60 s) after the sink has stored them;
#             then the late 10 % (shuffled). So the late events physically arrive after newer data is already stored
# The order of the variants is rotated per repeat (r1: ordered shuffled held, r2: shuffled held ordered, ...), so a
# slow drift of the machine does not always hit the same variant.
#
# After every variant: wait until the group's lag is 0, then
#   - sql/verdict.sql   compares the stored rows with the expected dataset (row by row) and runs 3 naive queries
#                        that depend on arrival order (received_at). One line in verdict.tsv
#   - sql/lateness.sql  received_at - occurred_at and stored_at - received_at per late class. Lines in lateness.tsv
#   - the API and sink counters of the variant (deltas), also in verdict.tsv
# Every k6 pass also gets one line in summary.tsv (shared analyze.py).
#
# Usage:  DRY_RUN=1 ./run.sh                                                   print the plan, run nothing
#         N_EVENTS=5000 RATE=500 REPEATS=1 RESULTS_NAME=c2-trial ./run.sh      small trial (never quote its numbers)
#
# Env knobs: N_EVENTS, RATE, WINDOW_MS, KEYS, VARIANTS, REPEATS, HOLD_S, BATCH, RESULTS_NAME, PARTITIONS,
#            DRAIN_TIMEOUT_S, GAP_S, DRY_RUN (see README).
set -euo pipefail

# ---- 1. Settings (override from the environment) ------------------------------
N_EVENTS="${N_EVENTS:-100000}"                  # size of the dataset D; every variant stores exactly these
RATE="${RATE:-1000}"                            # req/s of every pass
WINDOW_MS="${WINDOW_MS:-$(( N_EVENTS * 1000 / RATE ))}"   # event-time span of the on-time events (= one pass)
KEYS="${KEYS:-997}"                             # distinct keys in the payload (a prime, see script.js)
VARIANTS="${VARIANTS:-ordered shuffled held}"
REPEATS="${REPEATS:-3}"
HOLD_S="${HOLD_S:-60}"                          # real wait before the late events of "held" (the "1 minute" delay)
RESULTS_NAME="${RESULTS_NAME:-c2-out-of-order}"
PARTITIONS="${PARTITIONS:-6}"
BATCH="${BATCH:-500}"                           # rows per chunk in the sink (CONSUMER_MAX_BATCH_SIZE and SINK_MAX_ROWS)
GAP_S="${GAP_S:-10}"                            # quiet seconds between variants, so they are separate in Grafana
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
# Pinning (same as C1, K8, K9): api 0,6 | consumer-sinks 1 and 7 (the 3rd one shares cpu 1) | brokers 2,8,3,9 |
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
TENANT="c2-t1"; API_KEY="c2key"

# The API settings, the same in every variant. Same producer settings as Stage 2 and C1 (acks=all, idempotent producer),
# key = event_id so the events of D spread over all 6 partitions (and the partitions add some reordering of their own).
# The skew bounds are written out (they are the defaults): 24 h late is far inside 365 days, so nothing should get a 422.
API_ENV="KAFKA_ACKS=-1 KAFKA_IDEMPOTENT=true KAFKA_COMPRESSION=none KAFKA_LINGER_MS=0 BATCH_MAX_MESSAGES=500 BATCH_MAX_WAIT_MS=5 BATCH_MAX_BYTES=900000 BATCH_MAX_IN_FLIGHT=1 KAFKA_KEY_MODE=event IDEM_ENABLED=true IDEM_TTL_S=3600 OCCURRED_AT_MAX_FUTURE_S=300 OCCURRED_AT_MAX_PAST_DAYS=365"
# The consumer-sink settings: the real sink (SINK_DEDUP=true, INSERT ... ON CONFLICT (tenant_id, event_id) DO NOTHING).
SINK_ENV="CONSUMER_FROM_BEGINNING=true CONSUMER_PARTITIONS_CONCURRENTLY=2 CONSUMER_MAX_BATCH_SIZE=$BATCH SINK_MAX_ROWS=$BATCH PG_POOL_MAX=6 LAG_POLL_MS=1000 LOG_ENABLED=true CONSUMER_SESSION_TIMEOUT_MS=$SESSION_TIMEOUT_MS CONSUMER_HEARTBEAT_INTERVAL_MS=$HEARTBEAT_MS CONSUMER_REBALANCE_TIMEOUT_MS=$REBALANCE_TIMEOUT_MS SINK_DEDUP=true"
# Anything of my shell that could change a run is removed (node --env-file .env does not override variables that are already set).
for k in KAFKA_ACKS KAFKA_IDEMPOTENT KAFKA_COMPRESSION KAFKA_LINGER_MS BATCH_MAX_MESSAGES BATCH_MAX_WAIT_MS BATCH_MAX_BYTES BATCH_MAX_IN_FLIGHT BATCH_MAX_QUEUE KAFKA_TOPIC KAFKA_KEY_MODE API_KEYS \
         IDEM_ENABLED IDEM_TTL_S IDEM_INFLIGHT_TTL_S IDEM_FAILURE_POLICY IDEM_KEY_PREFIX OCCURRED_AT_MAX_FUTURE_S OCCURRED_AT_MAX_PAST_DAYS \
         CONSUMER_TOPIC CONSUMER_GROUP_ID CONSUMER_FROM_BEGINNING CONSUMER_ASSIGNOR CONSUMER_PARTITIONS_CONCURRENTLY CONSUMER_MAX_BATCH_SIZE \
         CONSUMER_SESSION_TIMEOUT_MS CONSUMER_HEARTBEAT_INTERVAL_MS CONSUMER_REBALANCE_TIMEOUT_MS SINK_MAX_ROWS SINK_PROCESSING_DELAY_MS \
         SINK_PROCESSING_DELAY_CHUNKS SINK_PROCESSING_DELAY_SKIP_CHUNKS SINK_DEDUP SINK_NODEDUP_TABLE \
         CRASH_AT CRASH_AFTER_BATCHES DEBUG_FAULTS FAULTS PG_POOL_MAX LAG_POLL_MS METRICS_PORT KAFKA_CLIENT_ID KAFKA_HEALTH_MIN_ISR; do unset "$k" || true; done

for v in $VARIANTS; do case "$v" in ordered|shuffled|held) ;; *) echo "ERROR: unknown variant '$v'" >&2; exit 1;; esac; done
[ "$(( N_EVENTS % 10 ))" = 0 ] || { echo "ERROR: N_EVENTS must be a multiple of 10 (10 % of D is late)" >&2; exit 1; }
[ "$(( WINDOW_MS ))" -gt 0 ] || { echo "ERROR: WINDOW_MS must be > 0" >&2; exit 1; }

# Sizes of the two subsets of D: late = the i with i % 10 == 0.
N_LATE=$(( N_EVENTS / 10 )); N_ONTIME=$(( N_EVENTS - N_LATE ))
dur_s() { echo $(( ($1 + RATE - 1) / RATE + 2 )); }   # a pass of M events: 2 s more than needed, extra slots send nothing

# RUN_ID of one variant of one repeat: 8 hex chars = c2 + repeat (1 hex) + variant (1 hex) + 4 hex of this invocation's
# start time. It is the first block of every event_id, so variants and repeats never share keys or rows.
INVOCATION="$(printf '%04x' $(( $(date +%s) & 0xffff )))"
vnum() { case "$1" in ordered) echo 1;; shuffled) echo 2;; held) echo 3;; esac; }
run_id() { printf 'c2%01x%01x%s' "$1" "$(vnum "$2")" "$INVOCATION"; }
# Variant order of repeat r: the list rotated by r-1.
rotated() { local r="$1" arr=($VARIANTS) n k out=""; n=${#arr[@]}; for k in $(seq 0 $((n-1))); do out+="${arr[$(( (k + r - 1) % n ))]} "; done; echo "${out% }"; }

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"      # loadtests/k6/stage-3/C2
STAGE_DIR="$(dirname "$HERE")"
RUNNER_DIR="$(dirname "$STAGE_DIR")"
ANALYZE="$RUNNER_DIR/analyze.py"
REPO="$(cd "$RUNNER_DIR/../.." && pwd)"
API_DIR="$REPO/services/ingest-api"
SINK_DIR="$REPO/services/consumer-sink"
OUT="$HERE/results/$RESULTS_NAME"
CAP="$OUT/captures"; RUNS_TSV="$OUT/runs.tsv"; SUMMARY="$OUT/summary.tsv"; VERDICT_TSV="$OUT/verdict.tsv"; LATE_TSV="$OUT/lateness.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }

# ---- 3. Plan / dry run ---------------------------------------------------------
per_variant() {   # rough seconds: pass + ~10 s drain + ~2 s SQL + GAP
  case "$1" in
    held) echo $(( $(dur_s "$N_ONTIME") + 10 + HOLD_S + $(dur_s "$N_LATE") + 10 + 2 + GAP_S ));;
    *)    echo $(( $(dur_s "$N_EVENTS") + 10 + 2 + GAP_S ));;
  esac
}
per_rep=30; for v in $VARIANTS; do per_rep=$(( per_rep + $(per_variant "$v") )); done
echo "== C2: $REPEATS repeats x [$VARIANTS], dataset of $N_EVENTS events ($N_LATE late: 1 min / 1 h / 24 h), $RATE req/s =="
echo "== expected total time: about $(( REPEATS*per_rep/60 )) min; results in $OUT =="
if [ "$DRY_RUN" = 1 ]; then
  echo "  API:   KAFKA_BROKERS=$K_BROKERS KAFKA_TOPIC=c2-events-r<n> API_KEYS=$API_KEY:$TENANT $API_ENV"
  echo "         taskset -c $SERVER_CPUS node --env-file=.env dist/main.js   (in services/ingest-api)"
  echo "  sinks: $N_SINKS x consumer-sink on cpus ${SINK_CPU_LIST[*]}, ports $((BASE_PORT+1))..$((BASE_PORT+N_SINKS)), group c2-r<n>-<epoch>, $SINK_ENV"
  echo "  k6:    pinned to $K6_CPUS, via loadtests/k6/runner.sh (SCRIPT=stage-3/C2/script.js), WINDOW_MS=$WINDOW_MS KEYS=$KEYS"
  echo "  pinning: brokers -> $KAFKA_CPUS, monitoring/Postgres/Redis -> $MON_CPUS (docker update, restored at exit)"
  for rep in $(seq 1 "$REPEATS"); do
    for v in $(rotated "$rep"); do
      case "$v" in
        held) echo "  repeat $rep $v: RUN_ID $(run_id "$rep" "$v")  pass a: $N_ONTIME on-time shuffled (seed $rep, $(dur_s "$N_ONTIME") s), wait lag 0, sleep ${HOLD_S}s, pass b: $N_LATE late shuffled ($(dur_s "$N_LATE") s)";;
        *)    echo "  repeat $rep $v: RUN_ID $(run_id "$rep" "$v")  one pass of $N_EVENTS events, $([ "$v" = ordered ] && echo "sorted by occurred_at" || echo "shuffled (seed $rep)") ($(dur_s "$N_EVENTS") s)";;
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
# Run one of the sql/ files with psql variables. -X: ignore ~/.psqlrc; -tA -F tab: bare tab-separated rows;
# -f -: the file comes on stdin (docker exec -i), because the file is on the host, not in the container.
pgfile() { local f="$1"; shift; docker exec -i "$PG_CONTAINER" psql -U "$PG_USER" -d "$PG_DB" -X -q -tA -F $'\t' -v ON_ERROR_STOP=1 "$@" -f - <"$HERE/sql/$f"; }
redis() { docker exec "$REDIS_CONTAINER" redis-cli "$@"; }
LO() { echo "$1-0000-0000-0000-000000000000"; }
HI() { echo "$1-ffff-ffff-ffff-ffffffffffff"; }
alive() { [ -r "/proc/$1/stat" ] && ! awk '{exit ($3=="Z")?0:1}' "/proc/$1/stat"; }   # a killed child waiting to be reaped is not alive

# Sum of one metric on one /metrics page: name must match exactly (labels ignored), and the line must contain the label
# filter if one is given, e.g.  msum 8000 ep_event_rejected_total 'reason="too_old"'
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
  [ -f "$HERE/sql/verdict.sql" ] && [ -f "$HERE/sql/lateness.sql" ] || die "sql/verdict.sql or sql/lateness.sql missing"
  curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null \
    || die "Prometheus not ready at $PROM_URL (start the stack: docker compose -f infra/compose/docker-compose.yml -f infra/compose/docker-compose.kafka.yml up -d)"
  detect_containers
  for c in $KAFKA_CONTAINERS; do [ "$(docker inspect -f '{{.State.Health.Status}}' "$c")" = healthy ] || die "$c is not healthy"; done
  kt --list >/dev/null || die "kafka-topics.sh inside a broker failed"
  docker exec "$(live_broker)" test -x /opt/kafka/bin/kafka-get-offsets.sh || die "kafka-get-offsets.sh not found inside a broker (needed for records added per variant)"
  pgq "select 1" >/dev/null || die "cannot run psql in container $PG_CONTAINER"
  pgq "select 1 from information_schema.columns where table_name='events' and column_name='stored_at'" | grep -q 1 \
    || die "events.stored_at missing: run the migrations (pnpm --filter @eventpulse/consumer-sink migrate:up)"
  pgq "select 1 from information_schema.tables where table_name='sink_offsets'" | grep -q 1 || die "table sink_offsets missing: run the migrations"
  [ "$(redis ping 2>/dev/null | tr -d '\r')" = PONG ] || die "redis-cli ping in $REDIS_CONTAINER failed (the API's idempotency store)"
  local p
  for p in "$BASE_PORT" $(seq $((BASE_PORT+1)) $((BASE_PORT+N_SINKS))); do
    ss -ltn "sport = :$p" | grep -q LISTEN && die "something already listens on :$p (an old ingest-api or consumer-sink?). Stop it first"
  done
  [ -f "$SINK_DIR/dist/main.js" ] || die "$SINK_DIR/dist/main.js missing: run 'pnpm --filter @eventpulse/consumer-sink build'"
  grep -rq "ep_sink_lateness_seconds" "$SINK_DIR/dist" || die "consumer-sink dist has no ep_sink_lateness_seconds (S3-F8): rebuild it"
  [ -f "$SINK_DIR/.env" ] || die "$SINK_DIR/.env missing"
  [ -f "$API_DIR/dist/main.js" ] || die "$API_DIR/dist/main.js missing: run 'pnpm --filter @eventpulse/ingest-api build'"
  grep -rq "ep_event_lateness_seconds" "$API_DIR/dist" || die "ingest-api dist has no ep_event_lateness_seconds (S3-F8): rebuild it"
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

# --- ingest-api ------------------------------------------------------------------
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
      METRICS_PORT="$((BASE_PORT+n))" KAFKA_CLIENT_ID="c2-sink-$n" $SINK_ENV \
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

record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }

# Lag of the group and log-end offsets of the topic. Columns of kafka-consumer-groups --describe:
# GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG ...
group_lag() { kg --describe --group "$GROUP" 2>/dev/null | awk -v t="$TOPIC" '$2==t && $6 ~ /^[0-9]+$/ {l+=$6; p++} END{print l+0, p+0}'; }
end_offsets() {   # total records in the topic (sum of the log-end offsets of all partitions)
  docker exec "$(live_broker)" /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server "$BOOTSTRAP_INT" --topic "$TOPIC" --time -1 2>/dev/null \
    | awk -F: '{s+=$3} END{printf "%d", s+0}'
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

# The counters of one variant (the API and the sinks run for the whole repeat, so a variant is a before/after delta).
declare -A B=() A=()
snap() {   # snap <array name>
  local -n S="$1"
  S[idem_new]=$(api_sum ep_idem_requests_total 'result="new"')
  S[acked]=$(api_sum ep_kafka_messages_acked_total)
  S[rejected]=$(api_sum ep_event_rejected_total)
  S[ahead]=$(api_sum ep_event_ahead_total)
  S[inserted]=$(sinks_sum ep_sink_rows_inserted_total)
  S[dups]=$(sinks_sum ep_sink_duplicates_total)
  S[conflicts]=$(sinks_sum ep_sink_conflicting_duplicates_total)
}
d() { echo $(( ${A[$1]} - ${B[$1]} )); }   # delta of one counter in this variant

run_k6() {   # run_k6 <testid> <order> <subset>   (extra env names are forwarded to k6 by runner.sh)
  local m; case "$3" in all) m=$N_EVENTS;; ontime) m=$N_ONTIME;; late) m=$N_LATE;; esac
  ( cd "$RUNNER_DIR" && env RESULTS_ROOT="$HERE/results" RESULTS_NAME="$RESULTS_NAME" LABEL="$1" SCRIPT="stage-3/C2/script.js" \
      RUN_ID="$rid" BASE_MS="$BASE_MS" VARIANT="$variant" ORDER="$2" SUBSET="$3" SEED="$rep" N_EVENTS="$N_EVENTS" \
      WINDOW_MS="$WINDOW_MS" KEYS="$KEYS" RATE="$RATE" DURATION="$(dur_s "$m")s" PHASE=measured \
      API_KEY="$API_KEY" BASE_URL="$BASE_URL" ROUTE="/healthz" ./runner.sh )
}

# One k6 pass + its row in summary.tsv. Sets PASS_SENT (events k6 really sent) and adds to STATUS on failure.
one_pass() {   # one_pass <testid> <order> <subset>
  local tid="$1" t0 t1 st=ok j sent=NA
  t0=$(date +%s)
  run_k6 "$tid" "$2" "$3" || { st=FAILED; STATUS=FAILED; echo "!! $tid: k6 failed (dropped iterations or a threshold?) - check its manifest.md"; }
  t1=$(date +%s)
  record "$tid" "$variant" "$t0" "$t1" "$st"
  j=$(find "$OUT" -name "${tid}_*-lap.json" 2>/dev/null | sort | tail -1)
  [ -n "$j" ] && sent=$(jq -r '.metrics.c2_sent.count // .metrics.c2_sent.values.count // "NA"' "$j")
  PASS_SENT=$sent
  if [ -n "$j" ]; then
    python3 "$ANALYZE" row --json "$j" --testid "$tid" --phase measured --rate "$RATE" --var "variant=$variant" \
      --extra "subset=$3" --extra "repeat=$rep" --extra "sent=$sent" \
      --ok-code 202 --fail-code 503 --out "$SUMMARY" || echo "WARN: analyze.py failed for $tid" >&2
  fi
}

# ---- 5. One variant ------------------------------------------------------------
one_variant() {   # one_variant <variant>
  variant="$1"; rid=$(run_id "$rep" "$variant")
  local testid="c2-r${rep}-${variant}" t0 t1 drain="NA" sent_total=0 kafka0 kafka1 v line
  STATUS=ok
  BASE_MS=$(( $(date +%s) * 1000 ))          # "now" for the dataset of this variant; both passes of held use it
  echo; echo "== repeat $rep variant $variant ($testid, RUN_ID $rid, BASE_MS $BASE_MS) =="
  snap B; kafka0=$(end_offsets); t0=$(date +%s)

  if [ "$variant" = held ]; then
    one_pass "$testid-a" shuffled ontime; sent_total=$(( sent_total + ${PASS_SENT/NA/0} ))
    drain=$(drain_topic) || { STATUS=DRAIN_TIMEOUT; echo "!! lag did not reach 0 in ${DRAIN_TIMEOUT_S}s"; }
    echo "  on-time events stored (lag 0 after ${drain}s); holding the late events back for ${HOLD_S}s"
    sleep "$HOLD_S"
    one_pass "$testid-b" shuffled late; sent_total=$(( sent_total + ${PASS_SENT/NA/0} ))
  else
    local order=shuffled; [ "$variant" = ordered ] && order=ordered
    one_pass "$testid" "$order" all; sent_total=${PASS_SENT/NA/0}
  fi
  drain=$(drain_topic) || { STATUS=DRAIN_TIMEOUT; echo "!! lag did not reach 0 in ${DRAIN_TIMEOUT_S}s"; }
  t1=$(date +%s)
  snap A; kafka1=$(end_offsets)

  # The verdict of this variant: stored vs expected, and the naive arrival-order queries (see sql/verdict.sql).
  v=$(pgfile verdict.sql -v tenant="$TENANT" -v lo="$(LO "$rid")" -v hi="$(HI "$rid")" -v base="$BASE_MS" \
        -v w="$WINDOW_MS" -v n="$N_EVENTS" -v keys="$KEYS") || { v=""; STATUS=SQL_FAILED; echo "!! verdict.sql failed"; }
  [ -n "$v" ] || v=$(printf 'NA\t%.0s' $(seq 1 13))NA
  pgfile lateness.sql -v tenant="$TENANT" -v lo="$(LO "$rid")" -v hi="$(HI "$rid")" \
    | while IFS= read -r line; do printf '%s\t%s\t%s\t%s\n' "$testid" "$rep" "$variant" "$line"; done >>"$LATE_TSV" \
    || echo "WARN: lateness.sql failed for $testid" >&2

  # A record of the whole variant in runs.tsv too (for held it spans both passes and the hold).
  record "$testid" "$variant-all" "$t0" "$t1" "$STATUS"
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$testid" "$rep" "$variant" "$t0" "$t1" "$STATUS" "$sent_total" \
    "$v" "$(d idem_new)" "$(d acked)" "$((kafka1-kafka0))" "$(d inserted)" "$(d dups)" "$(d conflicts)" "$(d rejected)" "$(d ahead)" "$drain" >>"$VERDICT_TSV"
  echo "  verdict (rows missing extra bad_occ bad_payload equal fp misbucketed wm0 wm1s wm1m wm1h keys_wrong keys):"
  echo "    $(tr '\t' ' ' <<<"$v")"
  echo "  sent=$sent_total  acked +$(d acked)  kafka +$((kafka1-kafka0))  inserted +$(d inserted)  dups=$(d dups)  conflicts=$(d conflicts)  rejected=$(d rejected)  ahead=$(d ahead)  [$STATUS]"
  echo "=== $testid $(date -Is): redis dbsize $(redis dbsize | tr -d '\r')" >>"$CAP/redis.txt"
  sleep "$GAP_S"
}

# ---- 6. Main ------------------------------------------------------------------
preflight
mkdir -p "$CAP"
{
  echo "experiment: C2   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo n/a) $(git -C "$REPO" status --porcelain 2>/dev/null | wc -l) dirty files"
  echo "kernel: $(uname -r)   node: $(node -v 2>/dev/null)   k6: $(k6 version 2>/dev/null | head -1)"
  echo "settings: N_EVENTS=$N_EVENTS (late $N_LATE) RATE=$RATE WINDOW_MS=$WINDOW_MS KEYS=$KEYS HOLD_S=$HOLD_S REPEATS=$REPEATS BATCH=$BATCH PARTITIONS=$PARTITIONS VARIANTS=[$VARIANTS]"
  echo "pinning: api $SERVER_CPUS | sinks ${SINK_CPU_LIST[*]} | brokers $KAFKA_CPUS | k6 $K6_CPUS | monitoring/pg/redis $MON_CPUS"
  echo "api env: $API_ENV"
  echo "sink env: $SINK_ENV"
  echo "postgres: $(pgq 'show server_version' | tr -d ' ')   timezone: $(pgq 'show timezone' | tr -d ' ')"
  echo "invocation: $INVOCATION (RUN_ID = c2 + repeat + variant(1 ordered, 2 shuffled, 3 held) + this)"
} >"$OUT/env.txt"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
[ -f "$VERDICT_TSV" ] || printf 'testid\trepeat\tvariant\tstart_epoch\tend_epoch\tstatus\tsent\trows\tmissing\textra\tbad_occurred_at\tbad_payload\tequal\tfp\tmisbucketed\twm_drop_0s\twm_drop_1s\twm_drop_1m\twm_drop_1h\tkeys_wrong\tkeys_total\tidem_new\tacked\tkafka_added\tinserted\tdups\tconflicts\trejected\tahead\tdrain_s\n' >"$VERDICT_TSV"
[ -f "$LATE_TSV" ] || printf 'testid\trepeat\tvariant\tclass\tn\tlate_p50_s\tlate_p99_s\tlate_max_s\tpipe_p50_s\tpipe_p99_s\n' >"$LATE_TSV"

for c in $KAFKA_CONTAINERS; do pin_container "$c" "$KAFKA_CPUS"; done
for c in $MON_CONTAINERS; do pin_container "$c" "$MON_CPUS"; done

for rep in $(seq 1 "$REPEATS"); do
  TOPIC="c2-events-r$rep"; GROUP="c2-r$rep-$(date +%s)"
  echo; echo "######## repeat $rep: topic $TOPIC, group $GROUP, variants: $(rotated "$rep") ########"
  stop_sinks; stop_server
  for c in $KAFKA_CONTAINERS; do for _ in $(seq 1 60); do [ "$(docker inspect -f '{{.State.Health.Status}}' "$c")" = healthy ] && break; sleep 1; done; done
  recreate_topic "$TOPIC"
  start_server
  start_sinks
  for v in $(rotated "$rep"); do one_variant "$v"; done
  stop_sinks; stop_server
  kt --delete --topic "$TOPIC" >/dev/null 2>&1 || true
done

echo; echo "== verdict ($VERDICT_TSV) =="; column -t -s $'\t' "$VERDICT_TSV" 2>/dev/null || cat "$VERDICT_TSV"
# The headline check: every variant of every repeat must have the same fingerprint (= the same stored dataset).
echo; echo "== distinct fingerprints over all variants and repeats (1 = storage is order-insensitive): $(awk -F'\t' 'NR>1 {print $14}' "$VERDICT_TSV" | sort -u | wc -l)"
echo; echo "== lateness per class ($LATE_TSV) =="; column -t -s $'\t' "$LATE_TSV" 2>/dev/null || cat "$LATE_TSV"
echo; echo "== k6 passes ($SUMMARY) =="; python3 "$ANALYZE" table "$SUMMARY" 2>/dev/null || echo "(no summary rows)"
echo; echo "Done. Zoom Grafana to the times in $RUNS_TSV (epoch seconds)."
