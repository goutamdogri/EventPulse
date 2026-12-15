#!/usr/bin/env bash
# C13: Client clock skew
# ONE command runs everything:
#     ./run.sh            3 repeats x 2 variants, about 4 min per repeat, about 12 min in total
#
# Every variant sends THE SAME dataset (N_EVENTS events, see script.js): 88 % on time, and 12 skew classes of N/100
# events each whose occurred_at comes from a broken client clock (1970, 2000, 2 years / 366 / 364 / 1 day in the past,
# 30 s / 290 s / 310 s / 1 day / 1 year in the future, and the year 2099). Only the API's skew bounds change:
#   bounded    OCCURRED_AT_MAX_FUTURE_S=300  OCCURRED_AT_MAX_PAST_DAYS=365   (the defaults: the C13 policy)
#   unbounded  OCCURRED_AT_MAX_FUTURE_S=4000000000 (126 years)  OCCURRED_AT_MAX_PAST_DAYS=100000 (273 years):
#              large enough that no class of the dataset is rejected, i.e. "no policy"
# The API is restarted for every variant (the bounds are read at start). The 3 consumer-sinks run once per repeat and
# are the same in both variants: the sink has no bounds of its own, it stores whatever reaches it.
# The order of the variants alternates per repeat (r1 bounded unbounded, r2 unbounded bounded, r3 bounded unbounded).
#
# After every variant: wait until the group's lag is 0, then
#   - sql/classes.sql   stored rows per class vs what the policy should let through, exactness of occurred_at,
#                       lateness and monthly partition per class. Lines in classes.tsv
#   - sql/queries.sql   the time-based queries a dashboard / analytics table would run (min/max, "last hour",
#                       partitions touched, rows a TTL would drop). One line in verdict.tsv
#   - the API and sink counters of the variant (deltas), also in verdict.tsv
# Every k6 pass also gets one line in summary.tsv (shared analyze.py).
#
# Usage:  DRY_RUN=1 ./run.sh                                                   print the plan, run nothing
#         N_EVENTS=6000 RATE=500 REPEATS=1 RESULTS_NAME=c13-trial ./run.sh     small trial (never quote its numbers)
#
# Env knobs: N_EVENTS, RATE, VARIANTS, REPEATS, TTL_DAYS, BATCH, RESULTS_NAME, PARTITIONS, DRAIN_TIMEOUT_S, GAP_S,
#            DRY_RUN (see README).
set -euo pipefail

# ---- 1. Settings (override from the environment) ------------------------------
N_EVENTS="${N_EVENTS:-60000}"                   # size of the dataset; a multiple of 100 (12 % skewed = 12 classes of N/100)
RATE="${RATE:-1000}"                            # req/s of every pass
VARIANTS="${VARIANTS:-bounded unbounded}"
REPEATS="${REPEATS:-3}"
TTL_DAYS="${TTL_DAYS:-90}"                      # the retention TTL assumed by the "ttl_dropped" query (sql/queries.sql)
RESULTS_NAME="${RESULTS_NAME:-c13-clock-skew}"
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
# Pinning (same as C2): api 0,6 | consumer-sinks 1 and 7 (the 3rd one shares cpu 1) | brokers 2,8,3,9 |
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
TENANT="c13-t1"; API_KEY="c13key"

# The API settings shared by both variants. Same producer settings as Stage 2, C1 and C2 (acks=all, idempotent producer),
# key = event_id, Avro on the wire (the default, written out: occurred_at travels as timestamp-millis).
API_ENV="KAFKA_ACKS=-1 KAFKA_IDEMPOTENT=true KAFKA_COMPRESSION=none KAFKA_LINGER_MS=0 BATCH_MAX_MESSAGES=500 BATCH_MAX_WAIT_MS=5 BATCH_MAX_BYTES=900000 BATCH_MAX_IN_FLIGHT=1 KAFKA_KEY_MODE=event IDEM_ENABLED=true IDEM_TTL_S=3600 SERIALIZATION=avro"
# The only thing that changes: the skew bounds. 4,000,000,000 s = 126 years > 2099 - now; 100,000 days = 273 years >
# now - 1970. Both are plain integers, which is all config.ts checks (envInt, minimum 0 and 1).
bounds_env() { case "$1" in bounded) echo "OCCURRED_AT_MAX_FUTURE_S=300 OCCURRED_AT_MAX_PAST_DAYS=365";;
                            unbounded) echo "OCCURRED_AT_MAX_FUTURE_S=4000000000 OCCURRED_AT_MAX_PAST_DAYS=100000";; esac; }
# The consumer-sink settings: the real sink (SINK_DEDUP=true, INSERT ... ON CONFLICT (tenant_id, event_id) DO NOTHING).
SINK_ENV="CONSUMER_FROM_BEGINNING=true CONSUMER_PARTITIONS_CONCURRENTLY=2 CONSUMER_MAX_BATCH_SIZE=$BATCH SINK_MAX_ROWS=$BATCH PG_POOL_MAX=6 LAG_POLL_MS=1000 LOG_ENABLED=true CONSUMER_SESSION_TIMEOUT_MS=$SESSION_TIMEOUT_MS CONSUMER_HEARTBEAT_INTERVAL_MS=$HEARTBEAT_MS CONSUMER_REBALANCE_TIMEOUT_MS=$REBALANCE_TIMEOUT_MS SINK_DEDUP=true"
# Anything of my shell that could change a run is removed (node --env-file .env does not override variables that are already set).
for k in KAFKA_ACKS KAFKA_IDEMPOTENT KAFKA_COMPRESSION KAFKA_LINGER_MS BATCH_MAX_MESSAGES BATCH_MAX_WAIT_MS BATCH_MAX_BYTES BATCH_MAX_IN_FLIGHT BATCH_MAX_QUEUE KAFKA_TOPIC KAFKA_KEY_MODE API_KEYS \
         IDEM_ENABLED IDEM_TTL_S IDEM_INFLIGHT_TTL_S IDEM_FAILURE_POLICY IDEM_KEY_PREFIX KAFKA_SEND_TIMEOUT_MS OCCURRED_AT_MAX_FUTURE_S OCCURRED_AT_MAX_PAST_DAYS SERIALIZATION \
         CONSUMER_TOPIC CONSUMER_GROUP_ID CONSUMER_FROM_BEGINNING CONSUMER_ASSIGNOR CONSUMER_PARTITIONS_CONCURRENTLY CONSUMER_MAX_BATCH_SIZE \
         CONSUMER_SESSION_TIMEOUT_MS CONSUMER_HEARTBEAT_INTERVAL_MS CONSUMER_REBALANCE_TIMEOUT_MS SINK_MAX_ROWS SINK_PROCESSING_DELAY_MS \
         SINK_PROCESSING_DELAY_CHUNKS SINK_PROCESSING_DELAY_SKIP_CHUNKS SINK_DEDUP SINK_NODEDUP_TABLE SINK_ROLE RETRY_TOPICS_ENABLED \
         CRASH_AT CRASH_AFTER_BATCHES DEBUG_FAULTS FAULTS PG_POOL_MAX LAG_POLL_MS METRICS_PORT KAFKA_CLIENT_ID KAFKA_HEALTH_MIN_ISR; do unset "$k" || true; done

for v in $VARIANTS; do case "$v" in bounded|unbounded) ;; *) echo "ERROR: unknown variant '$v'" >&2; exit 1;; esac; done
[ "$(( N_EVENTS % 100 ))" = 0 ] || { echo "ERROR: N_EVENTS must be a multiple of 100 (12 classes of N/100)" >&2; exit 1; }

dur_s() { echo $(( ($1 + RATE - 1) / RATE + 2 )); }   # a pass of M events: 2 s more than needed, extra slots send nothing
# Rows each variant should store (the policy): bounded keeps on_time (88 %) + 4 accepted skew classes (4 %).
expected_rows() { case "$1" in bounded) echo $(( N_EVENTS * 92 / 100 ));; unbounded) echo "$N_EVENTS";; esac; }

# RUN_ID of one variant of one repeat: 8 hex chars = c13 + repeat (1 hex) + variant (1 hex) + 3 hex of this
# invocation's start time. It is the first block of every event_id, so variants and repeats never share keys or rows.
INVOCATION="$(printf '%03x' $(( $(date +%s) & 0xfff )))"
vnum() { case "$1" in bounded) echo 1;; unbounded) echo 2;; esac; }
run_id() { printf 'c13%01x%01x%s' "$1" "$(vnum "$2")" "$INVOCATION"; }
# Variant order of repeat r: the list rotated by r-1 (with 2 variants: alternated).
rotated() { local r="$1" arr=($VARIANTS) n k out=""; n=${#arr[@]}; for k in $(seq 0 $((n-1))); do out+="${arr[$(( (k + r - 1) % n ))]} "; done; echo "${out% }"; }

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"      # loadtests/k6/stage-3/C13
STAGE_DIR="$(dirname "$HERE")"
RUNNER_DIR="$(dirname "$STAGE_DIR")"
ANALYZE="$RUNNER_DIR/analyze.py"
REPO="$(cd "$RUNNER_DIR/../.." && pwd)"
API_DIR="$REPO/services/ingest-api"
SINK_DIR="$REPO/services/consumer-sink"
OUT="$HERE/results/$RESULTS_NAME"
CAP="$OUT/captures"; RUNS_TSV="$OUT/runs.tsv"; SUMMARY="$OUT/summary.tsv"; VERDICT_TSV="$OUT/verdict.tsv"; CLASSES_TSV="$OUT/classes.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }

# ---- 3. Plan / dry run ---------------------------------------------------------
per_variant=$(( 8 + $(dur_s "$N_EVENTS") + 10 + 2 + GAP_S ))   # API restart + pass + ~10 s drain + SQL + gap
per_rep=$(( 30 + per_variant * $(wc -w <<<"$VARIANTS") ))
echo "== C13: $REPEATS repeats x [$VARIANTS], dataset of $N_EVENTS events (12 skew classes of $(( N_EVENTS / 100 )) each), $RATE req/s =="
echo "== expected total time: about $(( (REPEATS*per_rep + 59)/60 )) min; results in $OUT =="
if [ "$DRY_RUN" = 1 ]; then
  echo "  API:   KAFKA_BROKERS=$K_BROKERS KAFKA_TOPIC=c13-events-r<n> API_KEYS=$API_KEY:$TENANT $API_ENV <bounds of the variant>"
  echo "         taskset -c $SERVER_CPUS node --env-file=.env dist/main.js   (in services/ingest-api; restarted per variant)"
  for v in $VARIANTS; do echo "         $v: $(bounds_env "$v")   -> expected stored rows $(expected_rows "$v")"; done
  echo "  sinks: $N_SINKS x consumer-sink on cpus ${SINK_CPU_LIST[*]}, ports $((BASE_PORT+1))..$((BASE_PORT+N_SINKS)), group c13-r<n>-<epoch>, $SINK_ENV"
  echo "  k6:    pinned to $K6_CPUS, via loadtests/k6/runner.sh (SCRIPT=stage-3/C13/script.js), $(dur_s "$N_EVENTS") s per pass"
  echo "  pinning: brokers -> $KAFKA_CPUS, monitoring/Postgres/Redis -> $MON_CPUS (docker update, restored at exit)"
  echo "  queries: sql/classes.sql and sql/queries.sql (TTL_DAYS=$TTL_DAYS) after each variant"
  for rep in $(seq 1 "$REPEATS"); do
    for v in $(rotated "$rep"); do echo "  repeat $rep $v: RUN_ID $(run_id "$rep" "$v")"; done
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
  [ -f "$HERE/sql/classes.sql" ] && [ -f "$HERE/sql/queries.sql" ] || die "sql/classes.sql or sql/queries.sql missing"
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
  grep -rq "occurred_at_in_future" "$API_DIR/dist" || die "ingest-api dist has no skew bounds (S3-F8, occurred_at_in_future): rebuild it"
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

# --- ingest-api: restarted per variant, with the variant's bounds -----------------------
SERVER_PID=""
start_server() {   # start_server <variant>
  stop_server
  echo "=== $(date -Is) start ingest-api: $1 ($(bounds_env "$1"))" >>"$CAP/r$rep.server.out"
  # shellcheck disable=SC2086
  ( cd "$API_DIR" && exec env KAFKA_BROKERS="$K_BROKERS" KAFKA_TOPIC="$TOPIC" API_KEYS="$API_KEY:$TENANT" $API_ENV $(bounds_env "$1") \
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
      METRICS_PORT="$((BASE_PORT+n))" KAFKA_CLIENT_ID="c13-sink-$n" $SINK_ENV \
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

# The counters of one variant. The API is new per variant (its counters start at 0), the sinks run the whole repeat,
# so every value is still taken as a before/after delta, which works for both.
declare -A B=() A=()
snap() {   # snap <array name>
  local -n S="$1"
  S[idem_new]=$(api_sum ep_idem_requests_total 'result="new"')
  S[acked]=$(api_sum ep_kafka_messages_acked_total)
  S[rej_future]=$(api_sum ep_event_rejected_total 'reason="future"')
  S[rej_old]=$(api_sum ep_event_rejected_total 'reason="too_old"')
  S[ahead]=$(api_sum ep_event_ahead_total)
  S[late_inf]=$(api_sum ep_event_lateness_seconds_bucket 'le="+Inf"')
  S[late_30d]=$(api_sum ep_event_lateness_seconds_bucket 'le="2592000"')
  S[inserted]=$(sinks_sum ep_sink_rows_inserted_total)
  S[dups]=$(sinks_sum ep_sink_duplicates_total)
}
d() { echo $(( ${A[$1]} - ${B[$1]} )); }   # delta of one counter in this variant

run_k6() {   # run_k6 <testid>   (extra env names are forwarded to k6 by runner.sh)
  ( cd "$RUNNER_DIR" && env RESULTS_ROOT="$HERE/results" RESULTS_NAME="$RESULTS_NAME" LABEL="$1" SCRIPT="stage-3/C13/script.js" \
      RUN_ID="$rid" VARIANT="$variant" BOUNDED="$([ "$variant" = bounded ] && echo 1 || echo 0)" N_EVENTS="$N_EVENTS" \
      RATE="$RATE" DURATION="$(dur_s "$N_EVENTS")s" PHASE=measured \
      API_KEY="$API_KEY" BASE_URL="$BASE_URL" ROUTE="/healthz" ./runner.sh )
}

# ---- 5. One variant ------------------------------------------------------------
one_variant() {   # one_variant <variant>
  variant="$1"; rid=$(run_id "$rep" "$variant")
  local testid="c13-r${rep}-${variant}" t0 t1 drain="NA" sent=NA unexp=NA kafka0 kafka1 j q bad_classes line
  STATUS=ok
  echo; echo "== repeat $rep variant $variant ($testid, RUN_ID $rid) =="
  start_server "$variant"
  snap B; kafka0=$(end_offsets); t0=$(date +%s)

  run_k6 "$testid" || { STATUS=FAILED; echo "!! $testid: k6 failed (dropped iterations or a threshold?) - check its manifest.md"; }
  drain=$(drain_topic) || { STATUS=DRAIN_TIMEOUT; echo "!! lag did not reach 0 in ${DRAIN_TIMEOUT_S}s"; }
  t1=$(date +%s)
  snap A; kafka1=$(end_offsets)
  record "$testid" "$variant" "$t0" "$t1" "$STATUS"

  # k6 side: events really sent, and responses that were not what the policy says (c13_unexpected, must be 0).
  j=$(find "$OUT" -name "${testid}_*-lap.json" 2>/dev/null | sort | tail -1)
  if [ -n "$j" ]; then
    sent=$(jq -r '.metrics.c13_sent.count // .metrics.c13_sent.values.count // "NA"' "$j")
    unexp=$(jq -r '.metrics.c13_unexpected.count // .metrics.c13_unexpected.values.count // 0' "$j")
    # --ok-code 202: in the bounded variant 8 % of the requests are 422 on purpose, so its error % is not a failure
    # by itself here; the policy check is c13_unexpected and classes.tsv.
    python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase measured --rate "$RATE" --var "variant=$variant" \
      --extra "repeat=$rep" --extra "sent=$sent" --extra "unexpected=$unexp" \
      --ok-code 202 --fail-code 503 --err-limit-pct 100 --out "$SUMMARY" || echo "WARN: analyze.py failed for $testid" >&2
  fi

  # Stored side, per class (sql/classes.sql), and the time-based queries (sql/queries.sql).
  pgfile classes.sql -v tenant="$TENANT" -v lo="$(LO "$rid")" -v hi="$(HI "$rid")" -v n="$N_EVENTS" \
      -v bounded="$([ "$variant" = bounded ] && echo 1 || echo 0)" \
    | while IFS= read -r line; do printf '%s\t%s\t%s\t%s\n' "$testid" "$rep" "$variant" "$line"; done >>"$CLASSES_TSV" \
    || { STATUS=SQL_FAILED; echo "!! classes.sql failed"; }
  # Classes whose stored count is not the expected one, or with a changed occurred_at (columns: ok = 7, bad_occ = 8).
  bad_classes=$(awk -F'\t' -v t="$testid" '$1==t && ($7!="yes" || $8!=0) {printf "%s ", $4}' "$CLASSES_TSV")
  q=$(pgfile queries.sql -v tenant="$TENANT" -v lo="$(LO "$rid")" -v hi="$(HI "$rid")" -v ttl_days="$TTL_DAYS") \
    || { q=""; STATUS=SQL_FAILED; echo "!! queries.sql failed"; }
  [ -n "$q" ] || q=$(printf 'NA\t%.0s' $(seq 1 11))NA

  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$testid" "$rep" "$variant" "$t0" "$t1" "$STATUS" \
    "$sent" "$unexp" "$(expected_rows "$variant")" "${bad_classes:-none}" "$q" \
    "$(d idem_new)" "$(d acked)" "$((kafka1-kafka0))" "$(d inserted)" "$(d dups)" "$(d rej_future)" "$(d rej_old)" "$(d ahead)" \
    "$(( $(d late_inf) - $(d late_30d) ))" "$drain" >>"$VERDICT_TSV"
  echo "  queries (rows min_occ max_occ span_days hour_recv hour_occ_naive hour_occ_capped future_now days_occ months_occ months_recv ttl_dropped):"
  echo "    $(tr '\t' ' ' <<<"$q")"
  echo "  sent=$sent unexpected=$unexp expected_rows=$(expected_rows "$variant") bad_classes=[${bad_classes:-none}]"
  echo "  accepted +$(d idem_new) acked +$(d acked) kafka +$((kafka1-kafka0)) inserted +$(d inserted) dups=$(d dups) rejected future=$(d rej_future) too_old=$(d rej_old) ahead=$(d ahead)  [$STATUS]"
  echo "=== $testid $(date -Is): redis dbsize $(redis dbsize | tr -d '\r')" >>"$CAP/redis.txt"
  sleep "$GAP_S"
}

# ---- 6. Main ------------------------------------------------------------------
preflight
mkdir -p "$CAP"
{
  echo "experiment: C13   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo n/a) $(git -C "$REPO" status --porcelain 2>/dev/null | wc -l) dirty files"
  echo "kernel: $(uname -r)   node: $(node -v 2>/dev/null)   k6: $(k6 version 2>/dev/null | head -1)"
  echo "settings: N_EVENTS=$N_EVENTS RATE=$RATE TTL_DAYS=$TTL_DAYS REPEATS=$REPEATS BATCH=$BATCH PARTITIONS=$PARTITIONS VARIANTS=[$VARIANTS]"
  echo "pinning: api $SERVER_CPUS | sinks ${SINK_CPU_LIST[*]} | brokers $KAFKA_CPUS | k6 $K6_CPUS | monitoring/pg/redis $MON_CPUS"
  echo "api env: $API_ENV"
  for v in $VARIANTS; do echo "bounds $v: $(bounds_env "$v")"; done
  echo "sink env: $SINK_ENV"
  echo "postgres: $(pgq 'show server_version' | tr -d ' ')   timezone: $(pgq 'show timezone' | tr -d ' ')"
  echo "host clock: $(date -u +%Y-%m-%dT%H:%M:%SZ)   timedatectl: $(timedatectl show -p NTPSynchronized --value 2>/dev/null || echo n/a)"
  echo "invocation: $INVOCATION (RUN_ID = c13 + repeat + variant(1 bounded, 2 unbounded) + this)"
} >"$OUT/env.txt"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
[ -f "$VERDICT_TSV" ] || printf 'testid\trepeat\tvariant\tstart_epoch\tend_epoch\tstatus\tsent\tunexpected\texpected_rows\tbad_classes\trows\tmin_occ\tmax_occ\tspan_days\thour_recv\thour_occ_naive\thour_occ_capped\tfuture_now\tdays_occ\tmonths_occ\tmonths_recv\tttl_dropped\tidem_new\tacked\tkafka_added\tinserted\tdups\trej_future\trej_too_old\tahead\tlate_over_30d\tdrain_s\n' >"$VERDICT_TSV"
[ -f "$CLASSES_TSV" ] || printf 'testid\trepeat\tvariant\tclass\texpected\tstored\tok\tbad_occurred_at\tlateness_min_s\tlateness_max_s\tmonth_min\tmonth_max\n' >"$CLASSES_TSV"

for c in $KAFKA_CONTAINERS; do pin_container "$c" "$KAFKA_CPUS"; done
for c in $MON_CONTAINERS; do pin_container "$c" "$MON_CPUS"; done

for rep in $(seq 1 "$REPEATS"); do
  TOPIC="c13-events-r$rep"; GROUP="c13-r$rep-$(date +%s)"
  echo; echo "######## repeat $rep: topic $TOPIC, group $GROUP, variants: $(rotated "$rep") ########"
  stop_sinks; stop_server
  for c in $KAFKA_CONTAINERS; do for _ in $(seq 1 60); do [ "$(docker inspect -f '{{.State.Health.Status}}' "$c")" = healthy ] && break; sleep 1; done; done
  recreate_topic "$TOPIC"
  start_sinks
  for v in $(rotated "$rep"); do one_variant "$v"; done
  stop_sinks; stop_server
  kt --delete --topic "$TOPIC" >/dev/null 2>&1 || true
done

echo; echo "== verdict ($VERDICT_TSV) =="; column -t -s $'\t' "$VERDICT_TSV" 2>/dev/null || cat "$VERDICT_TSV"
echo; echo "== classes not as the policy says, over all variants (should be empty) =="
awk -F'\t' 'NR>1 && ($7!="yes" || $8!=0) {print "  " $1, $4, "expected", $5, "stored", $6, "bad_occ", $8}' "$CLASSES_TSV"
echo; echo "== k6 passes ($SUMMARY) =="; python3 "$ANALYZE" table "$SUMMARY" 2>/dev/null || echo "(no summary rows)"
echo; echo "Done. Zoom Grafana to the times in $RUNS_TSV (epoch seconds)."
