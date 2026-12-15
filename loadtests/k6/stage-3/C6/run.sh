#!/usr/bin/env bash
# C6: Key reuse with different payload
# ONE command runs everything:
#     ./run.sh            3 repeats x 2 variants (IDEM on / off), one 60 s k6 pass per variant, about 16 min in total
#
# The API decides "same request or not?" with a sha256 of the CANONICAL event (sorted keys, numbers parsed, Unicode
# NFC, occurred_at as an instant). C6 sends pairs of requests with one key: request A, then request B, where B is
# either the same event written differently (key order, whitespace, number form, ...) or a different event (other
# payload, other event_id under the same Idempotency-Key header, ...). 17 cases, all in every pass. For each case it
# records what the client got for B, what reached Kafka and what was stored.
#
# The variable is IDEM (the API's IDEM_ENABLED):
#   on    the real setup: Redis idempotency at the API, the sink's primary key behind it
#   off   no API dedup: every B is produced, and only the sink's key (and its conflict check) is left. This shows
#         what the API layer is responsible for, and whether the sink's hash agrees with the API's
#
# What one pass does (fresh topic, fresh sinks and group, fresh ingest-api with the pass's IDEM, fresh RUN_ID):
#   1. snapshot the API and sink counters, run k6 (RATE pairs/s for DURATION_S, the cases round robin)
#   2. wait until the sinks' lag is 0, snapshot again
#   3. dump every Kafka key of the topic, partition by partition (exact counts, no consumer group), count per case
#   4. count the rows per case in Postgres, and the rows that hold B's content where B's content is visible in a row
#   5. one line per case in cases.tsv, one line per pass in passes.tsv and summary.tsv
#
# Usage:  DRY_RUN=1 ./run.sh                                                     print the plan, run nothing
#         IDEM_LIST=on REPEATS=1 DURATION_S=20 RESULTS_NAME=c6-trial ./run.sh     small trial (never quote it)
#
# Env knobs: RATE, DURATION_S, IDEM_LIST, CASES, REPEATS, IDEM_TTL_S, BATCH, PARTITIONS, RESULTS_NAME, GAP_S,
#            DRAIN_TIMEOUT_S, DRY_RUN (see README).
set -euo pipefail

# ---- 1. Settings (override from the environment) ------------------------------
RATE="${RATE:-170}"                             # pairs/s (2 requests each); 170 = 10 pairs/s per case with 17 cases
DURATION_S="${DURATION_S:-60}"
DURATION="${DURATION_S}s"
IDEM_LIST="${IDEM_LIST:-on off}"                # the order flips on every other repeat (drift hits both equally)
CASES="${CASES:-}"                              # empty = all 17 cases (a subset: comma-separated names)
REPEATS="${REPEATS:-3}"
RESULTS_NAME="${RESULTS_NAME:-c6-key-reuse}"
# The window of a done key: longer than a pass (B is sent milliseconds after A, so any value above a few seconds
# works) and short enough that the keys of old passes leave Redis by themselves.
IDEM_TTL_S_RUN="${IDEM_TTL_S:-600}"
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
BASE_URL="${BASE_URL:-http://localhost:8000}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
REDIS_URL_RUN="redis://localhost:6379/0"        # ep-redis directly (no toxiproxy: C6 has no Redis fault)
PG_CONTAINER="${PG_CONTAINER:-ep-postgres}"; PG_USER="${PG_USER:-eventpulse}"; PG_DB="${PG_DB:-eventpulse}"
REDIS_CONTAINER="${REDIS_CONTAINER:-ep-redis}"
# Pinning (same as C1 to C5): server 0,6 | consumer-sinks 1 and 7 (the 3rd one shares cpu 1) | brokers 2,8,3,9 |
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
TENANT="c6-t1"; API_KEY="c6key"

# The API settings: the same producer settings as C1 to C5 (acks=all, idempotent producer, key = event_id, so both
# copies of one event_id go to the same partition, unless the id is written in another letter case).
# IDEM_ENABLED is added per pass. IDEM_FAILURE_POLICY=closed: if Redis failed during an "on" pass, B would get 503
# instead of being produced without a check, so a Redis problem can never look like a canonicalisation result.
API_ENV="KAFKA_ACKS=-1 KAFKA_IDEMPOTENT=true KAFKA_COMPRESSION=none KAFKA_LINGER_MS=0 BATCH_MAX_MESSAGES=500 BATCH_MAX_WAIT_MS=5 BATCH_MAX_BYTES=900000 BATCH_MAX_IN_FLIGHT=1 KAFKA_KEY_MODE=event IDEM_TTL_S=$IDEM_TTL_S_RUN IDEM_FAILURE_POLICY=closed REDIS_URL=$REDIS_URL_RUN"
# The consumer-sink settings. SINK_DEDUP=true: INSERT ... ON CONFLICT (tenant_id, event_id) DO NOTHING into events,
# and a copy whose content_hash differs from the stored row's is counted as a conflicting duplicate.
SINK_ENV="CONSUMER_FROM_BEGINNING=true CONSUMER_PARTITIONS_CONCURRENTLY=2 CONSUMER_MAX_BATCH_SIZE=$BATCH SINK_MAX_ROWS=$BATCH PG_POOL_MAX=6 LAG_POLL_MS=1000 LOG_ENABLED=true CONSUMER_SESSION_TIMEOUT_MS=$SESSION_TIMEOUT_MS CONSUMER_HEARTBEAT_INTERVAL_MS=$HEARTBEAT_MS CONSUMER_REBALANCE_TIMEOUT_MS=$REBALANCE_TIMEOUT_MS SINK_DEDUP=true"
# Anything of my shell that could change a run is removed (node --env-file .env does not override variables that are
# already set). IDEM_TTL_S was copied into IDEM_TTL_S_RUN above, so unsetting it here is safe.
for k in KAFKA_ACKS KAFKA_IDEMPOTENT KAFKA_COMPRESSION KAFKA_LINGER_MS BATCH_MAX_MESSAGES BATCH_MAX_WAIT_MS BATCH_MAX_BYTES BATCH_MAX_IN_FLIGHT BATCH_MAX_QUEUE KAFKA_TOPIC KAFKA_KEY_MODE API_KEYS \
         IDEM_ENABLED IDEM_TTL_S IDEM_INFLIGHT_TTL_S IDEM_FAILURE_POLICY IDEM_KEY_PREFIX IDEM_BREAKER_FAILURES IDEM_BREAKER_COOLDOWN_MS \
         REDIS_URL REDIS_COMMAND_TIMEOUT_MS REDIS_CONNECT_TIMEOUT_MS OCCURRED_AT_MAX_FUTURE_S OCCURRED_AT_MAX_PAST_DAYS \
         CONSUMER_TOPIC CONSUMER_GROUP_ID CONSUMER_FROM_BEGINNING CONSUMER_ASSIGNOR CONSUMER_PARTITIONS_CONCURRENTLY CONSUMER_MAX_BATCH_SIZE \
         CONSUMER_SESSION_TIMEOUT_MS CONSUMER_HEARTBEAT_INTERVAL_MS CONSUMER_REBALANCE_TIMEOUT_MS SINK_MAX_ROWS SINK_PROCESSING_DELAY_MS \
         SINK_PROCESSING_DELAY_CHUNKS SINK_PROCESSING_DELAY_SKIP_CHUNKS SINK_DEDUP SINK_NODEDUP_TABLE \
         CRASH_AT CRASH_AFTER_BATCHES DEBUG_FAULTS FAULTS PG_POOL_MAX LAG_POLL_MS METRICS_PORT KAFKA_CLIENT_ID KAFKA_HEALTH_MIN_ISR; do unset "$k" || true; done

for v in $IDEM_LIST; do case "$v" in on|off) ;; *) echo "ERROR: unknown IDEM value '$v' (on off)" >&2; exit 1;; esac; done
[ "$IDEM_TTL_S_RUN" -gt $(( DURATION_S + 60 )) ] || { echo "ERROR: IDEM_TTL_S must outlive a pass (> DURATION_S + 60)" >&2; exit 1; }

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"      # loadtests/k6/stage-3/C6
STAGE_DIR="$(dirname "$HERE")"
RUNNER_DIR="$(dirname "$STAGE_DIR")"
ANALYZE="$RUNNER_DIR/analyze.py"
REPO="$(cd "$RUNNER_DIR/../.." && pwd)"
API_DIR="$REPO/services/ingest-api"
SINK_DIR="$REPO/services/consumer-sink"
OUT="$HERE/results/$RESULTS_NAME"
CAP="$OUT/captures"; RUNS_TSV="$OUT/runs.tsv"; SUMMARY="$OUT/summary.tsv"; CASES_TSV="$OUT/cases.tsv"; PASSES_TSV="$OUT/passes.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }

# ---- 3. The cases (read from script.js, so the numbering can never differ) ----------
# ALL_CASES in script.js is "name:group,name:group,...". Case k (1-based) is the 2nd block of the event_id as 4 hex.
CASE_LINE="$(grep -m1 '^const ALL_CASES = ' "$HERE/script.js" | sed 's/^[^"]*"//; s/".*$//')"
[ -n "$CASE_LINE" ] || die "could not read ALL_CASES from script.js"
declare -A CASE_NO=() CASE_GROUP=()
CASE_ORDER=()
k=0
for pair in ${CASE_LINE//,/ }; do
  k=$((k+1)); n="${pair%%:*}"; CASE_NO[$n]="$(printf '%04x' "$k")"; CASE_GROUP[$n]="${pair#*:}"; CASE_ORDER+=("$n")
done
if [ -n "$CASES" ]; then
  ACTIVE=(${CASES//,/ })
  for n in "${ACTIVE[@]}"; do [ -n "${CASE_NO[$n]:-}" ] || die "unknown case '$n' (known: ${CASE_ORDER[*]})"; done
else
  ACTIVE=("${CASE_ORDER[@]}")
fi
# Where B's content is visible in the stored row, the SQL condition that is true only for B's content. A row is
# A's or B's: when it is B's, B won (it was stored instead of A). Cases not listed here store the same row either way
# (the difference disappears when the API parses the JSON or when Postgres stores the uuid), so they get NA.
declare -A B_MARK=(
  [unicode]="payload->>'name' = U&'cafe\\0301'"
  [payload]="payload->>'qty' = '11'"
  [race]="payload->>'qty' = '11'"
  [arrayorder]="payload->'tags'->>0 = 'b'"
  [strnum]="jsonb_typeof(payload->'qty') = 'string'"
  [nullfield]="payload ? 'note'"
  [bignum]="payload->>'big' = '9007199254740993'"
  [headerkey]="split_part(event_id::text, '-', 4) = '8001'"
)

# RUN_ID of a pass: 8 hex chars = c6 + repeat (1 hex) + pass number in the repeat (1 hex) + 4 hex of this
# invocation's start time. It is the first block of every event_id, so passes never share keys or rows.
INVOCATION="$(printf '%04x' $(( $(date +%s) & 0xffff )))"
run_id() { printf 'c6%01x%01x%s' "$1" "$2" "$INVOCATION"; }
idem_for() {   # the variant order of repeat $1: as given on odd repeats, reversed on even ones
  if [ $(( $1 % 2 )) = 1 ]; then echo "$IDEM_LIST"; else tr ' ' '\n' <<<"$IDEM_LIST" | tac | tr '\n' ' ' | sed 's/ $//'; fi
}

# ---- 4. Plan / dry run ---------------------------------------------------------
n_var=$(wc -w <<<"$IDEM_LIST")
per_pass=$(( DURATION_S + 30 + 20 + 30 + GAP_S ))   # pass + topic/sinks/API start + drain + Kafka dump + gap
pairs_per_case=$(( RATE * DURATION_S / ${#ACTIVE[@]} ))
echo "== C6: $REPEATS repeats x $n_var variants (IDEM [$IDEM_LIST]), one k6 pass of $DURATION at $RATE pairs/s per variant =="
echo "== ${#ACTIVE[@]} cases round robin: about $pairs_per_case pairs per case per pass, $(( RATE * DURATION_S * 2 )) requests per pass =="
echo "== expected total time: about $(( (REPEATS * n_var * per_pass + 59) / 60 )) min; results in $OUT =="
if [ "$DRY_RUN" = 1 ]; then
  echo "  API:   KAFKA_BROKERS=$K_BROKERS KAFKA_TOPIC=<topic of the pass> API_KEYS=$API_KEY:$TENANT IDEM_ENABLED=<true|false> $API_ENV"
  echo "         taskset -c $SERVER_CPUS node --env-file=.env dist/main.js   (in services/ingest-api, restarted for every pass)"
  echo "  sinks: $N_SINKS x consumer-sink on cpus ${SINK_CPU_LIST[*]}, ports $((BASE_PORT+1))..$((BASE_PORT+N_SINKS)), fresh group per pass, $SINK_ENV"
  echo "  k6:    pinned to $K6_CPUS, via loadtests/k6/runner.sh (SCRIPT=stage-3/C6/script.js)"
  echo "  pinning: brokers -> $KAFKA_CPUS, monitoring/Postgres/Redis -> $MON_CPUS (docker update, restored at exit)"
  echo "  cases:"
  for n in "${ACTIVE[@]}"; do printf '    %-10s no %s  group %-9s  B stored if: %s\n' "$n" "${CASE_NO[$n]}" "${CASE_GROUP[$n]}" "${B_MARK[$n]:-NA}"; done
  for rep in $(seq 1 "$REPEATS"); do
    p=0
    for v in $(idem_for "$rep"); do
      p=$((p+1)); echo "  repeat $rep pass $p: c6-r${rep}-p${p}-idem-${v}  RUN_ID $(run_id "$rep" "$p")  topic c6-r${rep}-p${p}  IDEM_ENABLED=$([ "$v" = on ] && echo true || echo false)"
    done
  done
  exit 0
fi

# ---- 5. Helpers -----------------------------------------------------------------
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
since() { awk -v a="$1" -v b="$(now_s)" 'BEGIN{printf "%.1f", b-a}'; }

# Sum of one metric on one /metrics page: name must match exactly (labels ignored), and the line must contain the label
# filter if one is given, e.g.  msum 8000 ep_idem_requests_total 'result="payload_mismatch"'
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
  # The console consumer's formatter options were renamed in Kafka 4.x (--property -> --formatter-property). Use
  # whichever this broker image knows.
  if docker exec "$(live_broker)" /opt/kafka/bin/kafka-console-consumer.sh --help 2>&1 | grep -q -- '--formatter-property'; then FMT_OPT=--formatter-property; else FMT_OPT=--property; fi
  pgq "select 1" >/dev/null || die "cannot run psql in container $PG_CONTAINER"
  pgq "select 1 from information_schema.columns where table_name='events' and column_name='content_hash'" | grep -q 1 \
    || die "events.content_hash missing: run the migrations (pnpm --filter @eventpulse/consumer-sink migrate:up)"
  redis_ok || die "redis-cli ping in $REDIS_CONTAINER failed (the API's idempotency store)"
  local p
  for p in "$BASE_PORT" $(seq $((BASE_PORT+1)) $((BASE_PORT+N_SINKS))); do
    ss -ltn "sport = :$p" | grep -q LISTEN && die "something already listens on :$p (an old ingest-api or consumer-sink?). Stop it first"
  done
  [ -f "$SINK_DIR/dist/main.js" ] || die "$SINK_DIR/dist/main.js missing: run 'pnpm --filter @eventpulse/consumer-sink build'"
  grep -rq "ep_sink_conflicting_duplicates_total" "$SINK_DIR/dist" || die "consumer-sink dist has no ep_sink_conflicting_duplicates_total: rebuild it"
  [ -f "$SINK_DIR/.env" ] || die "$SINK_DIR/.env missing"
  [ -f "$API_DIR/dist/main.js" ] || die "$API_DIR/dist/main.js missing: run 'pnpm --filter @eventpulse/ingest-api build'"
  grep -rq "ep_idem_redis_connected" "$API_DIR/dist" || die "ingest-api dist has no ep_idem_redis_connected (added for C5): run 'pnpm --filter @eventpulse/ingest-api build'"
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

# --- ingest-api (one process per pass: IDEM_ENABLED is read at startup) --------------------
SERVER_PID=""
start_server() {   # start_server <true|false>
  stop_server
  # shellcheck disable=SC2086
  ( cd "$API_DIR" && exec env KAFKA_BROKERS="$K_BROKERS" KAFKA_TOPIC="$TOPIC" API_KEYS="$API_KEY:$TENANT" IDEM_ENABLED="$1" $API_ENV \
      taskset -c "$SERVER_CPUS" node --env-file=.env dist/main.js ) >>"$CAP/r$rep.server.out" 2>&1 &
  SERVER_PID=$!
  local _
  for _ in $(seq 1 30); do curl -fsS --max-time 1 "$BASE_URL/healthz" >/dev/null 2>&1 && break; sleep 1; done
  for _ in $(seq 1 20); do curl -fsS --max-time 2 "$BASE_URL/readyz" >/dev/null 2>&1 && break; sleep 1; done
  curl -fsS --max-time 2 "$BASE_URL/readyz" >/dev/null 2>&1 || die "ingest-api not ready (see $CAP/r$rep.server.out)"
  # Redis is not part of /readyz. An "on" pass must START with the API using Redis (with IDEM off it never connects).
  [ "$1" = true ] || return 0
  for _ in $(seq 1 50); do [ "$(mval ep_idem_redis_connected)" = 1 ] && return 0; sleep 0.2; done
  die "ingest-api never connected to Redis at $REDIS_URL_RUN (see $CAP/r$rep.server.out)"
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
      METRICS_PORT="$((BASE_PORT+n))" KAFKA_CLIENT_ID="c6-sink-$n" $SINK_ENV \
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
# k6 runs as subshell -> runner.sh -> taskset/k6: stop the whole tree this script started, children first.
kill_tree() { local c; for c in $(pgrep -P "$1" 2>/dev/null); do kill_tree "$c"; done; kill -TERM "$1" 2>/dev/null || true; }
cleanup() {
  if [ -n "${K6_PID:-}" ] && kill -0 "$K6_PID" 2>/dev/null; then kill_tree "$K6_PID"; wait "$K6_PID" 2>/dev/null || true; fi
  stop_sinks; stop_server; restore_pinning
}
trap cleanup EXIT

record() { printf '%s\t%s\t%s\t%s\t%s\n' "$testid" "$1" "$2" "$3" "$4" >>"$RUNS_TSV"; }

group_lag() { kg --describe --group "$GROUP" 2>/dev/null | awk -v t="$TOPIC" '$2==t && $6 ~ /^[0-9]+$/ {l+=$6; p++} END{print l+0, p+0}'; }
end_offsets_by_partition() {   # "partition end_offset" lines
  docker exec "$(live_broker)" /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server "$BOOTSTRAP_INT" --topic "$TOPIC" --time -1 2>/dev/null \
    | awk -F: '{print $2, $3}'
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

# Every Kafka key of the topic as "partition<TAB>key" lines, into $1. One console consumer per partition, reading
# from offset 0 exactly as many records as the partition holds (--max-messages), so the count is exact. --partition
# makes the tool use manual assignment: no consumer group is created. print.value=false: the Avro value is binary and
# could contain newlines. Prints the total number of keys written.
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

# The counters, read before k6 (B) and after the drain (A). Every process is fresh per pass, but B is still read,
# never assumed to be zero.
#   idem_*      ep_idem_requests_total by result: new | replayed | payload_mismatch | in_progress | disabled | fail_*
#   http422     /v1/events answered 422 (all reasons; only idempotency_key_reused is expected here)
#   acked       records Kafka acknowledged to the API
#   consumed    records the sinks read, BEFORE dedup
#   dups        ep_sink_duplicates_total: copies the sink found already stored (same key)
#   conflicts   ep_sink_conflicting_duplicates_total: of those, copies whose content_hash differs from the stored row
declare -A B=() A=()
snap() {   # snap <array name>
  local -n S="$1"
  local r
  for r in new replayed payload_mismatch in_progress disabled fail_open fail_closed; do S[idem_$r]=$(api_sum ep_idem_requests_total "result=\"$r\""); done
  S[http422]=$(api_sum http_requests_total 'status="422"')
  S[http_other]=$(( $(api_sum http_requests_total 'route="/v1/events"') - $(api_sum http_requests_total 'status="202"') - S[http422] ))
  S[acked]=$(api_sum ep_kafka_messages_acked_total)
  S[consumed]=$(sinks_sum ep_consumer_messages_consumed_total)
  S[inserted]=$(sinks_sum ep_sink_rows_inserted_total)
  S[dups]=$(sinks_sum ep_sink_duplicates_total)
  S[conflicts]=$(sinks_sum ep_sink_conflicting_duplicates_total)
}
seg() { local -n X="$1" Y="$2"; echo $(( ${Y[$3]} - ${X[$3]} )); }   # seg <from> <to> <counter>

run_k6() {   # run_k6 <testid> <idem>   (extra env names are forwarded to k6 by runner.sh)
  ( cd "$RUNNER_DIR" && env RESULTS_ROOT="$HERE/results" RESULTS_NAME="$RESULTS_NAME" LABEL="$1" SCRIPT="stage-3/C6/script.js" \
      RUN_ID="$rid" BASE_MS="$BASE_MS" IDEM="$2" CASES="$CASES" RATE="$RATE" DURATION="$DURATION" PHASE=measured \
      API_KEY="$API_KEY" BASE_URL="$BASE_URL" ROUTE="/healthz" ./runner.sh )
}

# ---- 6. One pass -------------------------------------------------------------------
one_pass() {   # one_pass <pass no> <idem on|off>
  local no="$1" idem="$2" status=ok t0 t1 drain=NA j="" keys_file nkeys kafka_total rows_total pairs_total
  testid="c6-r${rep}-p${no}-idem-${idem}"; rid=$(run_id "$rep" "$no")
  TOPIC="c6-r${rep}-p${no}"; GROUP="c6-r${rep}-p${no}-$(date +%s)"
  BASE_MS=$(( $(date +%s) * 1000 ))
  echo; echo "== repeat $rep pass $no: IDEM $idem ($testid, RUN_ID $rid, topic $TOPIC) =="
  CAP_FILE="$CAP/$testid.txt"; : >"$CAP_FILE"

  stop_sinks; stop_server
  for c in $KAFKA_CONTAINERS; do for _ in $(seq 1 60); do [ "$(docker inspect -f '{{.State.Health.Status}}' "$c")" = healthy ] && break; sleep 1; done; done
  recreate_topic "$TOPIC"
  start_sinks
  start_server "$([ "$idem" = on ] && echo true || echo false)"
  echo "=== $testid start $(date -Is): redis dbsize $(redis dbsize | tr -d '\r'), IDEM_ENABLED=$([ "$idem" = on ] && echo true || echo false)" >>"$CAP_FILE"

  snap B
  t0=$(date +%s)
  run_k6 "$testid" "$idem" &
  K6_PID=$!
  wait "$K6_PID" || { status=FAILED; echo "!! $testid: k6 failed (dropped iterations?) - check its manifest.md"; }
  K6_PID=""
  drain=$(drain_topic) || { status=DRAIN_TIMEOUT; echo "!! lag did not reach 0 in ${DRAIN_TIMEOUT_S}s"; }
  t1=$(date +%s)
  snap A
  stop_server; stop_sinks   # nothing writes to the topic or the table any more: the dump and the row counts are final

  # Kafka: every key, then per case. A key's case is the 2nd block of the event_id; lower-cased first, because the
  # idcase B copy carries its event_id (and so its Kafka key) in upper case.
  keys_file="$CAP/$testid.keys.tsv"
  nkeys=$(dump_keys "$keys_file")
  kafka_total=$(end_offsets_by_partition | awk '{s+=$2} END{print s+0}')
  [ "$nkeys" = "$kafka_total" ] || { [ "$status" = ok ] && status=KAFKA_DUMP_SHORT; echo "!! dumped $nkeys keys, the topic holds $kafka_total"; }
  # kafka_<no>   records of the case; kafka_b_<no> records with block 4 = 8001 (headerkey's B);
  # split_<no>   event_ids (case-insensitive) whose records are on more than one partition
  local kstats
  kstats="$(awk -F'\t' '{ k=tolower($2); split(k, b, "-"); c=b[2]; n[c]++; if (b[4]=="8001") nb[c]++;
                         if (!((k, $1) in seen)) { seen[k, $1]=1; parts[k]++ } case_of[k]=c }
                        END { for (k in parts) if (parts[k] > 1) sp[case_of[k]]++;
                              for (c in n) print c, n[c], nb[c]+0, sp[c]+0 }' "$keys_file")"

  # Postgres: rows per case, and rows holding B's content where that is visible (B_MARK).
  local sql="SELECT split_part(event_id::text, '-', 2), count(*)" n
  for n in "${ACTIVE[@]}"; do [ -n "${B_MARK[$n]:-}" ] && sql+=", count(*) FILTER (WHERE split_part(event_id::text, '-', 2) = '${CASE_NO[$n]}' AND ${B_MARK[$n]})"; done
  sql+=" FROM events WHERE tenant_id='$TENANT' AND $(RANGE "$rid") GROUP BY 1"
  local pg; pg="$(pgq "$sql" | tr -d '\r')"
  echo "=== $testid end $(date -Is): kafka $kafka_total records ($nkeys keys dumped), redis dbsize $(redis dbsize | tr -d '\r')" >>"$CAP_FILE"

  # One line per case. The k6 numbers come from the threshold sub-metrics "c6_pairs{case:X,outcome:Y}" of the lap JSON.
  j=$(find "$OUT" -name "${testid}_*-lap.json" 2>/dev/null | sort | tail -1)
  kc() { [ -n "$j" ] && jq -r --arg m "c6_pairs{case:$1,outcome:$2}" '.metrics[$m].count // .metrics[$m].values.count // 0' "$j" || echo NA; }
  rows_total=0; pairs_total=0
  local m=0 o line cno kcount kb ksplit rows bst pairs_n
  for n in "${ACTIVE[@]}"; do
    cno="${CASE_NO[$n]}"
    read -r kcount kb ksplit < <(awk -v c="$cno" '$1==c {print $2, $3, $4; f=1} END{if(!f) print 0, 0, 0}' <<<"$kstats")
    rows=$(awk -F'|' -v c="$cno" '$1==c {print $2; f=1} END{if(!f) print 0}' <<<"$pg")
    # The B_MARK columns follow the count, in the order of ACTIVE (only the cases that have a mark).
    if [ -n "${B_MARK[$n]:-}" ]; then
      bst=0; m=0
      for o in "${ACTIVE[@]}"; do [ -n "${B_MARK[$o]:-}" ] || continue; m=$((m+1)); [ "$o" = "$n" ] && break; done
      bst=$(awk -F'|' -v c="$cno" -v col=$((m+2)) '$1==c {print $col; f=1} END{if(!f) print 0}' <<<"$pg")
    else bst=NA; fi
    line="$testid	$rep	$idem	$n	${CASE_GROUP[$n]}"
    pairs_n=0
    for o in replayed accepted_again rejected in_progress a_won b_won both_accepted a_failed other; do
      v=$(kc "$n" "$o"); line+="	$v"; [ "$v" = NA ] || pairs_n=$(( pairs_n + v ))
    done
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$line" "$pairs_n" "$kcount" "$kb" "$ksplit" "$rows" "$bst" >>"$CASES_TSV"
    rows_total=$(( rows_total + rows )); pairs_total=$(( pairs_total + pairs_n ))
  done

  record "idem=$idem" "$t0" "$t1" "$status"
  printf '%s\n' "$testid	$rep	$idem	$t0	$t1	$status	$pairs_total	$(seg B A idem_new)	$(seg B A idem_replayed)	$(seg B A idem_payload_mismatch)	$(seg B A idem_in_progress)	$(seg B A idem_disabled)	$(( $(seg B A idem_fail_open) + $(seg B A idem_fail_closed) ))	$(seg B A http422)	$(seg B A http_other)	$(seg B A acked)	$kafka_total	$(seg B A consumed)	$(seg B A inserted)	$(seg B A dups)	$(seg B A conflicts)	$rows_total	$drain" >>"$PASSES_TSV"
  echo "  pairs=$pairs_total  kafka=$kafka_total  rows=$rows_total  mismatch(422)=$(seg B A idem_payload_mismatch)  replayed=$(seg B A idem_replayed)  dups=$(seg B A dups) conflicts=$(seg B A conflicts)  drain ${drain}s  [$status]"
  awk -F'\t' -v t="$testid" '$1==t {printf "    %-10s %-9s replayed %-5s again %-5s rejected %-5s 409 %-3s a_won %-4s b_won %-4s both %-4s kafka %-5s rows %-5s b_stored %s\n", $4, $5, $6, $7, $8, $9, $10, $11, $12, $16, $19, $20}' "$CASES_TSV"

  if [ -n "$j" ]; then
    python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase measured --rate "$RATE" --var "idem=$idem" \
      --extra "repeat=$rep" --extra "pairs=$pairs_total" --extra "payload_mismatch=$(seg B A idem_payload_mismatch)" \
      --extra "replayed=$(seg B A idem_replayed)" --extra "kafka=$kafka_total" --extra "rows=$rows_total" \
      --extra "dups=$(seg B A dups)" --extra "conflicts=$(seg B A conflicts)" \
      --ok-code 202 --fail-code 422 --out "$SUMMARY" \
      || echo "WARN: analyze.py failed for $testid" >&2
  fi
  kt --delete --topic "$TOPIC" >/dev/null 2>&1 || true
  sleep "$GAP_S"
}

# ---- 7. Main ------------------------------------------------------------------
preflight
mkdir -p "$CAP"
{
  echo "experiment: C6   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo n/a) $(git -C "$REPO" status --porcelain 2>/dev/null | wc -l) dirty files"
  echo "kernel: $(uname -r)   node: $(node -v 2>/dev/null)   k6: $(k6 version 2>/dev/null | head -1)"
  echo "settings: RATE=$RATE pairs/s DURATION=$DURATION IDEM_LIST=[$IDEM_LIST] CASES=[${ACTIVE[*]}] REPEATS=$REPEATS IDEM_TTL_S=$IDEM_TTL_S_RUN BATCH=$BATCH PARTITIONS=$PARTITIONS"
  echo "pinning: api $SERVER_CPUS | sinks ${SINK_CPU_LIST[*]} | brokers $KAFKA_CPUS | k6 $K6_CPUS | monitoring/pg/redis $MON_CPUS"
  echo "api env: $API_ENV"
  echo "sink env: $SINK_ENV"
  echo "redis: $(redis info server | grep '^redis_version:' | tr -d '\r')   postgres: $(pgq 'show server_version' | tr -d ' ')   console consumer option: $FMT_OPT"
  echo "cases: $(for n in "${ACTIVE[@]}"; do printf '%s=%s/%s ' "$n" "${CASE_NO[$n]}" "${CASE_GROUP[$n]}"; done)"
  echo "invocation: $INVOCATION (RUN_ID = c6 + repeat + pass + this)"
} >"$OUT/env.txt"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
[ -f "$CASES_TSV" ] || printf 'testid\trepeat\tidem\tcase\tgroup\treplayed\taccepted_again\trejected\tin_progress\ta_won\tb_won\tboth_accepted\ta_failed\tother\tpairs\tkafka\tkafka_b\tkafka_split\trows\tb_stored\n' >"$CASES_TSV"
[ -f "$PASSES_TSV" ] || printf 'testid\trepeat\tidem\tstart_epoch\tend_epoch\tstatus\tpairs\tidem_new\tidem_replayed\tidem_payload_mismatch\tidem_in_progress\tidem_disabled\tidem_fail\thttp422\thttp_other\tacked\tkafka\tconsumed\tinserted\tdups\tconflicts\trows\tdrain_s\n' >"$PASSES_TSV"

for c in $KAFKA_CONTAINERS; do pin_container "$c" "$KAFKA_CPUS"; done
for c in $MON_CONTAINERS; do pin_container "$c" "$MON_CPUS"; done

for rep in $(seq 1 "$REPEATS"); do
  echo; echo "######## repeat $rep: variant order [$(idem_for "$rep")] ########"
  no=0
  for v in $(idem_for "$rep"); do no=$((no+1)); one_pass "$no" "$v"; done
done

echo; echo "== passes ($PASSES_TSV) =="; column -t -s $'\t' "$PASSES_TSV" 2>/dev/null || cat "$PASSES_TSV"
echo; echo "== cases ($CASES_TSV) =="; column -t -s $'\t' "$CASES_TSV" 2>/dev/null || cat "$CASES_TSV"
echo; echo "== k6 passes ($SUMMARY) =="; python3 "$ANALYZE" table "$SUMMARY" 2>/dev/null || echo "(no summary rows)"
echo; echo "Done. Zoom Grafana to the times in $RUNS_TSV (epoch seconds)."
