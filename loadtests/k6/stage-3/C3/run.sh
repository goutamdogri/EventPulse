#!/usr/bin/env bash
# C3: Crash at every step
# ONE command runs everything:
#     ./run.sh            3 repeats x 9 crash points, about 15 min per repeat, about 45 min in total
#
# A cell = one crash point. Every cell has the same load for SEND_S (60 s):
#   - RATE (500) events/s through the ingest-api, sent by a client that retries the same event (same event_id =
#     same idempotency key) until it gets a 202 (script.js). Path: API -> Kafka (c3-events-r<n>) -> 3 consumer-sinks
#     -> Postgres `events`.
#   - CONFIG_RATE (20) tenant config changes/s through the admin-api. Path: admin-api -> tenant_config + outbox row
#     (one transaction) -> outbox-relay -> Kafka (c3-config-r<n>).
# CRASH_AT_S (20 s) into the cell, ONE process is SIGKILLed at the named point by the fault injector
# (packages/fault-injector), and this script restarts it straight away WITHOUT the fault, like a supervisor would:
#   api:*       the ingest-api, armed at start with FAULTS=<point>@<RATE x CRASH_AT_S> (the Nth request reaching it)
#   consumer:*  consumer-sink 1 of 3, armed at CRASH_AT_S through POST /debug/faults (fires on its next chunk)
#   relay:*     the outbox-relay, armed at CRASH_AT_S through POST /debug/faults (fires on its next batch)
# After the cell: wait until the events group's lag is 0 and the outbox has no unpublished row, then audit BOTH
# lanes (the lane that was not crashed is the control of the cell):
#   events  sql/audit.sql (rows, stored twice, missing, extra), Kafka records added vs events sent (duplicates
#           produced), sink duplicate counters by cause (reprocessed = same offset again, redelivered = a second
#           Kafka record of an event), the client's view from the k6 lap JSON (retries, replayed 202s, gave up)
#   config  outbox rows of the cell vs the event_id headers on the config topic (republished copies, lost changes)
# One line per cell in crash.tsv (the crash matrix of this experiment) and one line per k6 pass in summary.tsv.
#
# Usage:  DRY_RUN=1 ./run.sh                                                          print the plan, run nothing
#         POINTS="consumer:after-db-commit" REPEATS=1 RESULTS_NAME=c3-trial ./run.sh  trial (never quote its numbers)
#
# Env knobs: POINTS, REPEATS, RATE, SEND_S, CRASH_AT_S, CONFIG_RATE, CONFIG_TENANTS_N, IDEM_INFLIGHT_TTL_S,
#            RETRY_MAX_S, BATCH, PARTITIONS, CRASH_WAIT_S, RECOVER_TIMEOUT_S, LAG_OK, DRAIN_TIMEOUT_S, GAP_S,
#            RESULTS_NAME, DRY_RUN (see README).
set -euo pipefail

# ---- 1. Settings (override from the environment) ------------------------------
# The crash points of the PRD's C3 block, plus api:after-complete-before-response (the other half of "after produce,
# before response") and consumer:after-db-commit (the point the hypothesis is about) and consumer:after-offset-commit
# (the control: everything is committed, nothing should happen twice).
POINTS="${POINTS:-api:before-produce api:after-produce-before-complete api:after-complete-before-response consumer:before-parse consumer:before-insert consumer:after-insert-before-commit consumer:after-db-commit consumer:after-offset-commit relay:after-publish-before-mark}"
REPEATS="${REPEATS:-3}"
RATE="${RATE:-500}"                             # events/s of the events lane
SEND_S="${SEND_S:-60}"                          # seconds of sending; the cell sends N_EVENTS = RATE x SEND_S events
CRASH_AT_S="${CRASH_AT_S:-20}"                  # the crash is armed this long after the cell starts
CONFIG_RATE="${CONFIG_RATE:-20}"                # config PUTs/s of the config lane
CONFIG_TENANTS_N="${CONFIG_TENANTS_N:-10}"      # the PUTs go round-robin over this many tenants (c3-cfg-1 ..)
IDEM_INFLIGHT_TTL_S="${IDEM_INFLIGHT_TTL_S:-30}" # the API default, written out: a key stranded in progress is freed after this
RETRY_MAX_S="${RETRY_MAX_S:-120}"               # the client gives up on an event after this (> the inflight TTL)
RESULTS_NAME="${RESULTS_NAME:-c3-crash-matrix}"
PARTITIONS="${PARTITIONS:-6}"
BATCH="${BATCH:-500}"                           # rows per chunk in the sink (CONSUMER_MAX_BATCH_SIZE and SINK_MAX_ROWS)
CRASH_WAIT_S="${CRASH_WAIT_S:-30}"              # after arming: no crash within this = the cell is NO_CRASH
RECOVER_TIMEOUT_S="${RECOVER_TIMEOUT_S:-120}"   # max wait for "caught up" after a crash
LAG_OK="${LAG_OK:-$(( RATE / 2 ))}"             # "caught up" = group lag at most this (half a second of traffic)
GAP_S="${GAP_S:-10}"                            # quiet seconds between cells, so they are separate in Grafana
SESSION_TIMEOUT_MS="${SESSION_TIMEOUT_MS:-6000}"
HEARTBEAT_MS="${HEARTBEAT_MS:-1000}"
REBALANCE_TIMEOUT_MS="${REBALANCE_TIMEOUT_MS:-8000}"
BASE_PORT="${BASE_PORT:-8000}"                  # ingest-api; consumer n listens on BASE_PORT+n (8001..8003 are scraped)
ADMIN_PORT="${ADMIN_PORT:-8020}"; RELAY_PORT="${RELAY_PORT:-8021}"   # both scraped by Prometheus already
N_SINKS=3
JOIN_TIMEOUT_S="${JOIN_TIMEOUT_S:-60}"
DRAIN_TIMEOUT_S="${DRAIN_TIMEOUT_S:-300}"
BASE_URL="${BASE_URL:-http://localhost:$BASE_PORT}"
ADMIN_URL="http://localhost:$ADMIN_PORT"
PROM_URL="${PROM_URL:-http://localhost:9090}"
REGISTRY_URL="${REGISTRY_URL:-http://localhost:8081}"
PG_CONTAINER="${PG_CONTAINER:-ep-postgres}"; PG_USER="${PG_USER:-eventpulse}"; PG_DB="${PG_DB:-eventpulse}"
REDIS_CONTAINER="${REDIS_CONTAINER:-ep-redis}"
# Pinning (same as C1, C2): api 0,6 | consumer-sinks 1 and 7 (the 3rd one shares cpu 1) | brokers 2,8,3,9 |
# k6 4,10 | monitoring + Postgres + Redis 5,11. admin-api and outbox-relay are light (20 changes/s): they go on 5,11 too,
# so the ingest-api cpus only carry the ingest-api.
SERVER_CPUS="${SERVER_CPUS:-0,6}"
SINK_CPU_LIST=(${SINK_CPU_LIST:-1 7 1})
KAFKA_CPUS="${KAFKA_CPUS:-2,8,3,9}"
export K6_CPUS="${K6_CPUS:-4,10}"
MON_CPUS="${MON_CPUS:-5,11}"
ADMIN_CPUS="${ADMIN_CPUS:-$MON_CPUS}"
KEEP_PINNING="${KEEP_PINNING:-0}"
DRY_RUN="${DRY_RUN:-0}"
RETENTION_MS="${RETENTION_MS:-86400000}"
K_BROKERS="${KAFKA_BROKERS:-localhost:9092,localhost:9094,localhost:9096}"
BOOTSTRAP_INT="kafka1:19092,kafka2:19092,kafka3:19092"        # for the CLI tools inside the containers
TENANT="c3-t1"; API_KEY="c3key"; ADMIN_KEY="c3admin"
CFG_TENANTS=$(seq -f 'c3-cfg-%g' 1 "$CONFIG_TENANTS_N" | paste -sd, -)

# The API settings, the same in every cell (same producer settings as Stage 2, C1 and C2: acks=all, idempotent
# producer, key = event_id). Idempotency on, with the default TTLs written out.
API_ENV="KAFKA_ACKS=-1 KAFKA_IDEMPOTENT=true KAFKA_COMPRESSION=none KAFKA_LINGER_MS=0 BATCH_MAX_MESSAGES=500 BATCH_MAX_WAIT_MS=5 BATCH_MAX_BYTES=900000 BATCH_MAX_IN_FLIGHT=1 KAFKA_KEY_MODE=event IDEM_ENABLED=true IDEM_TTL_S=3600 IDEM_INFLIGHT_TTL_S=$IDEM_INFLIGHT_TTL_S"
# The consumer-sink settings: the real sink (SINK_DEDUP=true, INSERT ... ON CONFLICT (tenant_id, event_id) DO NOTHING).
# DEBUG_FAULTS=true only opens POST /debug/faults; nothing is armed until this script arms it.
SINK_ENV="CONSUMER_FROM_BEGINNING=true CONSUMER_PARTITIONS_CONCURRENTLY=2 CONSUMER_MAX_BATCH_SIZE=$BATCH SINK_MAX_ROWS=$BATCH PG_POOL_MAX=6 LAG_POLL_MS=1000 LOG_ENABLED=true CONSUMER_SESSION_TIMEOUT_MS=$SESSION_TIMEOUT_MS CONSUMER_HEARTBEAT_INTERVAL_MS=$HEARTBEAT_MS CONSUMER_REBALANCE_TIMEOUT_MS=$REBALANCE_TIMEOUT_MS SINK_DEDUP=true DEBUG_FAULTS=true"
# The outbox-relay: one active relay (advisory lock), only this repeat's config topic (RELAY_TOPICS), so it never
# publishes leftover outbox rows of other tests. Defaults written out: batch 100, poll 200 ms, LISTEN on.
RELAY_ENV="RELAY_MODE=single RELAY_BATCH_SIZE=100 RELAY_POLL_MS=200 RELAY_LISTEN=true OUTBOX_GAUGE_POLL_MS=1000 DEBUG_FAULTS=true"
# Anything of my shell that could change a run is removed (node --env-file .env does not override variables that are already set).
for k in KAFKA_ACKS KAFKA_IDEMPOTENT KAFKA_COMPRESSION KAFKA_LINGER_MS BATCH_MAX_MESSAGES BATCH_MAX_WAIT_MS BATCH_MAX_BYTES BATCH_MAX_IN_FLIGHT BATCH_MAX_QUEUE KAFKA_TOPIC KAFKA_KEY_MODE API_KEYS \
         IDEM_ENABLED IDEM_TTL_S IDEM_FAILURE_POLICY IDEM_KEY_PREFIX KAFKA_SEND_TIMEOUT_MS OCCURRED_AT_MAX_FUTURE_S OCCURRED_AT_MAX_PAST_DAYS \
         CONSUMER_TOPIC CONSUMER_GROUP_ID CONSUMER_FROM_BEGINNING CONSUMER_ASSIGNOR CONSUMER_PARTITIONS_CONCURRENTLY CONSUMER_MAX_BATCH_SIZE \
         CONSUMER_SESSION_TIMEOUT_MS CONSUMER_HEARTBEAT_INTERVAL_MS CONSUMER_REBALANCE_TIMEOUT_MS SINK_MAX_ROWS SINK_PROCESSING_DELAY_MS \
         SINK_PROCESSING_DELAY_CHUNKS SINK_PROCESSING_DELAY_SKIP_CHUNKS SINK_DEDUP SINK_NODEDUP_TABLE CLASSIFIER_OVERRIDE \
         CRASH_AT CRASH_AFTER_BATCHES DEBUG_FAULTS FAULTS FAULT_ERRORS PG_POOL_MAX LAG_POLL_MS METRICS_PORT KAFKA_CLIENT_ID KAFKA_HEALTH_MIN_ISR \
         PORT ADMIN_API_KEY CONFIG_TOPIC OUTBOX_NOTIFY OUTBOX_RELAY_ENABLED RELAY_MODE RELAY_LOCK_KEY RELAY_BATCH_SIZE RELAY_POLL_MS RELAY_LISTEN \
         RELAY_TOPICS RELAY_STANDBY_POLL_MS OUTBOX_GAUGE_POLL_MS; do unset "$k" || true; done

KNOWN_POINTS="api:before-produce api:after-produce-before-complete api:after-complete-before-response consumer:before-parse consumer:after-parse consumer:before-insert consumer:after-insert-before-commit consumer:after-db-commit consumer:after-offset-commit relay:before-publish relay:after-publish-before-mark relay:after-mark-before-commit"
for p in $POINTS; do grep -qw -- "$p" <<<"$KNOWN_POINTS" || { echo "ERROR: unknown crash point '$p' (known: $KNOWN_POINTS)" >&2; exit 1; }; done
[ "$CRASH_AT_S" -lt "$SEND_S" ] || { echo "ERROR: CRASH_AT_S must be below SEND_S" >&2; exit 1; }
[ "$RETRY_MAX_S" -gt "$IDEM_INFLIGHT_TTL_S" ] || { echo "ERROR: RETRY_MAX_S must be longer than IDEM_INFLIGHT_TTL_S, or stranded keys are never retried" >&2; exit 1; }

N_EVENTS=$(( RATE * SEND_S ))
CRASH_HIT=$(( RATE * CRASH_AT_S ))             # api: the Nth request reaching the point, about CRASH_AT_S into the cell
DURATION_S=$(( SEND_S + 5 ))                    # 5 s of spare arrival slots (they send nothing), so a short stall does not cut the cell
component() { echo "${1%%:*}"; }
short() { echo "${1#*:}"; }
# RUN_ID of one cell: 8 hex chars = c3 + repeat (1 hex) + point number (1 hex) + 4 hex of this invocation's start time.
INVOCATION="$(printf '%04x' $(( $(date +%s) & 0xffff )))"
pnum() { local k=1 p; for p in $KNOWN_POINTS; do [ "$p" = "$1" ] && { echo "$k"; return; }; k=$((k+1)); done; }
run_id() { printf 'c3%01x%01x%s' "$1" "$(pnum "$2")" "$INVOCATION"; }
# Point order of repeat r: the list rotated by r-1, so a slow drift of the machine does not always hit the same point.
rotated() { local r="$1" arr=($POINTS) n k out=""; n=${#arr[@]}; for k in $(seq 0 $((n-1))); do out+="${arr[$(( (k + r - 1) % n ))]} "; done; echo "${out% }"; }

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"      # loadtests/k6/stage-3/C3
STAGE_DIR="$(dirname "$HERE")"
RUNNER_DIR="$(dirname "$STAGE_DIR")"
ANALYZE="$RUNNER_DIR/analyze.py"
REPO="$(cd "$RUNNER_DIR/../.." && pwd)"
API_DIR="$REPO/services/ingest-api"
SINK_DIR="$REPO/services/consumer-sink"
ADMIN_DIR="$REPO/services/admin-api"
RELAY_DIR="$REPO/services/outbox-relay"
OUT="$HERE/results/$RESULTS_NAME"
CAP="$OUT/captures"; RUNS_TSV="$OUT/runs.tsv"; SUMMARY="$OUT/summary.tsv"; CRASH_TSV="$OUT/crash.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }

# ---- 3. Plan / dry run ---------------------------------------------------------
# Rough seconds per cell: k6 start ~3 + DURATION + the tail of stranded keys (api cells, ~ the inflight TTL) + drain
# ~10 + audits ~10 + GAP. API cells also restart the API armed (~5 s).
per_cell() { case "$(component "$1")" in api) echo $(( 3 + DURATION_S + 5 + 10 + 10 + GAP_S + 5 ));; *) echo $(( 3 + DURATION_S + 10 + 10 + GAP_S ));; esac; }
per_rep=60; for p in $POINTS; do per_rep=$(( per_rep + $(per_cell "$p") )); done
echo "== C3: $REPEATS repeats x $(wc -w <<<"$POINTS") crash points; per cell $N_EVENTS events at $RATE/s + $CONFIG_RATE config changes/s, crash at ${CRASH_AT_S}s =="
echo "== expected total time: about $(( REPEATS*per_rep/60 )) min; results in $OUT =="
if [ "$DRY_RUN" = 1 ]; then
  echo "  API:    KAFKA_TOPIC=c3-events-r<n> API_KEYS=$API_KEY:$TENANT $API_ENV, taskset -c $SERVER_CPUS node --env-file=.env dist/main.js"
  echo "          api cells: restarted first with DEBUG_FAULTS=true FAULTS=<point>@$CRASH_HIT; after the crash restarted without them"
  echo "  sinks:  $N_SINKS x consumer-sink on cpus ${SINK_CPU_LIST[*]}, ports $((BASE_PORT+1))..$((BASE_PORT+N_SINKS)), group c3-r<n>-<epoch>, $SINK_ENV"
  echo "          consumer cells: POST localhost:$((BASE_PORT+1))/debug/faults {faults: <point>} at ${CRASH_AT_S}s"
  echo "  admin:  admin-api :$ADMIN_PORT CONFIG_TOPIC=c3-config-r<n> ADMIN_API_KEY=$ADMIN_KEY, cpus $ADMIN_CPUS; tenants $CFG_TENANTS"
  echo "  relay:  outbox-relay :$RELAY_PORT RELAY_TOPICS=c3-config-r<n> $RELAY_ENV, cpus $ADMIN_CPUS"
  echo "          relay cells: POST localhost:$RELAY_PORT/debug/faults {faults: <point>} at ${CRASH_AT_S}s"
  echo "  k6:     pinned to $K6_CPUS, via loadtests/k6/runner.sh (SCRIPT=stage-3/C3/script.js), DURATION=${DURATION_S}s RETRY_MAX_S=$RETRY_MAX_S"
  echo "  pinning: brokers -> $KAFKA_CPUS, monitoring/Postgres/Redis -> $MON_CPUS (docker update, restored at exit)"
  for rep in $(seq 1 "$REPEATS"); do
    for p in $(rotated "$rep"); do
      echo "  repeat $rep  $(printf '%-38s' "$p") RUN_ID $(run_id "$rep" "$p")  testid c3-r$rep-$(short "$p")  (~$(per_cell "$p") s)"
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
# Run sql/audit.sql with psql variables. -X: ignore ~/.psqlrc; -tA -F tab: bare tab-separated rows;
# -f -: the file comes on stdin (docker exec -i), because the file is on the host, not in the container.
pgfile() { local f="$1"; shift; docker exec -i "$PG_CONTAINER" psql -U "$PG_USER" -d "$PG_DB" -X -q -tA -F $'\t' -v ON_ERROR_STOP=1 "$@" -f - <"$HERE/sql/$f"; }
redis() { docker exec "$REDIS_CONTAINER" redis-cli "$@"; }
LO() { echo "$1-0000-0000-0000-000000000000"; }
HI() { echo "$1-ffff-ffff-ffff-ffffffffffff"; }
alive() { [ -r "/proc/$1/stat" ] && ! awk '{exit ($3=="Z")?0:1}' "/proc/$1/stat"; }   # a killed child waiting to be reaped is not alive
now() { date +%s.%N; }
since() { awk -v a="$1" -v b="${2:-$(now)}" 'BEGIN{printf "%.1f", b-a}'; }

# Sum of one metric on one /metrics page: name must match exactly (labels ignored), and the line must contain the label
# filter if one is given, e.g.  msum 8001 ep_sink_duplicates_total 'cause="reprocessed"'
msum() {
  curl -fsS --max-time 1 "localhost:$1/metrics" 2>/dev/null \
    | awk -v n="$2" -v f="${3:-}" '$1 !~ /^#/ { split($1, a, "{"); if (a[1]==n && (f=="" || index($1, f)>0)) s+=$NF } END{printf "%d", s+0}'
}
smetric() { msum "$((BASE_PORT+$1))" "$2" "${3:-}"; }

detect_containers() {
  KAFKA_CONTAINERS=$(docker ps -a --format '{{.Names}}' | grep -E '^ep-kafka[0-9]+$' | sort | tr '\n' ' ')
  [ "$(wc -w <<<"$KAFKA_CONTAINERS")" = 3 ] || die "expected 3 broker containers, found [$KAFKA_CONTAINERS]"
  MON_CONTAINERS=$(docker ps --format '{{.Names}} {{.Image}}' \
    | awk '$2 ~ /prometheus|grafana|node-exporter|node_exporter|kafka-exporter|postgres-exporter|redis_exporter|redis-exporter|schema-registry/ || $1=="'"$PG_CONTAINER"'" || $1=="'"$REDIS_CONTAINER"'" {print $1}' | tr '\n' ' ')
}

preflight() {
  for c in k6 taskset curl docker python3 awk node jq timeout ss; do command -v "$c" >/dev/null || die "'$c' not found in PATH"; done
  [ -x "$RUNNER_DIR/runner.sh" ] || die "$RUNNER_DIR/runner.sh missing or not executable"
  [ -f "$ANALYZE" ] || die "$ANALYZE missing"
  [ -f "$HERE/sql/audit.sql" ] || die "sql/audit.sql missing"
  curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null \
    || die "Prometheus not ready at $PROM_URL (start the stack: docker compose -f infra/compose/docker-compose.yml -f infra/compose/docker-compose.kafka.yml up -d)"
  curl -fsS --max-time 3 "$REGISTRY_URL/subjects" >/dev/null || die "schema registry not reachable at $REGISTRY_URL (the API and admin-api encode with Avro)"
  detect_containers
  for c in $KAFKA_CONTAINERS; do [ "$(docker inspect -f '{{.State.Health.Status}}' "$c")" = healthy ] || die "$c is not healthy"; done
  kt --list >/dev/null || die "kafka-topics.sh inside a broker failed"
  docker exec "$(live_broker)" test -x /opt/kafka/bin/kafka-get-offsets.sh || die "kafka-get-offsets.sh not found inside a broker"
  docker exec "$(live_broker)" test -x /opt/kafka/bin/kafka-console-consumer.sh || die "kafka-console-consumer.sh not found inside a broker (needed for the config topic audit)"
  pgq "select 1" >/dev/null || die "cannot run psql in container $PG_CONTAINER"
  pgq "select 1 from information_schema.columns where table_name='events' and column_name='stored_at'" | grep -q 1 \
    || die "events.stored_at missing: run the migrations (pnpm --filter @eventpulse/consumer-sink migrate:up)"
  pgq "select 1 from information_schema.columns where table_name='outbox' and column_name='attempts'" | grep -q 1 \
    || die "outbox table (S3-F4) missing: run the migrations"
  [ "$(redis ping 2>/dev/null | tr -d '\r')" = PONG ] || die "redis-cli ping in $REDIS_CONTAINER failed (the API's idempotency store)"
  local p
  for p in "$BASE_PORT" $(seq $((BASE_PORT+1)) $((BASE_PORT+N_SINKS))) "$ADMIN_PORT" "$RELAY_PORT"; do
    ss -ltn "sport = :$p" | grep -q LISTEN && die "something already listens on :$p (an old ingest-api, consumer-sink, admin-api or outbox-relay?). Stop it first"
  done
  local d
  for d in "$API_DIR" "$SINK_DIR" "$ADMIN_DIR" "$RELAY_DIR"; do
    [ -f "$d/dist/main.js" ] || die "$d/dist/main.js missing: build it (pnpm --filter @eventpulse/$(basename "$d") build)"
    [ -f "$d/.env" ] || die "$d/.env missing"
  done
  grep -rq "after-insert-before-commit" "$REPO/packages/fault-injector/dist" 2>/dev/null \
    || die "packages/fault-injector/dist has no Stage 3 crash points: rebuild (pnpm --filter @eventpulse/fault-injector build)"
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
end_offsets() {   # end_offsets <topic>: total records in the topic (sum of the log-end offsets of all partitions)
  docker exec "$(live_broker)" /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server "$BOOTSTRAP_INT" --topic "$1" --time -1 2>/dev/null \
    | awk -F: '{s+=$3} END{printf "%d", s+0}'
}

# --- ingest-api --------------------------------------------------------------------
# start_server [faults]: with a fault spec it starts with DEBUG_FAULTS=true FAULTS=<spec>; without, unarmed.
SERVER_PID=""
start_server() {
  stop_server
  local f=()
  [ -n "${1:-}" ] && f=(DEBUG_FAULTS=true "FAULTS=$1")
  # shellcheck disable=SC2086
  ( cd "$API_DIR" && exec env KAFKA_BROKERS="$K_BROKERS" KAFKA_TOPIC="$TOPIC" API_KEYS="$API_KEY:$TENANT" $API_ENV "${f[@]}" \
      taskset -c "$SERVER_CPUS" node --env-file=.env dist/main.js ) >>"$CAP/r$rep.server.out" 2>&1 &
  SERVER_PID=$!
}
wait_server_ready() {   # returns 1 if not ready in time
  local _
  for _ in $(seq 1 300); do curl -fsS --max-time 1 "$BASE_URL/readyz" >/dev/null 2>&1 && return 0; alive "$SERVER_PID" || return 1; sleep 0.1; done
  return 1
}
stop_server() {
  if [ -n "${SERVER_PID:-}" ] && kill -0 "$SERVER_PID" 2>/dev/null; then kill "$SERVER_PID" 2>/dev/null || true; fi
  [ -n "${SERVER_PID:-}" ] && wait "$SERVER_PID" 2>/dev/null || true
  SERVER_PID=""
}

# --- consumers: SINK_PIDS[n] is consumer n (1..3), port BASE_PORT+n -----------------
declare -A SINK_PIDS=()
start_sink() {   # start_sink <n>
  local n="$1" cpu="${SINK_CPU_LIST[$(( $1 - 1 ))]}"
  # shellcheck disable=SC2086
  ( cd "$SINK_DIR" && exec env KAFKA_BROKERS="$K_BROKERS" CONSUMER_TOPIC="$TOPIC" CONSUMER_GROUP_ID="$GROUP" CONSUMER_ASSIGNOR=roundRobin \
      METRICS_PORT="$((BASE_PORT+n))" KAFKA_CLIENT_ID="c3-sink-$n" $SINK_ENV \
      taskset -c "$cpu" node --env-file=.env dist/main.js ) >>"$CAP/r$rep.sink$n.out" 2>&1 &
  SINK_PIDS[$n]=$!
}
wait_assigned() {   # wait_assigned <n>: consumer n has had its first assignment. Returns 1 on timeout or death.
  local n="$1" i
  for i in $(seq 1 $((JOIN_TIMEOUT_S*10))); do
    [ "$(smetric "$n" ep_consumer_rebalances_total)" -ge 1 ] && return 0
    alive "${SINK_PIDS[$n]}" || return 1; sleep 0.1
  done
  return 1
}
start_sinks() {
  local n
  for n in $(seq 1 "$N_SINKS"); do start_sink "$n"; done
  for n in $(seq 1 "$N_SINKS"); do wait_assigned "$n" || die "consumer $n did not join (see $CAP/r$rep.sink$n.out)"; done
}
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

# --- admin-api and outbox-relay --------------------------------------------------------
ADMIN_PID=""; RELAY_PID=""
start_admin() {
  # shellcheck disable=SC2086
  ( cd "$ADMIN_DIR" && exec env PORT="$ADMIN_PORT" ADMIN_API_KEY="$ADMIN_KEY" CONFIG_TOPIC="$CFG_TOPIC" OUTBOX_NOTIFY=true \
      taskset -c "$ADMIN_CPUS" node --env-file=.env dist/main.js ) >>"$CAP/r$rep.admin.out" 2>&1 &
  ADMIN_PID=$!
  local _
  for _ in $(seq 1 300); do curl -fsS --max-time 1 "$ADMIN_URL/readyz" >/dev/null 2>&1 && return 0; alive "$ADMIN_PID" || break; sleep 0.1; done
  die "admin-api not ready (see $CAP/r$rep.admin.out)"
}
start_relay() {
  # shellcheck disable=SC2086
  ( cd "$RELAY_DIR" && exec env PORT="$RELAY_PORT" KAFKA_BROKERS="$K_BROKERS" RELAY_TOPICS="$CFG_TOPIC" $RELAY_ENV \
      taskset -c "$ADMIN_CPUS" node --env-file=.env dist/main.js ) >>"$CAP/r$rep.relay.out" 2>&1 &
  RELAY_PID=$!
}
wait_relay_leader() {   # the relay is up AND holds the advisory lock (it is the active one). Returns 1 on timeout or death.
  local _
  for _ in $(seq 1 600); do
    [ "$(msum "$RELAY_PORT" ep_outbox_relay_is_leader)" = 1 ] && return 0
    alive "$RELAY_PID" || return 1; sleep 0.1
  done
  return 1
}
stop_pid() { local p="${1:-}"; [ -n "$p" ] || return 0; kill -TERM "$p" 2>/dev/null || true; for _ in $(seq 1 50); do alive "$p" || break; sleep 0.1; done; kill -KILL "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; }
stop_admin_relay() { stop_pid "$RELAY_PID"; stop_pid "$ADMIN_PID"; RELAY_PID=""; ADMIN_PID=""; }

K6_PID=""
cleanup() { [ -n "$K6_PID" ] && kill "$K6_PID" 2>/dev/null; stop_sinks; stop_server; stop_admin_relay; restore_pinning; }
trap cleanup EXIT

record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }

# Lag of the events group (committed offsets vs log end). Columns of kafka-consumer-groups --describe:
# GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG ...  A partition with no committed offset shows "-": skipped.
group_lag() { kg --describe --group "$GROUP" 2>/dev/null | awk -v t="$TOPIC" '$2==t && $6 ~ /^[0-9]+$/ {l+=$6; p++} END{print l+0, p+0}'; }
unpublished() { pgq "select count(*) from outbox where topic = '$CFG_TOPIC' and published_at is null" | tr -d ' '; }
outbox_max_id() { pgq "select coalesce(max(id), 0) from outbox where topic = '$CFG_TOPIC'" | tr -d ' '; }
drain() {   # wait until the events group's lag is 0 and the config outbox is empty; prints seconds or NA
  local t0 i lag parts
  t0=$(now)
  for i in $(seq 1 "$DRAIN_TIMEOUT_S"); do
    read -r lag parts < <(group_lag) || { lag=-1; parts=0; }
    if [ "${parts:-0}" -ge "$PARTITIONS" ] && [ "${lag:--1}" = 0 ] && [ "$(unpublished)" = 0 ]; then since "$t0"; return 0; fi
    sleep 1
  done
  echo NA; return 1
}

# Counters of the cell: a before/after delta per process. A process restarted during the cell starts its counters
# from 0, so for it the "before" is 0 (its counts before the crash are not in the delta; for the duplicate counters
# that is fine: a duplicate is processed AFTER the restart, not before the crash).
declare -A B=() BPID=()
sink_delta() {   # sink_delta <metric> [filter]: sum over the 3 sinks of (after - before)
  local n s=0 a b
  for n in $(seq 1 "$N_SINKS"); do
    a=$(smetric "$n" "$1" "${2:-}"); b=${B["s$n|$1|${2:-}"]:-0}
    [ "${BPID[s$n]:-}" = "${SINK_PIDS[$n]}" ] || b=0
    s=$(( s + a - b ))
  done
  echo "$s"
}
sink_snap() { local n m; for n in $(seq 1 "$N_SINKS"); do BPID[s$n]="${SINK_PIDS[$n]}"; for m in "$@"; do B["s$n|${m%%|*}|${m#*|}"]=$(smetric "$n" "${m%%|*}" "${m#*|}"); done; done; }
SINK_COUNTERS=("ep_sink_duplicates_total|cause=\"reprocessed\"" "ep_sink_duplicates_total|cause=\"redelivered\"" "ep_sink_reprocessed_messages_total|" "ep_sink_conflicting_duplicates_total|")
relay_republished() { msum "$RELAY_PORT" ep_outbox_republished_total; }

# The config lane audit: the outbox rows created in this cell (id in (lo, hi]) against the copies of their event_id on
# the config topic. The topic is read from the beginning (it only holds this repeat's changes) with only the headers
# printed (the value is Avro bytes); every line has event_id:<uuid>,version:<n>,...
config_audit() {   # config_audit <lo> <hi> -> "rows unpublished attempts_gt1 on_topic dups lost"
  local lo="$1" hi="$2" ids topic
  ids="$CAP/r$rep.cfg-ids.txt"; topic="$CAP/r$rep.cfg-topic.txt"
  pgq "select headers->>'event_id' from outbox where topic = '$CFG_TOPIC' and id > $lo and id <= $hi" >"$ids" || true
  timeout 60 docker exec "$(live_broker)" /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server "$BOOTSTRAP_INT" \
      --topic "$CFG_TOPIC" --from-beginning --timeout-ms 8000 \
      --property print.headers=true --property print.key=false --property print.value=false 2>/dev/null \
    | grep -o 'event_id:[0-9a-f-]*' | cut -d: -f2 >"$topic" || true
  local rows unpub agt1
  rows=$(pgq "select count(*) from outbox where topic = '$CFG_TOPIC' and id > $lo and id <= $hi" | tr -d ' ')
  unpub=$(pgq "select count(*) from outbox where topic = '$CFG_TOPIC' and id > $lo and id <= $hi and published_at is null" | tr -d ' ')
  agt1=$(pgq "select count(*) from outbox where topic = '$CFG_TOPIC' and id > $lo and id <= $hi and attempts > 1" | tr -d ' ')
  # awk: first file = how often each event_id is on the topic; second file = the ids of this cell.
  #   on_topic = cell ids seen at least once, dups = extra copies of cell ids, lost = cell ids never seen.
  awk 'NR==FNR {c[$1]++; next} $1!="" {if ($1 in c) {on++; d += c[$1]-1} else lost++} END{printf "%d %d %d", on, d, lost}' "$topic" "$ids" \
    | { read -r on d lost; echo "$rows $unpub $agt1 $on $d $lost"; }
}

# ---- 5. Crash and recovery of one cell ------------------------------------------------
# Sets: CRASHED (yes/no), CRASH_ROWS (rows in the chunk/batch at the crash, from the fault line), DOWN_S (kill ->
# the replacement is working: api /readyz, sink assigned, relay leader), CAUGHT_S (kill -> back to normal: events lag
# <= LAG_OK, or the outbox <= CONFIG_RATE unpublished rows; for the API it is read from the client side later),
# MAX_LAG (highest events lag seen while recovering). T_KILL = epoch of the kill (also in runs.tsv).
crash_and_recover() {   # crash_and_recover <point> <cell start epoch>
  local p="$1" t0="$2" comp pid log port t_arm deadline lag parts unp
  comp=$(component "$p"); CRASHED=no; CRASH_ROWS=NA; DOWN_S=NA; CAUGHT_S=NA; MAX_LAG=NA; T_KILL=NA
  case "$comp" in
    api)      pid="$SERVER_PID"; log="$CAP/r$rep.server.out";;
    consumer) pid="${SINK_PIDS[1]}"; log="$CAP/r$rep.sink1.out"; port=$((BASE_PORT+1));;
    relay)    pid="$RELAY_PID"; log="$CAP/r$rep.relay.out"; port=$RELAY_PORT;;
  esac
  local log0; log0=$(wc -c <"$log")             # only the log written after this point is searched for the fault line
  # Arm. api: it was started armed (@CRASH_HIT), nothing to do, and it is watched from now on (the Nth hit comes
  # about CRASH_AT_S in; its exact time is the kill time measured below). consumer/relay: wait until CRASH_AT_S, then POST.
  if [ "$comp" != api ]; then
    t_arm=$(awk -v a="$t0" -v b="$CRASH_AT_S" 'BEGIN{printf "%.3f", a+b}')
    while awk -v a="$(now)" -v b="$t_arm" 'BEGIN{exit !(a<b)}'; do sleep 0.2; done
    curl -fsS --max-time 2 -X POST -H 'content-type: application/json' -d "{\"faults\":\"$p\"}" "localhost:$port/debug/faults" >/dev/null \
      || { echo "!! could not arm $p on :$port"; return 0; }
  fi
  echo "  armed $p at +$(since "$t0")s"
  # Wait for the process to die (api: CRASH_AT_S + CRASH_WAIT_S from the cell start, because it was armed at start).
  local wait_s="$CRASH_WAIT_S"; [ "$comp" = api ] && wait_s=$(( CRASH_AT_S + CRASH_WAIT_S ))
  deadline=$(awk -v a="$(now)" -v b="$wait_s" 'BEGIN{printf "%.3f", a+b}')
  while alive "$pid"; do
    awk -v a="$(now)" -v b="$deadline" 'BEGIN{exit !(a>b)}' && { echo "!! $p did not fire within ${wait_s}s"; [ "$comp" != api ] && curl -fsS -X DELETE "localhost:$port/debug/faults" >/dev/null 2>&1; return 0; }
    sleep 0.05
  done
  T_KILL=$(now); wait "$pid" 2>/dev/null || true   # reap it
  # The fault injector writes one line before the SIGKILL: "[fault] CRASH_AT=<point> ... rows=<n>". Without it, the
  # process died for another reason and the cell does not count.
  local line; line=$(tail -c +"$((log0+1))" "$log" | grep -m1 "\[fault\] CRASH_AT=$p" || true)
  [ -n "$line" ] && CRASHED=yes && CRASH_ROWS=$(grep -o 'rows=[0-9a-z/]*' <<<"$line" | cut -d= -f2)
  echo "  $p fired at +$(since "$t0" "$T_KILL")s (fault line: ${CRASHED}, rows=${CRASH_ROWS}); restarting"
  # Restart without the fault, like a supervisor (systemd, Kubernetes) would. Nothing waits before the restart.
  case "$comp" in
    api)
      start_server; wait_server_ready && DOWN_S=$(since "$T_KILL") || echo "!! api not ready after the restart"
      ;;
    consumer)
      start_sink 1; wait_assigned 1 && DOWN_S=$(since "$T_KILL") || echo "!! consumer 1 did not rejoin"
      MAX_LAG=0
      while awk -v a="$(since "$T_KILL")" -v b="$RECOVER_TIMEOUT_S" 'BEGIN{exit !(a<b)}'; do
        read -r lag parts < <(group_lag) || { lag=-1; parts=0; }
        [ "${lag:--1}" -gt "$MAX_LAG" ] 2>/dev/null && MAX_LAG=$lag
        if [ "$DOWN_S" != NA ] && [ "${parts:-0}" -ge "$PARTITIONS" ] && [ "${lag:--1}" -ge 0 ] && [ "$lag" -le "$LAG_OK" ]; then CAUGHT_S=$(since "$T_KILL"); break; fi
        sleep 0.5
      done
      ;;
    relay)
      start_relay; wait_relay_leader && DOWN_S=$(since "$T_KILL") || echo "!! relay not leader after the restart"
      while awk -v a="$(since "$T_KILL")" -v b="$RECOVER_TIMEOUT_S" 'BEGIN{exit !(a<b)}'; do
        unp=$(unpublished)
        if [ "$DOWN_S" != NA ] && [ "${unp:-999999}" -le "$CONFIG_RATE" ]; then CAUGHT_S=$(since "$T_KILL"); break; fi
        sleep 0.5
      done
      ;;
  esac
  echo "  down ${DOWN_S}s, caught up ${CAUGHT_S}s after the kill (max lag $MAX_LAG)"
}

run_k6() {   # run_k6 <testid> <point>   (extra env names are forwarded to k6 by runner.sh)
  ( cd "$RUNNER_DIR" && env RESULTS_ROOT="$HERE/results" RESULTS_NAME="$RESULTS_NAME" LABEL="$1" SCRIPT="stage-3/C3/script.js" \
      RUN_ID="$rid" POINT="$2" N_EVENTS="$N_EVENTS" RATE="$RATE" DURATION="${DURATION_S}s" RETRY_MAX_S="$RETRY_MAX_S" \
      CONFIG_RATE="$CONFIG_RATE" CONFIG_TENANTS="$CFG_TENANTS" ADMIN_URL="$ADMIN_URL" ADMIN_KEY="$ADMIN_KEY" PHASE=measured \
      API_KEY="$API_KEY" BASE_URL="$BASE_URL" ROUTE="/healthz" ./runner.sh ) >>"$CAP/$1.k6.out" 2>&1
}

# ---- 6. One cell ------------------------------------------------------------------
one_cell() {   # one_cell <point>
  local p="$1" comp testid t0 t1 st=ok j k6json drain_s kafka0 kafka1 lo hi cfg v
  comp=$(component "$p"); rid=$(run_id "$rep" "$p"); testid="c3-r${rep}-$(short "$p")"
  echo; echo "== repeat $rep  $p  ($testid, RUN_ID $rid) =="
  # api cells: a fresh API process armed at the Nth hit (the hit counter starts at 0 in a new process).
  if [ "$comp" = api ]; then start_server "$p@$CRASH_HIT"; wait_server_ready || die "armed api not ready (see $CAP/r$rep.server.out)"; fi
  sink_snap "${SINK_COUNTERS[@]}"
  local rep0; rep0=$(relay_republished); local rpid0="$RELAY_PID"
  kafka0=$(end_offsets "$TOPIC"); lo=$(outbox_max_id)
  t0=$(now)
  run_k6 "$testid" "$p" & K6_PID=$!
  crash_and_recover "$p" "$t0"
  wait "$K6_PID" || { st=K6_FAILED; echo "!! k6 failed (dropped iterations or a threshold?) - see $CAP/$testid.k6.out"; }
  K6_PID=""
  [ "$CRASHED" = yes ] || st=NO_CRASH
  drain_s=$(drain) || { st=DRAIN_TIMEOUT; echo "!! not drained in ${DRAIN_TIMEOUT_S}s"; }
  t1=$(now)
  kafka1=$(end_offsets "$TOPIC"); hi=$(outbox_max_id)
  record "$testid" "$p" "${t0%.*}" "${t1%.*}" "$st"
  [ "$T_KILL" != NA ] && record "$testid-kill" "$p" "${T_KILL%.*}" "${T_KILL%.*}" "$CRASHED"

  # The client's view (k6 lap JSON, written by runner.sh with --summary-export).
  j=$(find "$OUT" -name "${testid}_*-lap.json" 2>/dev/null | sort | tail -1)
  kv() { [ -n "$j" ] && jq -r "(.metrics[\"$1\"].$2 // .metrics[\"$1\"].values.$2 // 0)" "$j" 2>/dev/null || echo NA; }
  local sent ok replayed retried gave rec_max rec_p95 cfg_puts drops
  sent=$(kv c3_sent count); ok=$(kv resp_202 count); replayed=$(kv c3_replayed count); retried=$(kv c3_retried count)
  gave=$(kv c3_gave_up count); rec_max=$(kv c3_recover_ms max); rec_p95=$(kv c3_recover_ms '"p(95)"'); cfg_puts=$(kv c3_config_put count)
  drops=$(kv dropped_iterations count)
  # For the API the restart is only half of the recovery: a key stranded "in progress" answers 409 until its inflight
  # TTL frees it. So "caught up" for the API = the slowest event's time to 202 (the client's view).
  [ "$comp" = api ] && [ "$rec_max" != NA ] && CAUGHT_S=$(awk -v m="$rec_max" 'BEGIN{printf "%.1f", m/1000}')

  # Events lane audit.
  v=$(pgfile audit.sql -v tenant="$TENANT" -v lo="$(LO "$rid")" -v hi="$(HI "$rid")" -v n="$N_EVENTS") || { v=""; st=SQL_FAILED; }
  [ -n "$v" ] || v=$(printf 'NA\t%.0s' 1 2 3 4 5 6)NA
  local added=$(( kafka1 - kafka0 )) dup_prod
  dup_prod=$(( added - ${sent/NA/0} ))           # Kafka records beyond one per event = duplicates produced by the API
  # Config lane audit.
  cfg=$(config_audit "$lo" "$hi")
  local rep1; rep1=$(relay_republished); [ "$rpid0" = "$RELAY_PID" ] || rep0=0

  printf '%s\t' "$testid" "$rep" "$p" "$comp" "${t0%.*}" "${t1%.*}" "$st" "$CRASHED" "$CRASH_ROWS" \
    "$sent" "$ok" "$replayed" "$retried" "$gave" "$drops" "$added" "$dup_prod" \
    "$(sink_delta ep_sink_duplicates_total 'cause="redelivered"')" "$(sink_delta ep_sink_duplicates_total 'cause="reprocessed"')" \
    "$(sink_delta ep_sink_reprocessed_messages_total)" "$(sink_delta ep_sink_conflicting_duplicates_total)" >>"$CRASH_TSV"
  printf '%s\t' "$v" >>"$CRASH_TSV"
  printf '%s\t' $cfg "$cfg_puts" "$(( rep1 - rep0 ))" "$DOWN_S" "$CAUGHT_S" "$rec_p95" "$rec_max" "$MAX_LAG" >>"$CRASH_TSV"
  printf '%s\n' "$drain_s" >>"$CRASH_TSV"
  echo "  events: sent=$sent ok=$ok replayed=$replayed retried=$retried gave_up=$gave | kafka +$added (dup produced $dup_prod)"
  echo "  audit (rows distinct_n stored_twice missing extra pipe_p99 pipe_max): $(tr '\t' ' ' <<<"$v")"
  echo "  config (rows unpublished attempts>1 on_topic dups lost): $cfg  puts=$cfg_puts republished=$(( rep1 - rep0 ))  [$st]"

  if [ -n "$j" ]; then
    python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase measured --rate "$RATE" --var "point=$p" \
      --extra "repeat=$rep" --extra "crashed=$CRASHED" --rows "$(cut -f1 <<<"$v" | sed 's/NA/0/')" \
      --ok-code 202 --fail-code 503 --out "$SUMMARY" || echo "WARN: analyze.py failed for $testid" >&2
  fi
  echo "=== $testid $(date -Is): redis dbsize $(redis dbsize | tr -d '\r')" >>"$CAP/redis.txt"
  sleep "$GAP_S"
}

# ---- 7. Main ------------------------------------------------------------------
preflight
mkdir -p "$CAP"
{
  echo "experiment: C3   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo n/a) $(git -C "$REPO" status --porcelain 2>/dev/null | wc -l) dirty files"
  echo "kernel: $(uname -r)   node: $(node -v 2>/dev/null)   k6: $(k6 version 2>/dev/null | head -1)"
  echo "settings: RATE=$RATE SEND_S=$SEND_S N_EVENTS=$N_EVENTS CRASH_AT_S=$CRASH_AT_S (api hit $CRASH_HIT) CONFIG_RATE=$CONFIG_RATE tenants=$CONFIG_TENANTS_N REPEATS=$REPEATS BATCH=$BATCH PARTITIONS=$PARTITIONS"
  echo "settings: IDEM_INFLIGHT_TTL_S=$IDEM_INFLIGHT_TTL_S RETRY_MAX_S=$RETRY_MAX_S LAG_OK=$LAG_OK session/heartbeat/rebalance ms=$SESSION_TIMEOUT_MS/$HEARTBEAT_MS/$REBALANCE_TIMEOUT_MS"
  echo "points: $POINTS"
  echo "pinning: api $SERVER_CPUS | sinks ${SINK_CPU_LIST[*]} | brokers $KAFKA_CPUS | k6 $K6_CPUS | monitoring/pg/redis $MON_CPUS | admin-api/relay $ADMIN_CPUS"
  echo "api env: $API_ENV"
  echo "sink env: $SINK_ENV"
  echo "relay env: $RELAY_ENV"
  echo "postgres: $(pgq 'show server_version' | tr -d ' ')"
  echo "invocation: $INVOCATION (RUN_ID = c3 + repeat + point number + this)"
} >"$OUT/env.txt"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
[ -f "$CRASH_TSV" ] || printf '%s\n' "testid	repeat	point	component	start_epoch	end_epoch	status	crashed	crash_rows	sent	accepted	replayed	retried	gave_up	dropped	kafka_added	dup_produced	sink_dup_redelivered	sink_dup_reprocessed	reprocessed_msgs	conflicts	rows	distinct_n	stored_twice	missing	extra	pipe_p99_s	pipe_max_s	cfg_rows	cfg_unpublished	cfg_attempts_gt1	cfg_on_topic	cfg_dups	cfg_lost	cfg_puts	relay_republished	down_s	caught_s	client_recover_p95_ms	client_recover_max_ms	max_lag	drain_s" >"$CRASH_TSV"

# The config tenants must exist (tenant_config references tenants). ON CONFLICT: re-runs reuse them.
pgq "insert into tenants (tenant_id, name) select 'c3-cfg-' || g, 'C3 config tenant ' || g from generate_series(1, $CONFIG_TENANTS_N) g on conflict do nothing" >/dev/null

for c in $KAFKA_CONTAINERS; do pin_container "$c" "$KAFKA_CPUS"; done
for c in $MON_CONTAINERS; do pin_container "$c" "$MON_CPUS"; done

for rep in $(seq 1 "$REPEATS"); do
  TOPIC="c3-events-r$rep"; CFG_TOPIC="c3-config-r$rep"; GROUP="c3-r$rep-$(date +%s)"
  echo; echo "######## repeat $rep: topics $TOPIC + $CFG_TOPIC, group $GROUP, points: $(rotated "$rep") ########"
  stop_sinks; stop_server; stop_admin_relay
  for c in $KAFKA_CONTAINERS; do for _ in $(seq 1 60); do [ "$(docker inspect -f '{{.State.Health.Status}}' "$c")" = healthy ] && break; sleep 1; done; done
  recreate_topic "$TOPIC"; recreate_topic "$CFG_TOPIC"
  start_server; wait_server_ready || die "ingest-api not ready (see $CAP/r$rep.server.out)"
  start_sinks
  start_admin
  start_relay; wait_relay_leader || die "outbox-relay never became the active relay (see $CAP/r$rep.relay.out)"
  for p in $(rotated "$rep"); do one_cell "$p"; done
  stop_sinks; stop_server; stop_admin_relay
  kt --delete --topic "$TOPIC" >/dev/null 2>&1 || true
  kt --delete --topic "$CFG_TOPIC" >/dev/null 2>&1 || true
done

echo; echo "== crash matrix ($CRASH_TSV) =="
cut -f3,7-9,12,13,14,17-19,24,25,33,34,37,38 "$CRASH_TSV" | column -t -s $'\t' 2>/dev/null || cat "$CRASH_TSV"
# The headline check of the hypothesis: stored_twice and missing (events) and cfg_lost (config) must be 0 in every cell.
echo; echo "== cells with something stored twice or lost (must be none): $(awk -F'\t' 'NR>1 && ($24!=0 || $25!=0 || $34!=0) {n++} END{print n+0}' "$CRASH_TSV")"
echo; echo "== k6 passes ($SUMMARY) =="; python3 "$ANALYZE" table "$SUMMARY" 2>/dev/null || echo "(no summary rows)"
echo; echo "Done. Zoom Grafana to the times in $RUNS_TSV (epoch seconds; the -kill rows are the crash instants)."
