#!/usr/bin/env bash
# C1: Triple replay
# ONE command runs everything:
#     ./run.sh            3 repeats x 7 steps (5 k6 passes + 2 offset resets), about 12 min per repeat, about 36 min in total
#
# What one repeat does (a fresh topic, a fresh consumer group, a fresh RUN_ID so nothing is shared with other repeats):
#   P1 first              k6 sends N_EVENTS new events through the ingest-api (idempotency ON)
#   P2 api-replay         the SAME events again (same event_id, same body). The API should answer from Redis and produce nothing
#   P3 api-replay         and a third time
#   R1 offset-reset       stop the 3 consumer-sinks, move the group back to the earliest offset, start them again.
#                         They read all N_EVENTS records again; ON CONFLICT (tenant_id, event_id) DO NOTHING should absorb them
#   R2 offset-reset       the same again
#   P4 api-replay-noidem  restart the API with IDEM_ENABLED=false and send the same events: this time they reach Kafka,
#                         and only the sink is left to stop them
#   P5 api-replay-noidem  and once more
# After every step: wait until the group's lag is 0, then read every counter (API, sinks, Kafka end offsets, rows in Postgres)
# and write one line to steps.tsv. The k6 passes also get one line in summary.tsv (shared analyze.py).
#
# Usage:  DRY_RUN=1 ./run.sh                                                    print the plan, run nothing
#         N_EVENTS=5000 RATE=500 REPEATS=1 RESULTS_NAME=c1-trial ./run.sh       small trial (never quote its numbers)
#
# Env knobs: N_EVENTS, RATE, STEPS, REPEATS, BATCH, RESULTS_NAME, PARTITIONS, DRAIN_TIMEOUT_S, GAP_S, DRY_RUN (see README).
set -euo pipefail

# ---- 1. Settings (override from the environment) ------------------------------
N_EVENTS="${N_EVENTS:-100000}"                  # distinct events of one repeat; every pass sends exactly these
RATE="${RATE:-1000}"                            # req/s of every pass
# RATE x DURATION must cover N_EVENTS: 2 s more than needed, the extra iterations send nothing (see script.js)
DURATION_S="${DURATION_S:-$(( (N_EVENTS + RATE - 1) / RATE + 2 ))}"
DURATION="${DURATION_S}s"
STEPS="${STEPS:-first api-replay api-replay offset-reset offset-reset api-replay-noidem api-replay-noidem}"
REPEATS="${REPEATS:-3}"
RESULTS_NAME="${RESULTS_NAME:-c1-triple-replay}"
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
# Pinning (same as K8/K9): server 0,6 | consumer-sinks 1 and 7 (the 3rd one shares cpu 1) | brokers 2,8,3,9 | k6 4,10 |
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
TENANT="c1-t1"; API_KEY="c1key"

# The API settings (only IDEM_ENABLED changes between steps). Same producer settings as Stage 2: acks=all, idempotent producer.
API_ENV="KAFKA_ACKS=-1 KAFKA_IDEMPOTENT=true KAFKA_COMPRESSION=none KAFKA_LINGER_MS=0 BATCH_MAX_MESSAGES=500 BATCH_MAX_WAIT_MS=5 BATCH_MAX_BYTES=900000 BATCH_MAX_IN_FLIGHT=1 KAFKA_KEY_MODE=event IDEM_TTL_S=3600"
# The consumer-sink settings. SINK_DEDUP=true: INSERT ... ON CONFLICT (tenant_id, event_id) DO NOTHING into events, the real sink.
# No artificial delay: the drain time after a reset is the real cost of reading and rejecting N_EVENTS duplicates.
SINK_ENV="CONSUMER_FROM_BEGINNING=true CONSUMER_PARTITIONS_CONCURRENTLY=2 CONSUMER_MAX_BATCH_SIZE=$BATCH SINK_MAX_ROWS=$BATCH PG_POOL_MAX=6 LAG_POLL_MS=1000 LOG_ENABLED=true CONSUMER_SESSION_TIMEOUT_MS=$SESSION_TIMEOUT_MS CONSUMER_HEARTBEAT_INTERVAL_MS=$HEARTBEAT_MS CONSUMER_REBALANCE_TIMEOUT_MS=$REBALANCE_TIMEOUT_MS SINK_DEDUP=true"
# Anything of my shell that could change a run is removed (node --env-file .env does not override variables that are already set).
for k in KAFKA_ACKS KAFKA_IDEMPOTENT KAFKA_COMPRESSION KAFKA_LINGER_MS BATCH_MAX_MESSAGES BATCH_MAX_WAIT_MS BATCH_MAX_BYTES BATCH_MAX_IN_FLIGHT BATCH_MAX_QUEUE KAFKA_TOPIC KAFKA_KEY_MODE API_KEYS \
         IDEM_ENABLED IDEM_TTL_S IDEM_INFLIGHT_TTL_S IDEM_FAILURE_POLICY IDEM_KEY_PREFIX \
         CONSUMER_TOPIC CONSUMER_GROUP_ID CONSUMER_FROM_BEGINNING CONSUMER_ASSIGNOR CONSUMER_PARTITIONS_CONCURRENTLY CONSUMER_MAX_BATCH_SIZE \
         CONSUMER_SESSION_TIMEOUT_MS CONSUMER_HEARTBEAT_INTERVAL_MS CONSUMER_REBALANCE_TIMEOUT_MS SINK_MAX_ROWS SINK_PROCESSING_DELAY_MS \
         SINK_PROCESSING_DELAY_CHUNKS SINK_PROCESSING_DELAY_SKIP_CHUNKS SINK_DEDUP SINK_NODEDUP_TABLE \
         CRASH_AT CRASH_AFTER_BATCHES DEBUG_FAULTS FAULTS PG_POOL_MAX LAG_POLL_MS METRICS_PORT KAFKA_CLIENT_ID KAFKA_HEALTH_MIN_ISR; do unset "$k" || true; done

for s in $STEPS; do case "$s" in first|api-replay|api-replay-noidem|offset-reset) ;; *) echo "ERROR: unknown step '$s'" >&2; exit 1;; esac; done
[ "${STEPS%% *}" = first ] || { echo "ERROR: STEPS must start with 'first' (the other steps replay what it stored)" >&2; exit 1; }

# RUN_ID of a repeat: 8 hex chars = c1 + repeat (1 hex) + 5 hex of this invocation's start time. It is the first block of
# every event_id, so a repeat (or a second run of this script within the 1 h idempotency TTL) never meets keys of another one.
INVOCATION="$(printf '%05x' $(( $(date +%s) & 0xfffff )))"
run_id() { printf 'c1%01x%s' "$1" "$INVOCATION"; }

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"      # loadtests/k6/stage-3/C1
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
n_steps=$(wc -w <<<"$STEPS"); n_k6=$(tr ' ' '\n' <<<"$STEPS" | grep -vc '^offset-reset$' || true); n_reset=$(( n_steps - n_k6 ))
# rough time: a pass = DURATION + ~10 s drain + GAP; a reset = ~45 s (leave, reset, rejoin, re-read); + ~30 s topic + API starts
per_rep=$(( n_k6*(DURATION_S+10+GAP_S) + n_reset*(45+GAP_S) + 30 ))
echo "== C1: $REPEATS repeats x $n_steps steps ($n_k6 k6 passes of $N_EVENTS events at $RATE req/s for $DURATION, $n_reset offset resets) =="
echo "== expected total time: about $(( REPEATS*per_rep/60 )) min; results in $OUT =="
if [ "$DRY_RUN" = 1 ]; then
  echo "  API:   KAFKA_BROKERS=$K_BROKERS KAFKA_TOPIC=c1-events-r<n> API_KEYS=$API_KEY:$TENANT IDEM_ENABLED=<true|false> $API_ENV"
  echo "         taskset -c $SERVER_CPUS node --env-file=.env dist/main.js   (in services/ingest-api)"
  echo "  sinks: $N_SINKS x consumer-sink on cpus ${SINK_CPU_LIST[*]}, ports $((BASE_PORT+1))..$((BASE_PORT+N_SINKS)), group c1-r<n>-<epoch>, $SINK_ENV"
  echo "  k6:    pinned to $K6_CPUS, via loadtests/k6/runner.sh (SCRIPT=stage-3/C1/script.js)"
  echo "  pinning: brokers -> $KAFKA_CPUS, monitoring/Postgres/Redis -> $MON_CPUS (docker update, restored at exit)"
  for rep in $(seq 1 "$REPEATS"); do
    i=0
    for s in $STEPS; do
      i=$((i+1))
      case "$s" in
        offset-reset) echo "  repeat $rep step $i: $s  (stop sinks, reset group c1-r$rep-* to earliest, restart, wait lag 0)";;
        *) echo "  repeat $rep step $i: $s  (k6 $N_EVENTS events, RUN_ID $(run_id "$rep"), IDEM_ENABLED=$([ "$s" = api-replay-noidem ] && echo false || echo true))";;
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
  pgq "select 1" >/dev/null || die "cannot run psql in container $PG_CONTAINER"
  pgq "select 1 from information_schema.tables where table_name='sink_offsets'" | grep -q 1 || die "table sink_offsets missing: run the migrations (pnpm --filter @eventpulse/consumer-sink migrate:up)"
  [ "$(redis ping 2>/dev/null | tr -d '\r')" = PONG ] || die "redis-cli ping in $REDIS_CONTAINER failed (the API's idempotency store)"
  local p
  for p in "$BASE_PORT" $(seq $((BASE_PORT+1)) $((BASE_PORT+N_SINKS))); do
    ss -ltn "sport = :$p" | grep -q LISTEN && die "something already listens on :$p (an old ingest-api or consumer-sink?). Stop it first"
  done
  [ -f "$SINK_DIR/dist/main.js" ] || die "$SINK_DIR/dist/main.js missing: run 'pnpm --filter @eventpulse/consumer-sink build'"
  grep -rq "ep_sink_duplicates_total" "$SINK_DIR/dist" || die "consumer-sink dist has no ep_sink_duplicates_total: rebuild it"
  [ -f "$SINK_DIR/.env" ] || die "$SINK_DIR/.env missing"
  [ -f "$API_DIR/dist/main.js" ] || die "$API_DIR/dist/main.js missing: run 'pnpm --filter @eventpulse/ingest-api build'"
  grep -q "IDEM_ENABLED" "$API_DIR/dist/config.js" || die "ingest-api dist has no IDEM_ENABLED: rebuild it"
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
SERVER_PID=""; API_IDEM=""
start_server() {   # start_server <true|false>   (IDEM_ENABLED)
  stop_server
  # shellcheck disable=SC2086
  ( cd "$API_DIR" && exec env KAFKA_BROKERS="$K_BROKERS" KAFKA_TOPIC="$TOPIC" API_KEYS="$API_KEY:$TENANT" IDEM_ENABLED="$1" $API_ENV \
      taskset -c "$SERVER_CPUS" node --env-file=.env dist/main.js ) >>"$CAP/r$rep.server.out" 2>&1 &
  SERVER_PID=$!; API_IDEM="$1"
  local _
  for _ in $(seq 1 30); do curl -fsS --max-time 1 "$BASE_URL/healthz" >/dev/null 2>&1 && break; sleep 1; done
  for _ in $(seq 1 20); do curl -fsS --max-time 2 "$BASE_URL/readyz" >/dev/null 2>&1 && return 0; sleep 1; done
  die "ingest-api not ready (see $CAP/r$rep.server.out)"
}
stop_server() {
  if [ -n "${SERVER_PID:-}" ] && kill -0 "$SERVER_PID" 2>/dev/null; then kill "$SERVER_PID" 2>/dev/null || true; wait "$SERVER_PID" 2>/dev/null || true; fi
  SERVER_PID=""; API_IDEM=""
}

# --- consumers: SINK_PIDS[n] is consumer n (1..3), port BASE_PORT+n -----------------
declare -A SINK_PIDS=()
start_sink() {   # start_sink <n>
  local n="$1" cpu="${SINK_CPU_LIST[$(( $1 - 1 ))]}"
  # shellcheck disable=SC2086
  ( cd "$SINK_DIR" && exec env KAFKA_BROKERS="$K_BROKERS" CONSUMER_TOPIC="$TOPIC" CONSUMER_GROUP_ID="$GROUP" CONSUMER_ASSIGNOR=roundRobin \
      METRICS_PORT="$((BASE_PORT+n))" KAFKA_CLIENT_ID="c1-sink-$n" $SINK_ENV \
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
# The group must be Empty (no live member) before kafka-consumer-groups lets me reset its offsets.
wait_group_empty() {
  local i st
  for i in $(seq 1 60); do
    st=$(kg --describe --group "$GROUP" --state 2>/dev/null | awk 'NR>1 && NF {print $(NF-1)}' | tail -1)
    [ "$st" = Empty ] && return 0; sleep 1
  done
  die "group $GROUP is still not Empty after 60 s (state '$st')"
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

# All the counters of one step. A process that was (re)started for this step starts at 0, so its "before" is 0.
COUNTERS="idem_new idem_replayed idem_disabled acked inserted attempted dup_reprocessed dup_redelivered dup_unknown reproc_msgs conflicts"
declare -A B=() A=()
snap() {   # snap <array name> <api: 1 read | 0 zero> <sinks: 1 read | 0 zero>
  local -n S="$1"
  if [ "$2" = 1 ]; then
    S[idem_new]=$(api_sum ep_idem_requests_total 'result="new"')
    S[idem_replayed]=$(api_sum ep_idem_requests_total 'result="replayed"')
    S[idem_disabled]=$(api_sum ep_idem_requests_total 'result="disabled"')
    S[acked]=$(api_sum ep_kafka_messages_acked_total)
  else S[idem_new]=0; S[idem_replayed]=0; S[idem_disabled]=0; S[acked]=0; fi
  if [ "$3" = 1 ]; then
    S[inserted]=$(sinks_sum ep_sink_rows_inserted_total)
    S[attempted]=$(sinks_sum ep_sink_rows_attempted_total)
    S[dup_reprocessed]=$(sinks_sum ep_sink_duplicates_total 'cause="reprocessed"')
    S[dup_redelivered]=$(sinks_sum ep_sink_duplicates_total 'cause="redelivered"')
    S[dup_unknown]=$(sinks_sum ep_sink_duplicates_total 'cause="unknown"')
    S[reproc_msgs]=$(sinks_sum ep_sink_reprocessed_messages_total)
    S[conflicts]=$(sinks_sum ep_sink_conflicting_duplicates_total)
  else S[inserted]=0; S[attempted]=0; S[dup_reprocessed]=0; S[dup_redelivered]=0; S[dup_unknown]=0; S[reproc_msgs]=0; S[conflicts]=0; fi
}
d() { echo $(( ${A[$1]} - ${B[$1]} )); }   # delta of one counter in this step

rows_now() { pgq "SELECT count(*) FROM events WHERE tenant_id='$TENANT' AND $(RANGE "$rid")" | tr -d ' \r'; }

run_k6() {   # run_k6 <testid> <step>   (extra env names are forwarded to k6 by runner.sh)
  ( cd "$RUNNER_DIR" && env RESULTS_ROOT="$HERE/results" RESULTS_NAME="$RESULTS_NAME" LABEL="$1" SCRIPT="stage-3/C1/script.js" \
      RUN_ID="$rid" BASE_MS="$BASE_MS" STEP="$2" N_EVENTS="$N_EVENTS" RATE="$RATE" DURATION="$DURATION" PHASE=measured \
      API_KEY="$API_KEY" BASE_URL="$BASE_URL" ROUTE="/healthz" ./runner.sh )
}

# ---- 5. One step ---------------------------------------------------------------
one_step() {   # one_step <step no> <step>
  local no="$1" step="$2" t0 t1 status=ok drain sent=NA kafka0 kafka1 rows j api_read=1 sink_read=1
  testid="c1-r${rep}-s${no}-${step}"
  echo; echo "== repeat $rep step $no: $step ($testid, RUN_ID $rid) =="
  CAP_FILE="$CAP/$testid.txt"; : >"$CAP_FILE"

  if [ "$step" = offset-reset ]; then
    stop_sinks; wait_group_empty
    kg --describe --group "$GROUP" >"$CAP_FILE" 2>&1 || true
    t0=$(date +%s); kafka0=$(end_offsets)
    echo "=== reset-offsets --to-earliest $(date -Is)" >>"$CAP_FILE"
    kg --reset-offsets --group "$GROUP" --topic "$TOPIC" --to-earliest --execute >>"$CAP_FILE" 2>&1 || die "offset reset of $GROUP failed (see $CAP_FILE)"
    snap B 1 0                             # the sinks are new processes: their counters start at 0
    start_sinks
    drain=$(drain_topic) || { status=DRAIN_TIMEOUT; echo "!! lag did not reach 0 in ${DRAIN_TIMEOUT_S}s"; }
  else
    local want=true; [ "$step" = api-replay-noidem ] && want=false
    [ "$API_IDEM" = "$want" ] || { echo "  (re)starting the ingest-api with IDEM_ENABLED=$want"; start_server "$want"; }
    snap B 1 1; kafka0=$(end_offsets); t0=$(date +%s)
    run_k6 "$testid" "$step" || { status=FAILED; echo "!! $testid: k6 failed (dropped iterations or a threshold?) - check its manifest.md"; }
    drain=$(drain_topic) || { status=DRAIN_TIMEOUT; echo "!! lag did not reach 0 in ${DRAIN_TIMEOUT_S}s"; }
  fi
  t1=$(date +%s)
  snap A "$api_read" "$sink_read"; kafka1=$(end_offsets); rows=$(rows_now)
  echo "=== redis $(date -Is): dbsize $(redis dbsize | tr -d '\r') $(redis info memory | grep '^used_memory:' | tr -d '\r')" >>"$CAP_FILE"
  if [ "$step" != offset-reset ]; then
    j=$(find "$OUT" -name "${testid}_*-lap.json" 2>/dev/null | sort | tail -1)
    [ -n "$j" ] && sent=$(jq -r '.metrics.c1_sent.count // .metrics.c1_sent.values.count // "NA"' "$j")
  fi
  record "$step" "$t0" "$t1" "$status"
  printf '%s' "$testid	$rep	$step	$t0	$t1	$status	$sent	$rows	$(d idem_new)	$(d idem_replayed)	$(d idem_disabled)	$(d acked)	$((kafka1-kafka0))	$(d inserted)	$(d attempted)	$(d dup_reprocessed)	$(d dup_redelivered)	$(d dup_unknown)	$(d reproc_msgs)	$(d conflicts)	$drain" >>"$STEPS_TSV"
  printf '\n' >>"$STEPS_TSV"
  echo "  rows=$rows  idem new/replayed/disabled=$(d idem_new)/$(d idem_replayed)/$(d idem_disabled)  kafka +$((kafka1-kafka0))  inserted +$(d inserted)  dup reprocessed/redelivered/unknown=$(d dup_reprocessed)/$(d dup_redelivered)/$(d dup_unknown)  conflicts=$(d conflicts)  drain ${drain}s  [$status]"

  # One row in summary.tsv per k6 pass (shared analyze.py). Every row uses the same flags and extras.
  if [ "$step" != offset-reset ] && [ -n "${j:-}" ]; then
    python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase measured --rate "$RATE" --var "step=$step" \
      --extra "repeat=$rep" --extra "sent=$sent" --extra "rows=$rows" --extra "idem_replayed=$(d idem_replayed)" \
      --extra "kafka_added=$((kafka1-kafka0))" --extra "dup_redelivered=$(d dup_redelivered)" --extra "conflicts=$(d conflicts)" \
      --extra "drain_s=$drain" --ok-code 202 --fail-code 503 --out "$SUMMARY" || echo "WARN: analyze.py failed for $testid" >&2
  fi
  sleep "$GAP_S"
}

# ---- 6. Main ------------------------------------------------------------------
preflight
mkdir -p "$CAP"
{
  echo "experiment: C1   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo n/a) $(git -C "$REPO" status --porcelain 2>/dev/null | wc -l) dirty files"
  echo "kernel: $(uname -r)   node: $(node -v 2>/dev/null)   k6: $(k6 version 2>/dev/null | head -1)"
  echo "settings: N_EVENTS=$N_EVENTS RATE=$RATE DURATION=$DURATION REPEATS=$REPEATS BATCH=$BATCH PARTITIONS=$PARTITIONS STEPS=[$STEPS]"
  echo "pinning: api $SERVER_CPUS | sinks ${SINK_CPU_LIST[*]} | brokers $KAFKA_CPUS | k6 $K6_CPUS | monitoring/pg/redis $MON_CPUS"
  echo "api env: $API_ENV"
  echo "sink env: $SINK_ENV"
  echo "redis: $(redis info server | grep '^redis_version:' | tr -d '\r')   postgres: $(pgq 'show server_version' | tr -d ' ')"
  echo "invocation: $INVOCATION (RUN_ID = c1 + repeat + this)"
} >"$OUT/env.txt"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
[ -f "$STEPS_TSV" ] || printf 'testid\trepeat\tstep\tstart_epoch\tend_epoch\tstatus\tsent\trows\tidem_new\tidem_replayed\tidem_disabled\tacked\tkafka_added\tinserted\tattempted\tdup_reprocessed\tdup_redelivered\tdup_unknown\treprocessed_msgs\tconflicts\tdrain_s\n' >"$STEPS_TSV"

for c in $KAFKA_CONTAINERS; do pin_container "$c" "$KAFKA_CPUS"; done
for c in $MON_CONTAINERS; do pin_container "$c" "$MON_CPUS"; done

for rep in $(seq 1 "$REPEATS"); do
  rid=$(run_id "$rep"); TOPIC="c1-events-r$rep"; GROUP="c1-r$rep-$(date +%s)"
  BASE_MS=$(( $(date +%s) * 1000 ))         # occurred_at of event 0; fixed for all passes of this repeat
  echo; echo "######## repeat $rep: topic $TOPIC, group $GROUP, RUN_ID $rid ########"
  stop_sinks; stop_server
  for c in $KAFKA_CONTAINERS; do for _ in $(seq 1 60); do [ "$(docker inspect -f '{{.State.Health.Status}}' "$c")" = healthy ] && break; sleep 1; done; done
  recreate_topic "$TOPIC"
  echo "=== repeat $rep start $(date -Is): redis dbsize $(redis dbsize | tr -d '\r')" >>"$CAP/redis.txt"
  start_server true
  start_sinks
  no=0
  for s in $STEPS; do no=$((no+1)); one_step "$no" "$s"; done
  echo "=== repeat $rep end $(date -Is): redis dbsize $(redis dbsize | tr -d '\r') $(redis info memory | grep '^used_memory:' | tr -d '\r')" >>"$CAP/redis.txt"
  stop_sinks; stop_server
  kt --delete --topic "$TOPIC" >/dev/null 2>&1 || true
done

echo; echo "== steps ($STEPS_TSV) =="; column -t -s $'\t' "$STEPS_TSV" 2>/dev/null || cat "$STEPS_TSV"
echo; echo "== k6 passes ($SUMMARY) =="; python3 "$ANALYZE" table "$SUMMARY" 2>/dev/null || echo "(no summary rows)"
echo; echo "Done. Zoom Grafana to the times in $RUNS_TSV (epoch seconds)."
