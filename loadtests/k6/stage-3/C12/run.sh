#!/usr/bin/env bash
# C12: Poison inside a batch
# ONE command runs everything:
#     ./run.sh            3 repeats x 8 cases = 24 trials, about 55 min (DRY_RUN=1 prints it)
#
# Path in every trial: k6 -> ingest-api -> Kafka (<trial topic>, 1 partition) -> ONE consumer-sink -> Postgres `events`.
# A trial has two phases, so every chunk the sink writes is a full one (CHUNK rows) and the strategies are compared
# on the same backlog:
#   1. produce  the sink is NOT running. k6 sends N_EVENTS events through the API; they wait in Kafka.
#               Every MARK_EVERY-th event carries the marker "c12poison" in its payload.
#   2. drain    the API stops, the sink starts and reads the backlog in chunks of CHUNK rows. The fault injector makes
#               every write of a chunk that holds a marked row throw 22P05 (PERMANENT_DB: bad data, like a \u0000 in
#               jsonb), so one bad row fails the whole chunk's transaction. What happens next is the case:
#
#   clean     no marked events, no fault                         the base line: what a healthy backlog costs
#   naive     SINK_DLQ_ENABLED=false (the Stage 2 behaviour)    the chunk fails, the batch is read again and fails
#                                                                again, forever; watched for HOLD_S, then stopped
#   bisect    SINK_ISOLATION=bisect (the default)                split in halves until the bad rows are alone
#   per-row   SINK_ISOLATION=per-row (added by C12)              one transaction per row of the failed chunk
#
# bisect and per-row run at three poison densities: 1 in 500 (about 1 bad row per chunk), 1 in 50 (about 10) and
# 1 in 10 (about 50). A case is written <strategy>-<MARK_EVERY>, e.g. bisect-50; clean and naive-500 run once each.
# Bad rows go straight to the trial's DLQ topic (PERMANENT_DB is never retried).
#
# After the drain (or the hold, for naive) the trial is audited (sql/audit.sql: rows, missing healthy / marked) and the
# sink's counters are read from /metrics (write transactions, rows in failed transactions, isolations and what they
# took). One line per trial in trials.tsv, one line per k6 pass in summary.tsv.
#
# Usage:  DRY_RUN=1 ./run.sh                                         print the plan, run nothing
#         CASES=bisect-500 REPEATS=1 RESULTS_NAME=c12-trial ./run.sh    one trial (never quote it)
#
# Env knobs: CASES, REPEATS, N_EVENTS, RATE, CHUNK, HOLD_S, DRAIN_TIMEOUT_S, GAP_S, KEEP_DATA, RESULTS_NAME, DRY_RUN
#            (see README).
set -euo pipefail

# ---- 1. Settings (override from the environment) ------------------------------
CASES="${CASES:-clean naive-500 bisect-500 per-row-500 bisect-50 per-row-50 bisect-10 per-row-10}"
REPEATS="${REPEATS:-3}"
N_EVENTS="${N_EVENTS:-25000}"               # events per trial = 50 chunks of 500
RATE="${RATE:-500}"                         # events/s while producing (the sink is not running then)
CHUNK="${CHUNK:-500}"                       # CONSUMER_MAX_BATCH_SIZE and SINK_MAX_ROWS: rows per transaction
HOLD_S="${HOLD_S:-60}"                      # naive: how long the stuck sink is watched before it is stopped
DRAIN_TIMEOUT_S="${DRAIN_TIMEOUT_S:-300}"   # longest wait for the backlog to be consumed
GAP_S="${GAP_S:-10}"                        # quiet seconds between trials, so they are separate in Grafana
KEEP_DATA="${KEEP_DATA:-0}"                 # 1 = keep the trial's events and dlq_meta rows (default: deleted)
RESULTS_NAME="${RESULTS_NAME:-c12-poison-batch}"
PARTITIONS=1                                # one partition: chunks are consecutive offsets, the poison spacing holds
POISON_CODE=22P05; MARK=c12poison
API_PORT="${API_PORT:-8000}"; SINK_PORT="${SINK_PORT:-8001}"   # both scraped by Prometheus already
BASE_URL="http://localhost:$API_PORT"
PROM_URL="${PROM_URL:-http://localhost:9090}"
REGISTRY_URL="${REGISTRY_URL:-http://localhost:8081}"
PG_CONTAINER="${PG_CONTAINER:-ep-postgres}"; PG_USER="${PG_USER:-eventpulse}"; PG_DB="${PG_DB:-eventpulse}"
# Pinning (same as C9): api 0,6 | the consumer-sink 1,7 | brokers 2,8,3,9 | k6 4,10 | monitoring + Postgres +
# schema registry 5,11.
SERVER_CPUS="${SERVER_CPUS:-0,6}"
SINK_CPUS="${SINK_CPUS:-1,7}"
KAFKA_CPUS="${KAFKA_CPUS:-2,8,3,9}"
export K6_CPUS="${K6_CPUS:-4,10}"
MON_CPUS="${MON_CPUS:-5,11}"
KEEP_PINNING="${KEEP_PINNING:-0}"
DRY_RUN="${DRY_RUN:-0}"
RETENTION_MS="${RETENTION_MS:-86400000}"
K_BROKERS="${KAFKA_BROKERS:-localhost:9092,localhost:9094,localhost:9096}"
BOOTSTRAP_INT="kafka1:19092,kafka2:19092,kafka3:19092"        # for the CLI tools inside the containers
API_KEY="c12key"

# The API: the Stage 2 producer settings (acks=all, idempotent producer). Idempotency keys off (no Redis needed).
API_ENV="KAFKA_ACKS=-1 KAFKA_IDEMPOTENT=true KAFKA_COMPRESSION=none KAFKA_LINGER_MS=0 BATCH_MAX_MESSAGES=500 BATCH_MAX_WAIT_MS=5 BATCH_MAX_BYTES=900000 BATCH_MAX_IN_FLIGHT=1 KAFKA_KEY_MODE=event IDEM_ENABLED=false"
# The consumer-sink: the real sink (dedup on), main consumer only (SINK_ROLE=main: PERMANENT_DB never goes to a retry
# tier, so the retry-tier consumer would have nothing to do). Retry tiers stay ON, because with them off a bad row is
# retried in-process SINK_MAX_RETRIES times with sleeps before the DLQ, and that would hide the isolation cost.
# One partition, one chunk = one Kafka batch of CHUNK messages. DEBUG_FAULTS=true is needed for FAULT_ERRORS.
SINK_ENV="SINK_ROLE=main CONSUMER_FROM_BEGINNING=true CONSUMER_PARTITIONS_CONCURRENTLY=1 CONSUMER_MAX_BATCH_SIZE=$CHUNK SINK_MAX_ROWS=$CHUNK PG_POOL_MAX=4 LAG_POLL_MS=1000 LOG_ENABLED=true SINK_DEDUP=true RETRY_TOPICS_ENABLED=true RETRY_INPROCESS_ATTEMPTS=2 SINK_RETRY_BASE_MS=100 SINK_RETRY_MAX_MS=5000 SINK_TRANSIENT_RETRY_WINDOW_MS=20000 SINK_PAUSE_MS=5000 DLQ_SIZE_POLL_MS=1000 DEBUG_FAULTS=true"
POISON_FAULTS="consumer:before-insert=${POISON_CODE}x*:marker=$MARK"
# Anything of my shell that could change a run is removed (node --env-file .env does not override variables that are already set).
for k in KAFKA_ACKS KAFKA_IDEMPOTENT KAFKA_COMPRESSION KAFKA_LINGER_MS BATCH_MAX_MESSAGES BATCH_MAX_WAIT_MS BATCH_MAX_BYTES BATCH_MAX_IN_FLIGHT BATCH_MAX_QUEUE KAFKA_TOPIC KAFKA_KEY_MODE API_KEYS \
         IDEM_ENABLED IDEM_TTL_S IDEM_FAILURE_POLICY KAFKA_SEND_TIMEOUT_MS OCCURRED_AT_MAX_FUTURE_S OCCURRED_AT_MAX_PAST_DAYS SERIALIZATION \
         CONSUMER_TOPIC CONSUMER_GROUP_ID CONSUMER_FROM_BEGINNING CONSUMER_ASSIGNOR CONSUMER_PARTITIONS_CONCURRENTLY CONSUMER_MAX_BATCH_SIZE \
         CONSUMER_SESSION_TIMEOUT_MS CONSUMER_HEARTBEAT_INTERVAL_MS CONSUMER_REBALANCE_TIMEOUT_MS CONSUMER_MAX_BYTES CONSUMER_MAX_BYTES_PER_PARTITION \
         CONSUMER_MAX_WAIT_MS SINK_MAX_ROWS SINK_PROCESSING_DELAY_MS SINK_PROCESSING_DELAY_CHUNKS SINK_PROCESSING_DELAY_SKIP_CHUNKS SINK_DEDUP \
         SINK_NODEDUP_TABLE SINK_ROLE SINK_DLQ_ENABLED SINK_DLQ_TOPIC SINK_MAX_RETRIES SINK_RETRY_BASE_MS SINK_RETRY_MAX_MS SINK_ISOLATION \
         SINK_TRANSIENT_RETRY_WINDOW_MS SINK_PAUSE_MS RETRY_TOPICS RETRY_TOPICS_ENABLED RETRY_TIER_DELAYS_MS RETRY_MAX_ATTEMPTS \
         RETRY_MAX_RATE_PER_S RETRY_INPROCESS_ATTEMPTS RETRY_JITTER RETRY_GROUP_ID CLASSIFIER_OVERRIDE DLQ_SIZE_POLL_MS \
         CRASH_AT CRASH_AFTER_BATCHES DEBUG_FAULTS FAULTS FAULT_ERRORS PG_POOL_MAX LAG_POLL_MS METRICS_PORT KAFKA_CLIENT_ID PORT; do unset "$k" || true; done

# A case: clean | naive-<M> | bisect-<M> | per-row-<M>, M = MARK_EVERY (>= 2).
strategy_of() { case "$1" in clean) echo clean;; naive-*) echo naive;; bisect-*) echo bisect;; per-row-*) echo per-row;; *) echo "";; esac; }
every_of() { [ "$1" = clean ] && echo 0 || echo "${1##*-}"; }
for c in $CASES; do
  [ -n "$(strategy_of "$c")" ] || { echo "ERROR: unknown case '$c' (clean, naive-M, bisect-M, per-row-M)" >&2; exit 1; }
  if [ "$c" != clean ]; then [[ "$(every_of "$c")" =~ ^[0-9]+$ ]] && [ "$(every_of "$c")" -ge 2 ] || { echo "ERROR: case '$c': M must be a number >= 2" >&2; exit 1; }; fi
done
[ $(( N_EVENTS % CHUNK )) = 0 ] || echo "WARN: N_EVENTS ($N_EVENTS) is not a multiple of CHUNK ($CHUNK): the last chunk is smaller" >&2

# Case order of repeat r: as listed in odd repeats, reversed in even ones, so a slow drift of the machine does not
# always hit the same case first.
ordered() { if [ $(( $1 % 2 )) = 0 ]; then tr ' ' '\n' <<<"$CASES" | tac | paste -sd' ' -; else echo "$CASES"; fi; }
# RUN_ID of one trial: 8 hex chars = c1 + case number (2 hex) + repeat (1 hex) + 3 hex of this invocation.
INVOCATION="$(printf '%03x' $(( $(date +%s) & 0xfff )))"
case_num() { local i=0 c; for c in $CASES; do i=$(( i + 1 )); [ "$c" = "$1" ] && { echo "$i"; return; }; done; }
run_id() { printf 'c1%02x%01x%s' "$(case_num "$1")" "$2" "$INVOCATION"; }

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"      # loadtests/k6/stage-3/C12
STAGE_DIR="$(dirname "$HERE")"
RUNNER_DIR="$(dirname "$STAGE_DIR")"
ANALYZE="$RUNNER_DIR/analyze.py"
REPO="$(cd "$RUNNER_DIR/../.." && pwd)"
API_DIR="$REPO/services/ingest-api"
SINK_DIR="$REPO/services/consumer-sink"
OUT="$HERE/results/$RESULTS_NAME"
CAP="$OUT/captures"; RUNS_TSV="$OUT/runs.tsv"; SUMMARY="$OUT/summary.tsv"; TRIALS_TSV="$OUT/trials.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }

# ---- 3. Plan / dry run ---------------------------------------------------------
# Rough seconds per trial: 5 topics ~15 + API start ~5 + producing (N/RATE + 5) + sink start ~5 + drain (guessed
# per case from the predictions; naive = HOLD_S) + audit ~10 + GAP.
PRODUCE_S=$(( N_EVENTS / RATE + 5 ))
drain_guess() { case "$(strategy_of "$1")" in clean) echo 10;; naive) echo "$HOLD_S";; bisect) echo 20;; per-row) echo 70;; esac; }
per_trial() { echo $(( 15 + 5 + PRODUCE_S + 5 + $(drain_guess "$1") + 10 + GAP_S )); }
total=0; ntr=0
for c in $CASES; do total=$(( total + $(per_trial "$c") )); ntr=$(( ntr + 1 )); done
echo "== C12: $REPEATS repeats x $ntr cases ($CASES); $N_EVENTS events per trial at $RATE/s, chunks of $CHUNK, 1 partition =="
echo "== expected total time: about $(( REPEATS * total / 60 )) min; results in $OUT =="
if [ "$DRY_RUN" = 1 ]; then
  echo "  API:     taskset -c $SERVER_CPUS node --env-file=.env dist/main.js, KAFKA_TOPIC=<T> API_KEYS=$API_KEY:<tenant> $API_ENV (stopped before the sink starts)"
  echo "  sink:    taskset -c $SINK_CPUS, :$SINK_PORT, CONSUMER_TOPIC=<T> SINK_DLQ_TOPIC=<T>-dlq RETRY_TOPICS=<T>-retry-1,2,3 group c12-<run id> $SINK_ENV"
  echo "           + FAULT_ERRORS=$POISON_FAULTS (not in clean) + SINK_ISOLATION=<bisect|per-row> or SINK_DLQ_ENABLED=false (naive)"
  echo "  k6:      pinned to $K6_CPUS, via loadtests/k6/runner.sh (SCRIPT=stage-3/C12/script.js), $PRODUCE_S s"
  echo "  pinning: brokers -> $KAFKA_CPUS, monitoring/Postgres/registry -> $MON_CPUS (docker update, restored at exit)"
  for rep in $(seq 1 "$REPEATS"); do
    for c in $(ordered "$rep"); do
      echo "  repeat $rep  $(printf '%-12s' "$c") RUN_ID $(run_id "$c" "$rep")  strategy $(strategy_of "$c")  marked 1/$(every_of "$c") ($(( $(every_of "$c") > 0 ? N_EVENTS / $(every_of "$c") : 0 )) bad rows)  (~$(per_trial "$c") s)"
    done
  done
  exit 0
fi

# ---- 4. Helpers -----------------------------------------------------------------
KAFKA_CONTAINERS=""; MON_CONTAINERS=""
live_broker() { docker ps --format '{{.Names}}' | grep -E '^ep-kafka[0-9]+$' | sort | head -1; }
kt() { timeout "${TMO:-20}" docker exec "$(live_broker)" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP_INT" "$@"; }
pgq() { docker exec "$PG_CONTAINER" psql -U "$PG_USER" -d "$PG_DB" -tAc "$1"; }
# Run sql/audit.sql with psql variables (-X: ignore ~/.psqlrc; the file comes on stdin because it is on the host).
pgfile() { local f="$1"; shift; docker exec -i "$PG_CONTAINER" psql -U "$PG_USER" -d "$PG_DB" -X -q -tA -F $'\t' -v ON_ERROR_STOP=1 "$@" -f - <"$HERE/sql/$f"; }
LO() { echo "$1-0000-0000-0000-000000000000"; }
HI() { echo "$1-ffff-ffff-ffff-ffffffffffff"; }
alive() { [ -r "/proc/$1/stat" ] && ! awk '{exit ($3=="Z")?0:1}' "/proc/$1/stat"; }   # a killed child waiting to be reaped is not alive
now() { date +%s.%N; }
since() { awk -v a="$1" -v b="${2:-$(now)}" 'BEGIN{printf "%.1f", b-a}'; }

# Sum of one metric on the sink's /metrics page: the name must match exactly (labels ignored), and the line must
# contain the label filter if one is given, e.g.  msum ep_sink_write_attempts_total 'result="error"'
# Prints a float (histogram _sum values are not integers).
msum() {
  curl -fsS --max-time 2 "localhost:$SINK_PORT/metrics" 2>/dev/null \
    | awk -v n="$1" -v f="${2:-}" '$1 !~ /^#/ { split($1, a, "{"); if (a[1]==n && (f=="" || index($1, f)>0)) s+=$NF } END{printf "%.6g", s+0}'
}
mint() { printf '%.0f' "$(msum "$@")"; }

detect_containers() {
  KAFKA_CONTAINERS=$(docker ps -a --format '{{.Names}}' | grep -E '^ep-kafka[0-9]+$' | sort | tr '\n' ' ')
  [ "$(wc -w <<<"$KAFKA_CONTAINERS")" = 3 ] || die "expected 3 broker containers, found [$KAFKA_CONTAINERS]"
  MON_CONTAINERS=$(docker ps --format '{{.Names}} {{.Image}}' \
    | awk '$2 ~ /prometheus|grafana|node-exporter|node_exporter|kafka-exporter|postgres-exporter|redis_exporter|redis-exporter|schema-registry/ || $1=="'"$PG_CONTAINER"'" {print $1}' | tr '\n' ' ')
}

preflight() {
  for c in k6 taskset curl docker python3 awk node pnpm jq timeout ss; do command -v "$c" >/dev/null || die "'$c' not found in PATH"; done
  [ -x "$RUNNER_DIR/runner.sh" ] || die "$RUNNER_DIR/runner.sh missing or not executable"
  [ -f "$ANALYZE" ] || die "$ANALYZE missing"
  [ -f "$HERE/sql/audit.sql" ] || die "sql/audit.sql missing"
  curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null \
    || die "Prometheus not ready at $PROM_URL (start the stack: docker compose -f infra/compose/docker-compose.yml -f infra/compose/docker-compose.kafka.yml up -d)"
  curl -fsS --max-time 3 "$REGISTRY_URL/subjects" >/dev/null || die "schema registry not reachable at $REGISTRY_URL (the API encodes with Avro)"
  detect_containers
  for c in $KAFKA_CONTAINERS; do [ "$(docker inspect -f '{{.State.Health.Status}}' "$c")" = healthy ] || die "$c is not healthy"; done
  kt --list >/dev/null || die "kafka-topics.sh inside a broker failed"
  docker exec "$(live_broker)" test -x /opt/kafka/bin/kafka-get-offsets.sh || die "kafka-get-offsets.sh not found inside a broker"
  pgq "select 1" >/dev/null || die "cannot run psql in container $PG_CONTAINER"
  pgq "select 1 from information_schema.columns where table_name='events' and column_name='stored_at'" | grep -q 1 \
    || die "events.stored_at missing: run the migrations (pnpm --filter @eventpulse/consumer-sink migrate:up)"
  pgq "select 1 from information_schema.tables where table_name='dlq_meta'" | grep -q 1 || die "dlq_meta missing: run the migrations"
  local p
  for p in "$API_PORT" "$SINK_PORT"; do
    ss -ltn "sport = :$p" | grep -q LISTEN && die "something already listens on :$p (an old ingest-api or consumer-sink?). Stop it first"
  done
  local d
  for d in "$API_DIR" "$SINK_DIR"; do
    [ -f "$d/dist/main.js" ] || die "$d/dist/main.js missing: build it (pnpm --filter @eventpulse/$(basename "$d") build)"
    [ -f "$d/.env" ] || die "$d/.env missing"
  done
  # The C12 knob and metrics must be in the built sink, or per-row is silently bisect and the isolation columns stay 0.
  grep -rq "ep_sink_isolation_seconds" "$SINK_DIR/dist" 2>/dev/null && grep -rq "SINK_ISOLATION" "$SINK_DIR/dist" 2>/dev/null \
    || die "consumer-sink dist has no SINK_ISOLATION / ep_sink_isolation_seconds (added by C12): rebuild (pnpm --filter @eventpulse/consumer-sink build)"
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

# --- ingest-api and consumer-sink (one of each per trial, never at the same time) ---------------------------
API_PID=""; SINK_PID=""
start_api() {
  # shellcheck disable=SC2086
  ( cd "$API_DIR" && exec env KAFKA_BROKERS="$K_BROKERS" KAFKA_TOPIC="$T" API_KEYS="$API_KEY:$TENANT" $API_ENV \
      taskset -c "$SERVER_CPUS" node --env-file=.env dist/main.js ) >>"$CAP/$testid.api.out" 2>&1 &
  API_PID=$!
  local _
  for _ in $(seq 1 300); do curl -fsS --max-time 1 "$BASE_URL/readyz" >/dev/null 2>&1 && return 0; alive "$API_PID" || break; sleep 0.1; done
  return 1
}
start_sink() {   # start_sink <strategy>
  local f=()
  case "$1" in
    clean)   f+=("SINK_DLQ_ENABLED=true" "SINK_ISOLATION=bisect");;
    naive)   f+=("SINK_DLQ_ENABLED=false" "SINK_ISOLATION=bisect" "FAULT_ERRORS=$POISON_FAULTS");;
    *)       f+=("SINK_DLQ_ENABLED=true" "SINK_ISOLATION=$1" "FAULT_ERRORS=$POISON_FAULTS");;
  esac
  # shellcheck disable=SC2086
  ( cd "$SINK_DIR" && exec env KAFKA_BROKERS="$K_BROKERS" CONSUMER_TOPIC="$T" CONSUMER_GROUP_ID="$GROUP" \
      RETRY_TOPICS="$T-retry-1,$T-retry-2,$T-retry-3" SINK_DLQ_TOPIC="$T-dlq" \
      METRICS_PORT="$SINK_PORT" KAFKA_CLIENT_ID="c12-sink" $SINK_ENV "${f[@]}" \
      taskset -c "$SINK_CPUS" node --env-file=.env dist/main.js ) >>"$CAP/$testid.sink.out" 2>&1 &
  SINK_PID=$!
  # Ready = the main consumer has its partition (ep_consumer_rebalances_total >= 1).
  local i
  for i in $(seq 1 600); do
    [ "$(mint ep_consumer_rebalances_total)" -ge 1 ] && return 0
    alive "$SINK_PID" || return 1; sleep 0.1
  done
  return 1
}
stop_pid() { local p="${1:-}" _; [ -n "$p" ] || return 0; kill -TERM "$p" 2>/dev/null || true; for _ in $(seq 1 100); do alive "$p" || break; sleep 0.1; done; kill -KILL "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; }
stop_procs() { stop_pid "$SINK_PID"; stop_pid "$API_PID"; SINK_PID=""; API_PID=""; }

K6_PID=""; LAG_PID=""
# Rows of the trial that is running (for the EXIT trap): deleted unless KEEP_DATA=1.
CUR_TENANT=""; CUR_DLQ=""
drop_trial_data() {
  [ "$KEEP_DATA" = 1 ] && return 0
  [ -n "$CUR_DLQ" ] && pgq "delete from dlq_meta where dlq_topic = '$CUR_DLQ'" >/dev/null 2>&1 || true
  [ -n "$CUR_TENANT" ] && pgq "delete from events where tenant_id = '$CUR_TENANT'" >/dev/null 2>&1 || true
  CUR_TENANT=""; CUR_DLQ=""
}
cleanup() {
  [ -n "$K6_PID" ] && kill "$K6_PID" 2>/dev/null
  [ -n "$LAG_PID" ] && kill "$LAG_PID" 2>/dev/null
  pkill -f "k6 run.*stage-3/C12/script.js" 2>/dev/null || true   # runner.sh's k6 child, if the subshell was killed first
  stop_procs; drop_trial_data; restore_pinning
}
trap cleanup EXIT

record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }

# Wait until the sink has consumed the whole backlog: consumed (inserted + duplicates + dead letters) >= target,
# read from /metrics every 0.2 s (finer than asking Kafka for the group lag, which takes ~2 s per call).
# Prints the seconds since $1, or NA after DRAIN_TIMEOUT_S.
wait_consumed() {
  local t0="$1" target="$2" i
  for i in $(seq 1 $(( DRAIN_TIMEOUT_S * 5 ))); do
    [ "$(mint ep_consumer_messages_consumed_total)" -ge "$target" ] && { since "$t0"; return 0; }
    alive "$SINK_PID" || break
    sleep 0.2
  done
  echo NA; return 1
}

# The sink's counters (the process is new in every trial, so its values ARE the trial's counts).
SINK_COUNTERS=(
  "ep_sink_write_attempts_total|consumer=\"main\",result=\"ok\""
  "ep_sink_write_attempts_total|consumer=\"main\",result=\"error\""
  "ep_sink_write_attempt_rows_total|consumer=\"main\",result=\"ok\""
  "ep_sink_write_attempt_rows_total|consumer=\"main\",result=\"error\""
  "ep_consumer_messages_consumed_total|"
  "ep_sink_rows_inserted_total|"
  "ep_sink_duplicates_total|"
  "ep_dlq_published_total|"
  "ep_consumer_chunk_failures_total|reason=\"poison_blocked\""
  "ep_consumer_chunk_failures_total|"
  "ep_sink_isolation_seconds_count|"
  "ep_sink_isolation_writes_sum|"
  "ep_sink_isolation_rows_total|result=\"good\""
  "ep_sink_isolation_rows_total|result=\"bad\""
)
sink_counts() { local m; for m in "${SINK_COUNTERS[@]}"; do printf '%s\t' "$(mint "${m%%|*}" "${m#*|}")"; done; }

run_k6() {   # extra env names are forwarded to k6 by runner.sh
  ( cd "$RUNNER_DIR" && env RESULTS_ROOT="$HERE/results" RESULTS_NAME="$RESULTS_NAME" LABEL="$testid" SCRIPT="stage-3/C12/script.js" \
      RUN_ID="$rid" CASE="$case_" STRATEGY="$strategy" N_EVENTS="$N_EVENTS" RATE="$RATE" DURATION="${PRODUCE_S}s" \
      MARK="$MARK" MARK_EVERY="$EVERY" API_KEY="$API_KEY" PHASE=measured \
      BASE_URL="$BASE_URL" ROUTE="/healthz" ./runner.sh ) >>"$CAP/$testid.k6.out" 2>&1
}

# ---- 5. One trial -----------------------------------------------------------------
one_trial() {   # one_trial <case> <repeat>
  case_="$1"; local rep="$2" st=ok t0 tp ts t1 j drain_s="NA" v produced st_naive
  strategy=$(strategy_of "$case_"); EVERY=$(every_of "$case_")
  rid=$(run_id "$case_" "$rep"); testid="c12-$case_-r$rep"
  T="c12-$rid"; GROUP="c12-$rid"; TENANT="c12-$rid"; CUR_TENANT="$TENANT"; CUR_DLQ="$T-dlq"
  echo; echo "== repeat $rep  $case_  ($testid, RUN_ID $rid, topic $T, marked 1/$EVERY) =="
  local t; for t in "$T" "$T-retry-1" "$T-retry-2" "$T-retry-3" "$T-dlq"; do recreate_topic "$t"; done

  # --- phase 1: produce the backlog (no sink running) ---
  start_api || die "ingest-api not ready (see $CAP/$testid.api.out)"
  t0=$(now)
  run_k6 & K6_PID=$!
  wait "$K6_PID" || { st=K6_FAILED; echo "!! k6 failed - see $CAP/$testid.k6.out"; }
  K6_PID=""
  tp=$(now)
  stop_pid "$API_PID"; API_PID=""
  produced=$(end_offsets "$T")
  record "$testid-produce" "$case_" "${t0%.*}" "${tp%.*}" "$st"
  echo "  produced $produced records in $(since "$t0" "$tp")s"
  [ "$produced" -ge "$N_EVENTS" ] || { echo "!! only $produced of $N_EVENTS records in Kafka"; [ "$st" = ok ] && st=SHORT_BACKLOG; }

  # --- phase 2: the sink drains it ---
  local lagf="$CAP/$testid.lag"; : >"$lagf"
  start_sink "$strategy" || die "consumer-sink not ready (see $CAP/$testid.sink.out)"
  ts=$(now)
  ( while :; do echo "$(date +%s.%N) $(mint ep_consumer_lag) $(mint ep_consumer_messages_consumed_total) $(mint ep_sink_write_attempts_total 'result="error"')" >>"$lagf"; sleep 1; done ) & LAG_PID=$!
  echo "  sink up ($strategy) at +$(since "$t0")s"
  if [ "$strategy" = naive ]; then
    # The naive sink never gets past the first poisoned chunk: watch it for HOLD_S and stop it.
    sleep "$HOLD_S"
    [ "$(mint ep_consumer_messages_consumed_total)" -ge "$produced" ] && st_naive=DRAINED || st_naive=STUCK
    [ "$st" = ok ] && st=$st_naive
  else
    drain_s=$(wait_consumed "$ts" "$produced") || { [ "$st" = ok ] && st=DRAIN_TIMEOUT; echo "!! not drained in ${DRAIN_TIMEOUT_S}s"; }
  fi
  t1=$(now)
  kill "$LAG_PID" 2>/dev/null || true; wait "$LAG_PID" 2>/dev/null || true; LAG_PID=""
  record "$testid" "$case_" "${ts%.*}" "${t1%.*}" "$st"
  local counts; counts=$(sink_counts)
  local max_lag; max_lag=$(awk '{if ($2>m) m=$2} END{print m+0}' "$lagf")
  local watched; watched=$(since "$ts" "$t1")

  # --- audit ---
  v=$(pgfile audit.sql -v tenant="$TENANT" -v lo="$(LO "$rid")" -v hi="$(HI "$rid")" -v n="$N_EVENTS" -v every="$EVERY") || { v=""; st=SQL_FAILED; }
  [ -n "$v" ] || v=$(printf 'NA\t%.0s' 1 2 3 4 5 6)NA
  local dk dm; dk=$(end_offsets "$T-dlq")
  dm=$(pgq "select count(*) from dlq_meta where dlq_topic = '$T-dlq'") || dm=NA
  j=$(find "$OUT" -name "${testid}_*-lap.json" 2>/dev/null | sort | tail -1)
  kv() { [ -n "$j" ] && jq -r "(.metrics[\"$1\"].$2 // .metrics[\"$1\"].values.$2 // 0)" "$j" 2>/dev/null || echo NA; }
  local sent ok drops; sent=$(kv c12_sent count); ok=$(kv resp_202 count); drops=$(kv dropped_iterations count)

  # Derived columns. c = the counters in SINK_COUNTERS order.
  local c=($counts) rows_now tx tx_per_1k waste_per_row rows_per_s iso_n iso_w_avg tx_per_bad
  rows_now=$(cut -f1 <<<"$v")
  tx=$(( c[0] + c[1] ))
  tx_per_1k=$(awk -v a="$tx" -v b="$rows_now" 'BEGIN{ if (b+0>0) printf "%.1f", 1000*a/b; else print "NA" }')     # transactions per 1,000 stored rows
  waste_per_row=$(awk -v a="${c[3]}" -v b="$rows_now" 'BEGIN{ if (b+0>0) printf "%.2f", a/b; else print "NA" }')    # rows in failed transactions per stored row
  rows_per_s=$(awk -v a="${c[4]}" -v b="$drain_s" 'BEGIN{ if (b!="NA" && b+0>0) printf "%.0f", a/b; else print "NA" }')  # consumed per second of drain
  iso_n=${c[10]}
  iso_w_avg=$(awk -v a="${c[11]}" -v b="$iso_n" 'BEGIN{ if (b+0>0) printf "%.1f", a/b; else print "NA" }')          # write transactions per isolation
  tx_per_bad=$(awk -v a="${c[11]}" -v b="${c[13]}" 'BEGIN{ if (b+0>0) printf "%.1f", a/b; else print "NA" }')        # isolation transactions per bad row
  local iso_s_avg; iso_s_avg=$(awk -v a="$(msum ep_sink_isolation_seconds_sum)" -v b="$iso_n" 'BEGIN{ if (b+0>0) printf "%.4f", a/b; else print "NA" }')
  echo "  audit (rows healthy marked stored_twice missing_healthy missing_marked extra): $(tr '\t' ' ' <<<"$v")"
  echo "  drain ${drain_s}s (watched ${watched}s) | tx ok/err ${c[0]}/${c[1]} | rows in failed tx ${c[3]} | isolations $iso_n, avg $iso_w_avg tx, avg ${iso_s_avg}s | dlq $dk / dlq_meta $dm | max lag $max_lag"
  printf '%s\t' "$testid" "$case_" "$strategy" "$EVERY" "$rep" "${ts%.*}" "${t1%.*}" "$st" "$N_EVENTS" "$produced" "$sent" "$ok" "$drops" >>"$TRIALS_TSV"
  printf '%s\t' "$v" "$drain_s" "$watched" "$max_lag" "$dk" "$dm" >>"$TRIALS_TSV"
  printf '%s' "$counts" >>"$TRIALS_TSV"
  printf '%s\t' "$tx_per_1k" "$waste_per_row" "$rows_per_s" "$iso_w_avg" "$iso_s_avg" >>"$TRIALS_TSV"
  printf '%s\n' "$tx_per_bad" >>"$TRIALS_TSV"

  # One summary row per k6 pass (shared analyzer): the produce phase, plus the drain numbers as extra columns.
  if [ -n "$j" ]; then
    python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase measured --rate "$RATE" --var "case=$case_" --var "strategy=$strategy" \
      --extra "repeat=$rep" --extra "mark_every=$EVERY" --extra "drain_s=$drain_s" --extra "tx=$tx" --extra "failed_tx_rows=${c[3]}" \
      --extra "isolations=$iso_n" --extra "tx_per_isolation=$iso_w_avg" --extra "dlq=$dk" --rows "$(sed 's/NA/0/' <<<"$rows_now")" \
      --ok-code 202 --fail-code 503 --out "$SUMMARY" || echo "WARN: analyze.py failed for $testid" >&2
  fi

  stop_procs
  for t in "$T" "$T-retry-1" "$T-retry-2" "$T-retry-3" "$T-dlq"; do kt --delete --topic "$t" >/dev/null 2>&1 || true; done
  drop_trial_data
  sleep "$GAP_S"
}

# ---- 6. Main ------------------------------------------------------------------
preflight
mkdir -p "$CAP"
{
  echo "experiment: C12   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo n/a) $(git -C "$REPO" status --porcelain 2>/dev/null | wc -l) dirty files"
  echo "kernel: $(uname -r)   node: $(node -v 2>/dev/null)   k6: $(k6 version 2>/dev/null | head -1)"
  echo "settings: CASES=$CASES REPEATS=$REPEATS N_EVENTS=$N_EVENTS RATE=$RATE CHUNK=$CHUNK HOLD_S=$HOLD_S PARTITIONS=$PARTITIONS"
  echo "fault: FAULT_ERRORS=$POISON_FAULTS"
  echo "pinning: api $SERVER_CPUS | sink $SINK_CPUS | brokers $KAFKA_CPUS | k6 $K6_CPUS | monitoring/pg/registry $MON_CPUS"
  echo "api env: $API_ENV"
  echo "sink env: $SINK_ENV"
  echo "postgres: $(pgq 'show server_version' | tr -d ' ')   synchronous_commit: $(pgq 'show synchronous_commit' | tr -d ' ')"
  echo "invocation: $INVOCATION (RUN_ID = c1 + case number + repeat + this)"
} >"$OUT/env.txt"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
[ -f "$TRIALS_TSV" ] || printf '%s\n' "testid	case	strategy	mark_every	repeat	start_epoch	end_epoch	status	n_events	produced	sent	accepted	dropped	rows	healthy_rows	marked_rows	stored_twice	missing_healthy	missing_marked	extra	drain_s	watched_s	max_lag	kafka_dlq	dlq_meta_rows	tx_ok	tx_err	tx_ok_rows	tx_err_rows	consumed	rows_inserted	duplicates	dlq_published	chunkfail_poison	chunkfail_all	isolations	isolation_tx	isolation_good	isolation_bad	tx_per_1k_rows	wasted_rows_per_row	rows_per_s	tx_per_isolation	isolation_s_avg	tx_per_bad_row" >"$TRIALS_TSV"

for c in $KAFKA_CONTAINERS; do pin_container "$c" "$KAFKA_CPUS"; done
for c in $MON_CONTAINERS; do pin_container "$c" "$MON_CPUS"; done

for rep in $(seq 1 "$REPEATS"); do
  for c in $(ordered "$rep"); do one_trial "$c" "$rep"; done
done

echo; echo "== trials ($TRIALS_TSV) =="
cut -f2,5,8,14,18,19,21,26,27,29,36,43,44,45 "$TRIALS_TSV" | column -t -s $'\t' 2>/dev/null || cat "$TRIALS_TSV"
echo; echo "== healthy events missing (must be 0 except in naive): $(awk -F'\t' 'NR>1 && $3!="naive" && $18!=0 {n++} END{print n+0}' "$TRIALS_TSV") trial(s)"
echo; echo "== k6 passes ($SUMMARY) =="; python3 "$ANALYZE" table "$SUMMARY" 2>/dev/null || echo "(no summary rows)"
echo; echo "Done. Zoom Grafana to the times in $RUNS_TSV (epoch seconds; <testid>-produce rows are the produce phase, <testid> rows the drain)."
