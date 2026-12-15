#!/usr/bin/env bash
# C9: Retry storm and misclassification
# ONE command runs everything:
#     ./run.sh            3 repeats x (3 poison + 2 flaky + 3 outage) trials, about 95 min in total (DRY_RUN=1 prints it)
#
# Path in every trial: k6 -> ingest-api -> Kafka (<trial topic>) -> ONE consumer-sink with SINK_ROLE=both (the main
# consumer AND the retry-tier consumer in the same process, so retries and healthy traffic share the same CPU, pool
# and database) -> Postgres `events`. Failed records go to the trial's own retry topics <T>-retry-1..3 and DLQ <T>-dlq.
# The fault injector (packages/fault-injector) makes the DB write throw an error with a chosen code, and the
# debug-only CLASSIFIER_OVERRIDE (packages/retry) puts that code in the WRONG class. Three parts:
#
#   poison   1 % of the events carry "c9poison". Every write of a chunk holding one throws 22P05 (a PERMANENT_DB
#            code: bad data, retrying never helps), on the main AND on the retry-tier consumer.
#              clean    no marked events, no faults (the control: what the sink costs when nothing is wrong)
#              correct  22P05 = PERMANENT_DB (the real class): isolate the row by bisection, then straight to the DLQ
#              mis      CLASSIFIER_OVERRIDE=22P05=TRANSIENT_RECORD: in-process retries, then tiers 1, 2, 3, then DLQ
#   flaky    1 % of the events carry "c9flaky". The main consumer's write of a chunk holding one throws 40001
#            (serialization failure, TRANSIENT_RECORD); the retry-tier consumer's write does not (the error is gone
#            the next time, like a real transient error).
#              correct  40001 = TRANSIENT_RECORD: tier 1, stored on the first retry
#              mis      CLASSIFIER_OVERRIDE=40001=PERMANENT_DB: straight to the DLQ (a recoverable event dead-lettered)
#   outage   no marked events. OUTAGE_AT_S into the trial EVERY write (main and retry tier) throws ECONNREFUSED for
#            OUTAGE_S seconds (armed and disarmed through POST/DELETE /debug/faults): a simulated database outage.
#              correct        ECONNREFUSED = TRANSIENT_SYSTEMIC: block (pause the partition), never retry topic or DLQ
#              mis-limited    CLASSIFIER_OVERRIDE=ECONNREFUSED=TRANSIENT_RECORD, RETRY_MAX_RATE_PER_S=RETRY_RATE (100)
#              mis-unlimited  the same with RETRY_MAX_RATE_PER_S=0 (no limiter): the retry storm with nothing to stop it
#
# After the trial has drained (main and retry groups have nothing left to read) it is audited (sql/audit.sql, the
# Kafka end offsets of the retry topics and the DLQ, dlq_meta, the sink's counters). In the flaky and outage parts the
# recovery follows: the faults are disarmed (the cause is gone), the DLQ of the trial is replayed with
# tools/dlq-replay (dry run first, then --execute), the trial is audited again, and the same dead letters are replayed
# a second time (--include-replayed) to check that a replay is idempotent (no new rows, only counted duplicates).
# One line per trial in trials.tsv, one line per k6 pass in summary.tsv.
#
# Usage:  DRY_RUN=1 ./run.sh                                                         print the plan, run nothing
#         PARTS=outage OUTAGE_VARIANTS=mis-unlimited REPEATS=1 RESULTS_NAME=c9-trial ./run.sh   trial (never quote it)
#
# Env knobs: PARTS, POISON_VARIANTS, FLAKY_VARIANTS, OUTAGE_VARIANTS, REPEATS, RATE, SEND_S, OUTAGE_SEND_S,
#            OUTAGE_AT_S, OUTAGE_S, MARK_EVERY, TIER_DELAYS_MS, RETRY_RATE, BATCH, PARTITIONS, REPLAY_RATE,
#            DRAIN_TIMEOUT_S, GAP_S, KEEP_DATA, RESULTS_NAME, DRY_RUN (see README).
set -euo pipefail

# ---- 1. Settings (override from the environment) ------------------------------
PARTS="${PARTS:-poison flaky outage}"
POISON_VARIANTS="${POISON_VARIANTS:-clean correct mis}"
FLAKY_VARIANTS="${FLAKY_VARIANTS:-correct mis}"
OUTAGE_VARIANTS="${OUTAGE_VARIANTS:-correct mis-limited mis-unlimited}"
REPEATS="${REPEATS:-3}"
RATE="${RATE:-500}"                         # events/s in every trial
SEND_S="${SEND_S:-60}"                      # seconds of sending in the poison and flaky parts
OUTAGE_SEND_S="${OUTAGE_SEND_S:-100}"       # seconds of sending in the outage part (the outage sits inside it)
OUTAGE_AT_S="${OUTAGE_AT_S:-20}"            # the outage starts this long after the trial starts
OUTAGE_S="${OUTAGE_S:-60}"                  # and lasts this long
MARK_EVERY="${MARK_EVERY:-100}"             # every 100th event is marked = 1 % (poison and flaky parts)
# Tier delays shortened from the default 5 s / 60 s / 10 min, so a record goes through all 3 tiers within one trial
# (each delay is jittered between half and the full value). The sequence is the same, only the clock is faster.
TIER_DELAYS_MS="${TIER_DELAYS_MS:-2000,10000,30000}"
RETRY_RATE="${RETRY_RATE:-100}"             # RETRY_MAX_RATE_PER_S of every variant except mis-unlimited (the default)
BATCH="${BATCH:-500}"                       # CONSUMER_MAX_BATCH_SIZE and SINK_MAX_ROWS
PARTITIONS="${PARTITIONS:-6}"               # partitions of every topic of a trial
REPLAY_RATE="${REPLAY_RATE:-1000}"          # dlq-replay --rate (records/s); its default 100/s would take minutes here
DRAIN_TIMEOUT_S="${DRAIN_TIMEOUT_S:-300}"   # longest wait for "nothing left to read" (main and retry groups)
GAP_S="${GAP_S:-10}"                        # quiet seconds between trials, so they are separate in Grafana
KEEP_DATA="${KEEP_DATA:-0}"                 # 1 = keep the trial's events and dlq_meta rows (default: deleted)
RESULTS_NAME="${RESULTS_NAME:-c9-retry-storm}"
POISON_CODE=22P05; FLAKY_CODE=40001; OUTAGE_CODE=ECONNREFUSED
API_PORT="${API_PORT:-8000}"; SINK_PORT="${SINK_PORT:-8001}"   # both scraped by Prometheus already
BASE_URL="http://localhost:$API_PORT"
PROM_URL="${PROM_URL:-http://localhost:9090}"
REGISTRY_URL="${REGISTRY_URL:-http://localhost:8081}"
PG_CONTAINER="${PG_CONTAINER:-ep-postgres}"; PG_USER="${PG_USER:-eventpulse}"; PG_DB="${PG_DB:-eventpulse}"
# Pinning (same as C3): api 0,6 | the consumer-sink 1,7 | brokers 2,8,3,9 | k6 4,10 | monitoring + Postgres +
# schema registry + the replay tool 5,11.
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
API_KEY="c9key"

# The API: the Stage 2 producer settings (acks=all, idempotent producer, key = event_id). Idempotency keys off:
# C9 is about the consumer side, and without them the API needs no Redis.
API_ENV="KAFKA_ACKS=-1 KAFKA_IDEMPOTENT=true KAFKA_COMPRESSION=none KAFKA_LINGER_MS=0 BATCH_MAX_MESSAGES=500 BATCH_MAX_WAIT_MS=5 BATCH_MAX_BYTES=900000 BATCH_MAX_IN_FLIGHT=1 KAFKA_KEY_MODE=event IDEM_ENABLED=false"
# The consumer-sink: the real sink (dedup on), main + retry-tier consumer in one process, DLQ on, retry tiers on.
# DEBUG_FAULTS=true is needed for FAULT_ERRORS, CLASSIFIER_OVERRIDE and POST /debug/faults. The other retry settings
# are the defaults, written out: 2 in-process retries, equal jitter, 3 attempts, backoff 100 ms .. 5 s for 20 s, then
# a 5 s pause.
SINK_ENV="SINK_ROLE=both CONSUMER_FROM_BEGINNING=true CONSUMER_PARTITIONS_CONCURRENTLY=2 CONSUMER_MAX_BATCH_SIZE=$BATCH SINK_MAX_ROWS=$BATCH PG_POOL_MAX=6 LAG_POLL_MS=1000 LOG_ENABLED=true SINK_DEDUP=true SINK_DLQ_ENABLED=true RETRY_TOPICS_ENABLED=true RETRY_TIER_DELAYS_MS=$TIER_DELAYS_MS RETRY_MAX_ATTEMPTS=3 RETRY_INPROCESS_ATTEMPTS=2 RETRY_JITTER=equal SINK_RETRY_BASE_MS=100 SINK_RETRY_MAX_MS=5000 SINK_TRANSIENT_RETRY_WINDOW_MS=20000 SINK_PAUSE_MS=5000 DLQ_SIZE_POLL_MS=1000 DEBUG_FAULTS=true"
# Anything of my shell that could change a run is removed (node --env-file .env does not override variables that are already set).
for k in KAFKA_ACKS KAFKA_IDEMPOTENT KAFKA_COMPRESSION KAFKA_LINGER_MS BATCH_MAX_MESSAGES BATCH_MAX_WAIT_MS BATCH_MAX_BYTES BATCH_MAX_IN_FLIGHT BATCH_MAX_QUEUE KAFKA_TOPIC KAFKA_KEY_MODE API_KEYS \
         IDEM_ENABLED IDEM_TTL_S IDEM_FAILURE_POLICY KAFKA_SEND_TIMEOUT_MS OCCURRED_AT_MAX_FUTURE_S OCCURRED_AT_MAX_PAST_DAYS SERIALIZATION \
         CONSUMER_TOPIC CONSUMER_GROUP_ID CONSUMER_FROM_BEGINNING CONSUMER_ASSIGNOR CONSUMER_PARTITIONS_CONCURRENTLY CONSUMER_MAX_BATCH_SIZE \
         CONSUMER_SESSION_TIMEOUT_MS CONSUMER_HEARTBEAT_INTERVAL_MS CONSUMER_REBALANCE_TIMEOUT_MS CONSUMER_MAX_BYTES CONSUMER_MAX_BYTES_PER_PARTITION \
         CONSUMER_MAX_WAIT_MS SINK_MAX_ROWS SINK_PROCESSING_DELAY_MS SINK_PROCESSING_DELAY_CHUNKS SINK_PROCESSING_DELAY_SKIP_CHUNKS SINK_DEDUP \
         SINK_NODEDUP_TABLE SINK_ROLE SINK_DLQ_ENABLED SINK_DLQ_TOPIC SINK_MAX_RETRIES SINK_RETRY_BASE_MS SINK_RETRY_MAX_MS \
         SINK_TRANSIENT_RETRY_WINDOW_MS SINK_PAUSE_MS RETRY_TOPICS RETRY_TOPICS_ENABLED RETRY_TIER_DELAYS_MS RETRY_MAX_ATTEMPTS \
         RETRY_MAX_RATE_PER_S RETRY_INPROCESS_ATTEMPTS RETRY_JITTER RETRY_GROUP_ID CLASSIFIER_OVERRIDE DLQ_SIZE_POLL_MS \
         CRASH_AT CRASH_AFTER_BATCHES DEBUG_FAULTS FAULTS FAULT_ERRORS PG_POOL_MAX LAG_POLL_MS METRICS_PORT KAFKA_CLIENT_ID PORT \
         DLQ_TOPIC DLQ_MAX_REPLAYS DLQ_REPLAY_RATE DLQ_REPLAY_TEXTFILE DLQ_REPLAY_DATABASE_URL; do unset "$k" || true; done

PART_NAMES="poison flaky outage"
for p in $PARTS; do grep -qw -- "$p" <<<"$PART_NAMES" || { echo "ERROR: unknown part '$p' (known: $PART_NAMES)" >&2; exit 1; }; done
for v in $POISON_VARIANTS; do grep -qw -- "$v" <<<"clean correct mis" || { echo "ERROR: unknown poison variant '$v'" >&2; exit 1; }; done
for v in $FLAKY_VARIANTS; do grep -qw -- "$v" <<<"correct mis" || { echo "ERROR: unknown flaky variant '$v'" >&2; exit 1; }; done
for v in $OUTAGE_VARIANTS; do grep -qwx -- "$v" <(tr ' ' '\n' <<<"correct mis-limited mis-unlimited") || { echo "ERROR: unknown outage variant '$v'" >&2; exit 1; }; done
[ $(( OUTAGE_AT_S + OUTAGE_S )) -lt "$OUTAGE_SEND_S" ] || { echo "ERROR: the outage must end before the sending ends (OUTAGE_AT_S + OUTAGE_S < OUTAGE_SEND_S)" >&2; exit 1; }
[ "$MARK_EVERY" -ge 2 ] || { echo "ERROR: MARK_EVERY must be >= 2" >&2; exit 1; }

variants_of() { case "$1" in poison) echo "$POISON_VARIANTS";; flaky) echo "$FLAKY_VARIANTS";; outage) echo "$OUTAGE_VARIANTS";; esac; }
# Variant order of repeat r: as listed in odd repeats, reversed in even ones, so a slow drift of the machine does
# not always hit the same variant first.
ordered() { local r="$1" v; v=$(variants_of "$2"); if [ $(( r % 2 )) = 0 ]; then tr ' ' '\n' <<<"$v" | tac | paste -sd' ' -; else echo "$v"; fi; }
send_s_of() { [ "$1" = outage ] && echo "$OUTAGE_SEND_S" || echo "$SEND_S"; }
mark_every_of() { case "$1/$2" in poison/clean|outage/*) echo 0;; *) echo "$MARK_EVERY";; esac; }
mark_of() { case "$1" in poison) echo c9poison;; flaky) echo c9flaky;; *) echo "";; esac; }
# What the sink is started with, per variant: the injected errors (FAULT_ERRORS, active from the start) and the
# override (CLASSIFIER_OVERRIDE). The outage part arms its errors later, through POST /debug/faults.
fault_errors_of() {
  case "$1/$2" in
    poison/clean) echo "";;
    poison/*)     echo "consumer:before-insert=${POISON_CODE}x*:marker=c9poison,retry:before-insert=${POISON_CODE}x*:marker=c9poison";;
    flaky/*)      echo "consumer:before-insert=${FLAKY_CODE}x*:marker=c9flaky";;
    outage/*)     echo "";;
  esac
}
override_of() {
  case "$1/$2" in
    poison/mis) echo "${POISON_CODE}=TRANSIENT_RECORD";;
    flaky/mis)  echo "${FLAKY_CODE}=PERMANENT_DB";;
    outage/mis-*) echo "${OUTAGE_CODE}=TRANSIENT_RECORD";;
    *) echo "";;
  esac
}
retry_rate_of() { [ "$2" = mis-unlimited ] && echo 0 || echo "$RETRY_RATE"; }
OUTAGE_ERRORS="consumer:before-insert=${OUTAGE_CODE}x*,retry:before-insert=${OUTAGE_CODE}x*"
# RUN_ID of one trial: 8 hex chars = c9 + part (1 hex) + variant (1 hex) + repeat (1 hex) + 3 hex of this invocation.
INVOCATION="$(printf '%03x' $(( $(date +%s) & 0xfff )))"
pnum() { case "$1" in poison) echo 1;; flaky) echo 2;; outage) echo 3;; esac; }
vnum() { case "$1" in clean) echo 1;; correct) echo 2;; mis) echo 3;; mis-limited) echo 4;; mis-unlimited) echo 5;; esac; }
run_id() { printf 'c9%01x%01x%01x%s' "$(pnum "$1")" "$(vnum "$2")" "$3" "$INVOCATION"; }

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"      # loadtests/k6/stage-3/C9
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
# Rough seconds per trial: processes start ~10 + k6 (SEND + 5) + drain (the longest tier chain is about the sum of
# the tier delays, 42 s) + audit ~10 + recovery (flaky/outage: 2 replays + drains, ~40 s; more for a big DLQ) + GAP.
TIER_SUM_S=$(( ( $(tr ',' '+' <<<"$TIER_DELAYS_MS") ) / 1000 ))
per_trial() {
  local s; s=$(send_s_of "$1")
  case "$1/$2" in
    poison/clean) echo $(( 10 + s + 5 + 10 + 10 + GAP_S ));;
    poison/*)     echo $(( 10 + s + 5 + TIER_SUM_S + 10 + GAP_S ));;
    flaky/*)      echo $(( 10 + s + 5 + TIER_SUM_S + 10 + 40 + GAP_S ));;
    outage/correct) echo $(( 10 + s + 5 + 30 + 10 + 40 + GAP_S ));;
    outage/*)     echo $(( 10 + s + 5 + TIER_SUM_S + 30 + 10 + 90 + GAP_S ));;
  esac
}
total=0; ntr=0
for p in $PARTS; do for v in $(variants_of "$p"); do total=$(( total + $(per_trial "$p" "$v") )); ntr=$(( ntr + 1 )); done; done
echo "== C9: $REPEATS repeats x $ntr trials ($PARTS); $RATE events/s; tiers ${TIER_DELAYS_MS} ms; marked 1 in $MARK_EVERY =="
echo "== expected total time: about $(( REPEATS * total / 60 )) min; results in $OUT =="
if [ "$DRY_RUN" = 1 ]; then
  echo "  API:    taskset -c $SERVER_CPUS node --env-file=.env dist/main.js, KAFKA_TOPIC=<T> API_KEYS=$API_KEY:<tenant> $API_ENV"
  echo "  sink:   taskset -c $SINK_CPUS, :$SINK_PORT, CONSUMER_TOPIC=<T> RETRY_TOPICS=<T>-retry-1,2,3 SINK_DLQ_TOPIC=<T>-dlq group c9-<run id> $SINK_ENV"
  echo "  k6:     pinned to $K6_CPUS, via loadtests/k6/runner.sh (SCRIPT=stage-3/C9/script.js)"
  echo "  outage: POST :$SINK_PORT/debug/faults {errors: $OUTAGE_ERRORS} at ${OUTAGE_AT_S}s, DELETE at $(( OUTAGE_AT_S + OUTAGE_S ))s"
  echo "  replay: pnpm dlq-replay replay --tenant <tenant> --dlq-topic <T>-dlq (dry run, then --execute --yes --rate $REPLAY_RATE, then again with --include-replayed)"
  echo "  pinning: brokers -> $KAFKA_CPUS, monitoring/Postgres/registry -> $MON_CPUS (docker update, restored at exit)"
  for rep in $(seq 1 "$REPEATS"); do
    for p in $PARTS; do
      for v in $(ordered "$rep" "$p"); do
        echo "  repeat $rep  $(printf '%-7s %-14s' "$p" "$v") RUN_ID $(run_id "$p" "$v" "$rep")  sends $(( RATE * $(send_s_of "$p") )) (marked 1/$(mark_every_of "$p" "$v"))  FAULT_ERRORS=[$(fault_errors_of "$p" "$v")]  CLASSIFIER_OVERRIDE=[$(override_of "$p" "$v")]  RETRY_MAX_RATE_PER_S=$(retry_rate_of "$p" "$v")  (~$(per_trial "$p" "$v") s)"
      done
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
LO() { echo "$1-0000-0000-0000-000000000000"; }
HI() { echo "$1-ffff-ffff-ffff-ffffffffffff"; }
alive() { [ -r "/proc/$1/stat" ] && ! awk '{exit ($3=="Z")?0:1}' "/proc/$1/stat"; }   # a killed child waiting to be reaped is not alive
now() { date +%s.%N; }
since() { awk -v a="$1" -v b="${2:-$(now)}" 'BEGIN{printf "%.1f", b-a}'; }

# Sum of one metric on the sink's /metrics page: name must match exactly (labels ignored), and the line must contain
# the label filter if one is given, e.g.  msum ep_sink_write_attempts_total 'consumer="main",result="error"'
msum() {
  curl -fsS --max-time 2 "localhost:$SINK_PORT/metrics" 2>/dev/null \
    | awk -v n="$1" -v f="${2:-}" '$1 !~ /^#/ { split($1, a, "{"); if (a[1]==n && (f=="" || index($1, f)>0)) s+=$NF } END{printf "%d", s+0}'
}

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
  # The C9 counter must be in the built sink, or the amplification columns stay 0.
  grep -rq "ep_sink_write_attempts_total" "$SINK_DIR/dist" 2>/dev/null \
    || die "consumer-sink dist has no ep_sink_write_attempts_total (added by C9): rebuild (pnpm --filter @eventpulse/consumer-sink build)"
  grep -rq "CLASSIFIER_OVERRIDE" "$REPO/packages/retry/dist" 2>/dev/null || die "packages/retry/dist has no CLASSIFIER_OVERRIDE: rebuild it"
  [ -f "$REPO/tools/dlq-replay/src/cli.ts" ] || die "tools/dlq-replay missing"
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
# Records a group still has to read on the topics matching a regex: sum(log end) - sum(committed). A partition with no
# committed offset ("-") counts from 0, so records that were never read are never hidden. Columns of --describe:
# GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG ...
group_backlog() {
  kg --describe --group "$1" 2>/dev/null \
    | awk -v re="$2" '$2 ~ re && $5 ~ /^[0-9]+$/ { e+=$5; if ($4 ~ /^[0-9]+$/) c+=$4; n++ } END{ if (n==0) print "NA"; else print e-c }'
}

# --- ingest-api and consumer-sink (one of each per trial) ---------------------------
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
start_sink() {   # start_sink <fault errors> <override> <retry rate>
  local f=()
  [ -n "$1" ] && f+=("FAULT_ERRORS=$1")
  [ -n "$2" ] && f+=("CLASSIFIER_OVERRIDE=$2")
  # shellcheck disable=SC2086
  ( cd "$SINK_DIR" && exec env KAFKA_BROKERS="$K_BROKERS" CONSUMER_TOPIC="$T" CONSUMER_GROUP_ID="$GROUP" \
      RETRY_TOPICS="$T-retry-1,$T-retry-2,$T-retry-3" SINK_DLQ_TOPIC="$T-dlq" RETRY_MAX_RATE_PER_S="$3" \
      METRICS_PORT="$SINK_PORT" KAFKA_CLIENT_ID="c9-sink" $SINK_ENV "${f[@]}" \
      taskset -c "$SINK_CPUS" node --env-file=.env dist/main.js ) >>"$CAP/$testid.sink.out" 2>&1 &
  SINK_PID=$!
  # Ready = the main consumer has its partitions (ep_consumer_rebalances_total >= 1) AND the retry-tier consumer
  # wrote its "joined group" line (it reads the tiers from the beginning, so nothing is missed if it joins late, but
  # a trial should start with both working).
  local i
  for i in $(seq 1 600); do
    if [ "$(msum ep_consumer_rebalances_total)" -ge 1 ] && grep -q "joined group $GROUP-retry" "$CAP/$testid.sink.out" 2>/dev/null; then return 0; fi
    alive "$SINK_PID" || return 1; sleep 0.1
  done
  return 1
}
stop_pid() { local p="${1:-}" _; [ -n "$p" ] || return 0; kill -TERM "$p" 2>/dev/null || true; for _ in $(seq 1 100); do alive "$p" || break; sleep 0.1; done; kill -KILL "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; }
stop_procs() { stop_pid "$SINK_PID"; stop_pid "$API_PID"; SINK_PID=""; API_PID=""; }

K6_PID=""; LAG_PID=""
# Rows of the trial that is running (for the EXIT trap): deleted unless KEEP_DATA=1, so an aborted run leaves no
# dead letters in dlq_meta that point at a topic that no longer exists.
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
  pkill -f "k6 run.*stage-3/C9/script.js" 2>/dev/null || true   # runner.sh's k6 child, if the subshell was killed first
  stop_procs; drop_trial_data; restore_pinning
}
trap cleanup EXIT

record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }

drain() {   # drain: wait until the main and the retry-tier groups have nothing left to read; prints seconds or NA
  local t0 i m r
  t0=$(now)
  for i in $(seq 1 $(( DRAIN_TIMEOUT_S / 2 ))); do
    m=$(group_backlog "$GROUP" "^$T\$"); r=$(group_backlog "$GROUP-retry" "^$T-retry-")
    # The retry group shows nothing ("NA") until a tier topic has records; with no record on any tier there is nothing to wait for.
    [ "$r" = NA ] && [ "$(( $(end_offsets "$T-retry-1") + $(end_offsets "$T-retry-2") + $(end_offsets "$T-retry-3") ))" = 0 ] && r=0
    if [ "$m" = 0 ] && [ "$r" = 0 ]; then since "$t0"; return 0; fi
    sleep 2
  done
  echo NA; return 1
}

# The sink's counters (the process is new in every trial, so its values ARE the trial's counts).
SINK_COUNTERS=(
  "ep_sink_write_attempts_total|consumer=\"main\",result=\"ok\""
  "ep_sink_write_attempts_total|consumer=\"main\",result=\"error\""
  "ep_sink_write_attempts_total|consumer=\"retry\",result=\"ok\""
  "ep_sink_write_attempts_total|consumer=\"retry\",result=\"error\""
  "ep_sink_write_attempt_rows_total|result=\"error\""
  "ep_consumer_retries_total|"
  "ep_retry_routed_total|"
  "ep_retry_rate_limited_total|"
  "ep_consumer_chunk_failures_total|reason=\"db_unavailable\""
  "ep_consumer_chunk_failures_total|reason=\"retry_rate_limited\""
  "ep_retry_processed_total|result=\"stored\""
  "ep_retry_processed_total|result=\"next_tier\""
  "ep_retry_processed_total|result=\"dlq\""
  "ep_dlq_published_total|"
  "ep_sink_rows_inserted_total|"
  "ep_sink_duplicates_total|"
)
sink_counts() { local m; for m in "${SINK_COUNTERS[@]}"; do printf '%s\t' "$(msum "${m%%|*}" "${m#*|}")"; done; }

replay() {   # replay <label> [extra args]: one dlq-replay call for this trial's dead letters; the JSON result goes to captures
  local label="$1"; shift
  ( cd "$REPO" && env KAFKA_BROKERS="$K_BROKERS" DLQ_TOPIC="$T-dlq" DLQ_REPLAY_TEXTFILE=off DLQ_REPLAY_OPERATOR=c9-run \
      taskset -c "$MON_CPUS" pnpm -s dlq-replay replay --tenant "$TENANT" --dlq-topic "$T-dlq" --json "$@" ) \
    >"$CAP/$testid.replay-$label.json" 2>>"$CAP/$testid.replay.err" || true
}
jget() { jq -r "$1 // \"NA\"" "$CAP/$testid.replay-$2.json" 2>/dev/null || echo NA; }

run_k6() {   # extra env names are forwarded to k6 by runner.sh
  ( cd "$RUNNER_DIR" && env RESULTS_ROOT="$HERE/results" RESULTS_NAME="$RESULTS_NAME" LABEL="$testid" SCRIPT="stage-3/C9/script.js" \
      RUN_ID="$rid" PART="$part" VARIANT="$variant" N_EVENTS="$N_EVENTS" RATE="$RATE" DURATION="$(( SEND_S_TRIAL + 5 ))s" \
      MARK="$(mark_of "$part")" MARK_EVERY="$EVERY" API_KEY="$API_KEY" PHASE=measured \
      BASE_URL="$BASE_URL" ROUTE="/healthz" ./runner.sh ) >>"$CAP/$testid.k6.out" 2>&1
}

# ---- 5. One trial -----------------------------------------------------------------
one_trial() {   # one_trial <part> <variant> <repeat>
  part="$1"; variant="$2"; local rep="$3" st=ok t0 t1 j drain_s v
  rid=$(run_id "$part" "$variant" "$rep"); testid="c9-$part-$variant-r$rep"
  T="c9-$rid"; GROUP="c9-$rid"; TENANT="c9-$rid"; CUR_TENANT="$TENANT"; CUR_DLQ="$T-dlq"
  SEND_S_TRIAL=$(send_s_of "$part"); N_EVENTS=$(( RATE * SEND_S_TRIAL )); EVERY=$(mark_every_of "$part" "$variant")
  echo; echo "== repeat $rep  $part / $variant  ($testid, RUN_ID $rid, topic $T) =="
  local t; for t in "$T" "$T-retry-1" "$T-retry-2" "$T-retry-3" "$T-dlq"; do recreate_topic "$t"; done
  start_api || die "ingest-api not ready (see $CAP/$testid.api.out)"
  start_sink "$(fault_errors_of "$part" "$variant")" "$(override_of "$part" "$variant")" "$(retry_rate_of "$part" "$variant")" \
    || die "consumer-sink not ready (see $CAP/$testid.sink.out)"
  echo "  sink up: FAULT_ERRORS=[$(fault_errors_of "$part" "$variant")] CLASSIFIER_OVERRIDE=[$(override_of "$part" "$variant")] RETRY_MAX_RATE_PER_S=$(retry_rate_of "$part" "$variant")"

  # The highest main-consumer lag of the trial, sampled every second from the sink's own gauge (cheap: one /metrics read).
  local lagf="$CAP/$testid.lag"; : >"$lagf"
  ( while :; do echo "$(date +%s) $(msum ep_consumer_lag)" >>"$lagf"; sleep 1; done ) & LAG_PID=$!

  t0=$(now)
  run_k6 & K6_PID=$!
  if [ "$part" = outage ]; then
    # The simulated outage: every write (main and retry tier) throws ECONNREFUSED between OUTAGE_AT_S and +OUTAGE_S.
    local ta tb
    ta=$(awk -v a="$t0" -v b="$OUTAGE_AT_S" 'BEGIN{printf "%.3f", a+b}'); tb=$(awk -v a="$t0" -v b="$(( OUTAGE_AT_S + OUTAGE_S ))" 'BEGIN{printf "%.3f", a+b}')
    while awk -v a="$(now)" -v b="$ta" 'BEGIN{exit !(a<b)}'; do sleep 0.2; done
    curl -fsS --max-time 2 -X POST -H 'content-type: application/json' -d "{\"errors\":\"$OUTAGE_ERRORS\"}" "localhost:$SINK_PORT/debug/faults" >/dev/null \
      || { echo "!! could not arm the outage"; st=ARM_FAILED; }
    record "$testid-outage-start" "$part/$variant" "$(date +%s)" "$(date +%s)" "$st"
    echo "  outage armed at +$(since "$t0")s"
    while awk -v a="$(now)" -v b="$tb" 'BEGIN{exit !(a<b)}'; do sleep 0.2; done
    curl -fsS --max-time 2 -X DELETE "localhost:$SINK_PORT/debug/faults" >/dev/null || { echo "!! could not disarm the outage"; st=DISARM_FAILED; }
    record "$testid-outage-end" "$part/$variant" "$(date +%s)" "$(date +%s)" "$st"
    echo "  outage disarmed at +$(since "$t0")s"
  fi
  wait "$K6_PID" || { st=K6_FAILED; echo "!! k6 failed - see $CAP/$testid.k6.out"; }
  K6_PID=""
  drain_s=$(drain) || { st=DRAIN_TIMEOUT; echo "!! not drained in ${DRAIN_TIMEOUT_S}s"; }
  kill "$LAG_PID" 2>/dev/null || true; wait "$LAG_PID" 2>/dev/null || true; LAG_PID=""
  t1=$(now)
  record "$testid" "$part/$variant" "${t0%.*}" "${t1%.*}" "$st"
  local max_lag; max_lag=$(awk '{if ($2>m) m=$2} END{print m+0}' "$lagf")

  # --- the trial as the classification left it (before any recovery) ---
  local counts; counts=$(sink_counts)
  v=$(pgfile audit.sql -v tenant="$TENANT" -v lo="$(LO "$rid")" -v hi="$(HI "$rid")" -v n="$N_EVENTS" -v every="$EVERY") || { v=""; st=SQL_FAILED; }
  [ -n "$v" ] || v=$(printf 'NA\t%.0s' 1 2 3 4 5 6 7 8 9)NA
  local r1 r2 r3 dk dm
  r1=$(end_offsets "$T-retry-1"); r2=$(end_offsets "$T-retry-2"); r3=$(end_offsets "$T-retry-3"); dk=$(end_offsets "$T-dlq")
  # dlq_meta of this trial: rows, rows per class ("CLASS:n;..."), the highest tier attempt count of a dead letter.
  dm=$(pgq "select count(*), coalesce((select string_agg(error_class || ':' || c, ';' order by error_class) from (select error_class, count(*) c from dlq_meta where dlq_topic = '$T-dlq' group by 1) x), '-'), coalesce(max(attempts), 0) from dlq_meta where dlq_topic = '$T-dlq'" | tr '|' '\t') || dm=$'NA\tNA\tNA'
  # k6 view (lap JSON written by runner.sh with --summary-export).
  j=$(find "$OUT" -name "${testid}_*-lap.json" 2>/dev/null | sort | tail -1)
  kv() { [ -n "$j" ] && jq -r "(.metrics[\"$1\"].$2 // .metrics[\"$1\"].values.$2 // 0)" "$j" 2>/dev/null || echo NA; }
  local sent ok drops; sent=$(kv c9_sent count); ok=$(kv resp_202 count); drops=$(kv dropped_iterations count)
  echo "  audit (rows healthy marked stored_twice missing_healthy missing_marked extra p50 p99 max): $(tr '\t' ' ' <<<"$v")"
  echo "  kafka: retry tiers $r1 / $r2 / $r3, dlq $dk | dlq_meta $(tr '\t' ' ' <<<"$dm") | max lag $max_lag | drained in ${drain_s}s"

  # --- recovery (flaky and outage): the cause is gone, replay the DLQ, check it, replay again (idempotent?) ---
  local dry_sel=NA dry_fail=NA rep_n=NA rep_fail=NA v2="" rep2_n=NA dup0=NA dup2=NA v3=""
  if [ "$part" != poison ]; then
    curl -fsS --max-time 2 -X DELETE "localhost:$SINK_PORT/debug/faults" >/dev/null || true
    replay dry
    dry_sel=$(jget .counts.selected dry); dry_fail=$(jget .plan.wouldFail dry)
    echo "  replay dry run: selected $dry_sel, would fail the pre-check $dry_fail"
    if [ "$dry_sel" != NA ] && [ "$dry_sel" -gt 0 ]; then
      replay exec --execute --yes --rate "$REPLAY_RATE"
      rep_n=$(jget .counts.replayed exec); rep_fail=$(jget .counts.failed exec)
      drain >/dev/null || { st=REPLAY_DRAIN_TIMEOUT; echo "!! replay not drained"; }
      v2=$(pgfile audit.sql -v tenant="$TENANT" -v lo="$(LO "$rid")" -v hi="$(HI "$rid")" -v n="$N_EVENTS" -v every="$EVERY" || true)
      # The same dead letters once more: every row is already stored, so this must add no row and only duplicates.
      dup0=$(msum ep_sink_duplicates_total)
      replay again --include-replayed --execute --yes --rate "$REPLAY_RATE"
      rep2_n=$(jget .counts.replayed again)
      drain >/dev/null || { st=REPLAY_DRAIN_TIMEOUT; echo "!! second replay not drained"; }
      dup2=$(msum ep_sink_duplicates_total)
      v3=$(pgfile audit.sql -v tenant="$TENANT" -v lo="$(LO "$rid")" -v hi="$(HI "$rid")" -v n="$N_EVENTS" -v every="$EVERY" || true)
      echo "  replay: replayed $rep_n (failed $rep_fail); after: $(cut -f1,5,6 <<<"$v2" | tr '\t' ' ') (rows missing_healthy missing_marked)"
      echo "  replay again: replayed $rep2_n, new duplicates $(( dup2 - dup0 )), rows $(cut -f1 <<<"$v3")"
    fi
    record "$testid-recovery" "$part/$variant" "${t1%.*}" "$(date +%s)" "$st"
  fi

  # --- one line in trials.tsv ---
  # retry_amp = records written to the tiers per record that entered tier 1 (1 = stored on the first retry, 3 = went
  # through every tier). attempts_per_1k = write transactions per 1,000 stored rows (the clean control is the base).
  local c=($counts) att_total rows_now retry_amp att_per_1k
  att_total=$(( ${c[0]} + ${c[1]} + ${c[2]} + ${c[3]} )); rows_now=$(cut -f1 <<<"$v")
  retry_amp=$(awk -v a="$(( r1 + r2 + r3 ))" -v b="$r1" 'BEGIN{ if (b>0) printf "%.2f", a/b; else print "NA" }')
  att_per_1k=$(awk -v a="$att_total" -v b="$rows_now" 'BEGIN{ if (b+0>0) printf "%.1f", 1000*a/b; else print "NA" }')
  local after="NA"$'\t'"NA"$'\t'"NA"; [ -n "$v2" ] && after="$(cut -f1,5,6 <<<"$v2")"
  local rows3="NA"; [ -n "$v3" ] && rows3="$(cut -f1 <<<"$v3")"
  local newdup="NA"; [ "$dup0" != NA ] && newdup=$(( dup2 - dup0 ))
  printf '%s\t' "$testid" "$part" "$variant" "$rep" "${t0%.*}" "${t1%.*}" "$st" "$N_EVENTS" "$EVERY" "$sent" "$ok" "$drops" >>"$TRIALS_TSV"
  printf '%s\t' "$v" "$max_lag" "$drain_s" "$r1" "$r2" "$r3" "$dk" "$dm" >>"$TRIALS_TSV"
  printf '%s' "$counts" >>"$TRIALS_TSV"
  printf '%s\t' "$retry_amp" "$att_per_1k" "$dry_sel" "$dry_fail" "$rep_n" "$rep_fail" "$after" "$rep2_n" "$newdup" >>"$TRIALS_TSV"
  printf '%s\n' "$rows3" >>"$TRIALS_TSV"

  # One summary row per k6 pass (shared analyzer). --rows = rows stored for the trial in the end (after the replay
  # when there was one), so the analyzer's "accepted vs stored" audit shows what the classification lost for good.
  local final_rows="$rows_now"; [ -n "$v2" ] && final_rows="$(cut -f1 <<<"$v2")"
  if [ -n "$j" ]; then
    python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase measured --rate "$RATE" --var "part=$part" --var "variant=$variant" \
      --extra "repeat=$rep" --extra "retry_records=$(( r1 + r2 + r3 ))" --extra "dlq=$dk" --extra "retry_amp=$retry_amp" \
      --extra "attempts_per_1k=$att_per_1k" --rows "$(sed 's/NA/0/' <<<"$final_rows")" \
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
  echo "experiment: C9   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo n/a) $(git -C "$REPO" status --porcelain 2>/dev/null | wc -l) dirty files"
  echo "kernel: $(uname -r)   node: $(node -v 2>/dev/null)   k6: $(k6 version 2>/dev/null | head -1)"
  echo "settings: PARTS=$PARTS REPEATS=$REPEATS RATE=$RATE SEND_S=$SEND_S OUTAGE_SEND_S=$OUTAGE_SEND_S OUTAGE_AT_S=$OUTAGE_AT_S OUTAGE_S=$OUTAGE_S MARK_EVERY=$MARK_EVERY"
  echo "settings: TIER_DELAYS_MS=$TIER_DELAYS_MS RETRY_RATE=$RETRY_RATE BATCH=$BATCH PARTITIONS=$PARTITIONS REPLAY_RATE=$REPLAY_RATE"
  echo "variants: poison [$POISON_VARIANTS] flaky [$FLAKY_VARIANTS] outage [$OUTAGE_VARIANTS]"
  echo "codes: poison $POISON_CODE flaky $FLAKY_CODE outage $OUTAGE_CODE"
  echo "pinning: api $SERVER_CPUS | sink $SINK_CPUS | brokers $KAFKA_CPUS | k6 $K6_CPUS | monitoring/pg/registry/replay $MON_CPUS"
  echo "api env: $API_ENV"
  echo "sink env: $SINK_ENV"
  echo "postgres: $(pgq 'show server_version' | tr -d ' ')"
  echo "invocation: $INVOCATION (RUN_ID = c9 + part + variant + repeat + this)"
} >"$OUT/env.txt"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
[ -f "$TRIALS_TSV" ] || printf '%s\n' "testid	part	variant	repeat	start_epoch	end_epoch	status	n_events	mark_every	sent	accepted	dropped	rows	healthy_rows	marked_rows	stored_twice	missing_healthy	missing_marked	extra	healthy_p50_s	healthy_p99_s	healthy_max_s	max_lag	drain_s	kafka_retry1	kafka_retry2	kafka_retry3	kafka_dlq	dlq_meta_rows	dlq_classes	dlq_max_attempts	wa_main_ok	wa_main_err	wa_retry_ok	wa_retry_err	err_rows	inproc_retries	routed_tier1	rate_limited	chunkfail_db	chunkfail_rl	tier_stored	tier_next	tier_dlq	dlq_published	rows_inserted	duplicates	retry_amp	attempts_per_1k	replay_selected	replay_would_fail	replayed	replay_failed	rows_after_replay	missing_healthy_after	missing_marked_after	replayed_again	dups_from_replay_again	rows_after_replay_again" >"$TRIALS_TSV"

for c in $KAFKA_CONTAINERS; do pin_container "$c" "$KAFKA_CPUS"; done
for c in $MON_CONTAINERS; do pin_container "$c" "$MON_CPUS"; done

for rep in $(seq 1 "$REPEATS"); do
  for p in $PARTS; do
    for v in $(ordered "$rep" "$p"); do one_trial "$p" "$v" "$rep"; done
  done
done

echo; echo "== trials ($TRIALS_TSV) =="
cut -f2,3,4,7,13,17,18,23,25-28,33,35,48,49,52,55,56,58 "$TRIALS_TSV" | column -t -s $'\t' 2>/dev/null || cat "$TRIALS_TSV"
echo; echo "== healthy events missing at the end (must be 0 in every trial; after the replay where there is one): $(awk -F'\t' 'NR>1 { m = ($55 != "NA" && $55 != "") ? $55 : $17; if (m != 0) n++ } END{print n+0}' "$TRIALS_TSV") trial(s)"
echo; echo "== k6 passes ($SUMMARY) =="; python3 "$ANALYZE" table "$SUMMARY" 2>/dev/null || echo "(no summary rows)"
echo; echo "Done. Zoom Grafana to the times in $RUNS_TSV (epoch seconds; -outage-start/-outage-end rows mark the outage, -recovery rows the replays)."
