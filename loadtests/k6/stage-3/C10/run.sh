#!/usr/bin/env bash
# C10: Schema compatibility
# ONE command runs everything:
#     ./run.sh            3 repeats x (registry + ci + decode + 3 live trials), about 16 min (DRY_RUN=1 prints it)
#
# Four parts, every repeat runs all of them in this order:
#
#   registry  c10.mjs: 14 schema changes (schemas/changes.json, each = schemas/base.avsc with ONE change) x 5 levels
#             (BACKWARD, BACKWARD_TRANSITIVE, FORWARD, FULL, FULL_TRANSITIVE) on throw-away subjects. Per pair the
#             registry's verdict with its reasons (POST /compatibility ...?verbose=true) and what a real registration
#             answers (HTTP status, error code). -> registry.tsv
#   ci        the REAL CI tool (tools/schema-check `check --candidate`, what `make schema-check` and the CI job run) once
#             per change under FULL_TRANSITIVE (the project's level) and BACKWARD (the registry's default), with a
#             SCHEMAS_DIR made for that change; plus `fixtures` on the repo's own schemas/. Output and exit code. -> ci.tsv
#   decode    c10.mjs: the bypass. Every change is registered under NONE, so the incompatible bytes really exist with
#             registry ids; then the OLD reader (base) decodes the candidate's records and the NEW reader (candidate)
#             decodes base records, the same way EventSerde does (writer schema fetched by id, createResolver,
#             fromBuffer). Then the subject goes back to FULL_TRANSITIVE and one more harmless version is tested on
#             top of the bypassed one. -> decode.tsv
#   live      the real pipeline: k6 -> ingest-api (Avro, writer = v1 or v2 of schemas/events) -> Kafka -> TWO
#             consumer-sinks on the same topic, each in its own group and with its own reader schema (SCHEMAS_DIR):
#               new-data       API writes v2; sink a reads with v1 (old consumer), sink b with v2 (new consumer)
#               old-data       API writes v1; sink a v1, sink b v2 (new consumer on old data, like a replay)
#               rename-reader  API writes v2; sink a v2 (control), sink b with v2 where `type` is renamed to
#                              `event_type` WITHOUT an alias (schemas/live/v2-rename-type.avsc, never registered)
#             Per trial: rows in Postgres, per sink the records decoded by writer schema id, deserialization failures
#             by reason, dead letters, and the first decode error in its log. -> live.tsv, summary.tsv
#
# Usage:  DRY_RUN=1 ./run.sh                                                         print the plan, run nothing
#         PARTS="registry decode" REPEATS=1 RESULTS_NAME=c10-trial ./run.sh          trial, no services (never quote it)
#         PARTS=live LIVE_VARIANTS=rename-reader REPEATS=1 RESULTS_NAME=c10-trial ./run.sh   one live trial
#
# Env knobs: PARTS, LIVE_VARIANTS, REPEATS, LEVELS, CI_LEVELS, COPIES, RATE, SEND_S, PARTITIONS, DRAIN_TIMEOUT_S,
#            GAP_S, KEEP_DATA, RESULTS_NAME, DRY_RUN (see README).
set -euo pipefail

# ---- 1. Settings (override from the environment) ------------------------------
PARTS="${PARTS:-registry ci decode live}"
LIVE_VARIANTS="${LIVE_VARIANTS:-new-data old-data rename-reader}"
REPEATS="${REPEATS:-3}"
LEVELS="${LEVELS:-BACKWARD BACKWARD_TRANSITIVE FORWARD FULL FULL_TRANSITIVE}"   # registry part
CI_LEVELS="${CI_LEVELS:-FULL_TRANSITIVE BACKWARD}"                               # ci part: the project's level and the registry default
COPIES="${COPIES:-100}"                     # decode part: each sample record is written this many times
RATE="${RATE:-200}"                         # live part: events/s (correctness, not load: kept low)
SEND_S="${SEND_S:-30}"                      # live part: seconds of sending
PARTITIONS="${PARTITIONS:-3}"               # partitions of every live topic
DRAIN_TIMEOUT_S="${DRAIN_TIMEOUT_S:-120}"   # longest wait until both sink groups have nothing left to read
GAP_S="${GAP_S:-10}"                        # quiet seconds after each live trial, so they are separate in Grafana
KEEP_DATA="${KEEP_DATA:-0}"                 # 1 = keep the trial's events and dlq_meta rows (default: deleted)
RESULTS_NAME="${RESULTS_NAME:-c10-schema-compat}"
API_PORT="${API_PORT:-8000}"; SINK_A_PORT="${SINK_A_PORT:-8001}"; SINK_B_PORT="${SINK_B_PORT:-8002}"   # all scraped by Prometheus
BASE_URL="http://localhost:$API_PORT"
PROM_URL="${PROM_URL:-http://localhost:9090}"
REGISTRY_URL="${REGISTRY_URL:-http://localhost:8081}"
PG_CONTAINER="${PG_CONTAINER:-ep-postgres}"; PG_USER="${PG_USER:-eventpulse}"; PG_DB="${PG_DB:-eventpulse}"
# Pinning (taskset only; C10 is about correctness, so the containers are NOT moved): api 0,6 | sink a 1 | sink b 7 |
# k6 4,10 | c10.mjs and the CI tool 5,11.
SERVER_CPUS="${SERVER_CPUS:-0,6}"
SINK_A_CPUS="${SINK_A_CPUS:-1}"
SINK_B_CPUS="${SINK_B_CPUS:-7}"
export K6_CPUS="${K6_CPUS:-4,10}"
TOOL_CPUS="${TOOL_CPUS:-5,11}"
DRY_RUN="${DRY_RUN:-0}"
RETENTION_MS="${RETENTION_MS:-86400000}"
K_BROKERS="${KAFKA_BROKERS:-localhost:9092,localhost:9094,localhost:9096}"
BOOTSTRAP_INT="kafka1:19092,kafka2:19092,kafka3:19092"        # for the CLI tools inside the containers
API_KEY="c10key"

# The API: the Stage 2 producer settings, Avro on (SERIALIZATION=avro is the default, written out), idempotency off.
API_ENV="KAFKA_ACKS=-1 KAFKA_IDEMPOTENT=true KAFKA_COMPRESSION=none KAFKA_LINGER_MS=0 BATCH_MAX_MESSAGES=500 BATCH_MAX_WAIT_MS=5 BATCH_MAX_BYTES=900000 BATCH_MAX_IN_FLIGHT=1 KAFKA_KEY_MODE=event IDEM_ENABLED=false SERIALIZATION=avro"
# The consumer-sinks: main consumer only (SINK_ROLE=main, retry tiers off: a schema error is PERMANENT_SCHEMA and goes
# straight to the DLQ anyway), DLQ on, dedup on (both sinks write the SAME rows: the second one counts duplicates).
SINK_ENV="SINK_ROLE=main RETRY_TOPICS_ENABLED=false CONSUMER_FROM_BEGINNING=true CONSUMER_PARTITIONS_CONCURRENTLY=1 CONSUMER_MAX_BATCH_SIZE=500 SINK_MAX_ROWS=500 PG_POOL_MAX=4 LAG_POLL_MS=1000 LOG_ENABLED=true SINK_DEDUP=true SINK_DLQ_ENABLED=true SINK_ACCEPT_JSON=false DLQ_SIZE_POLL_MS=1000"
# Anything of my shell that could change a run is removed (node --env-file .env does not override variables that are already set).
for k in KAFKA_ACKS KAFKA_IDEMPOTENT KAFKA_COMPRESSION KAFKA_LINGER_MS BATCH_MAX_MESSAGES BATCH_MAX_WAIT_MS BATCH_MAX_BYTES BATCH_MAX_IN_FLIGHT BATCH_MAX_QUEUE KAFKA_TOPIC KAFKA_KEY_MODE API_KEYS \
         IDEM_ENABLED IDEM_TTL_S IDEM_FAILURE_POLICY KAFKA_SEND_TIMEOUT_MS OCCURRED_AT_MAX_FUTURE_S OCCURRED_AT_MAX_PAST_DAYS SERIALIZATION \
         SCHEMAS_DIR SCHEMA_SUBJECT SCHEMA_REGISTRY_URL SCHEMA_REGISTRY_TIMEOUT_MS SCHEMA_INIT_RETRY_MAX_MS SINK_ACCEPT_JSON \
         CONSUMER_TOPIC CONSUMER_GROUP_ID CONSUMER_FROM_BEGINNING CONSUMER_ASSIGNOR CONSUMER_PARTITIONS_CONCURRENTLY CONSUMER_MAX_BATCH_SIZE \
         CONSUMER_SESSION_TIMEOUT_MS CONSUMER_HEARTBEAT_INTERVAL_MS CONSUMER_REBALANCE_TIMEOUT_MS CONSUMER_MAX_BYTES CONSUMER_MAX_BYTES_PER_PARTITION \
         CONSUMER_MAX_WAIT_MS SINK_MAX_ROWS SINK_PROCESSING_DELAY_MS SINK_PROCESSING_DELAY_CHUNKS SINK_PROCESSING_DELAY_SKIP_CHUNKS SINK_DEDUP \
         SINK_NODEDUP_TABLE SINK_ROLE SINK_DLQ_ENABLED SINK_DLQ_TOPIC SINK_MAX_RETRIES SINK_RETRY_BASE_MS SINK_RETRY_MAX_MS \
         SINK_TRANSIENT_RETRY_WINDOW_MS SINK_PAUSE_MS RETRY_TOPICS RETRY_TOPICS_ENABLED RETRY_TIER_DELAYS_MS RETRY_MAX_ATTEMPTS \
         RETRY_MAX_RATE_PER_S RETRY_INPROCESS_ATTEMPTS RETRY_JITTER RETRY_GROUP_ID CLASSIFIER_OVERRIDE DLQ_SIZE_POLL_MS \
         CRASH_AT CRASH_AFTER_BATCHES DEBUG_FAULTS FAULTS FAULT_ERRORS PG_POOL_MAX LAG_POLL_MS METRICS_PORT KAFKA_CLIENT_ID PORT; do unset "$k" || true; done

PART_NAMES="registry ci decode live"
for p in $PARTS; do grep -qw -- "$p" <<<"$PART_NAMES" || { echo "ERROR: unknown part '$p' (known: $PART_NAMES)" >&2; exit 1; }; done
for v in $LIVE_VARIANTS; do grep -qwx -- "$v" <(tr ' ' '\n' <<<"new-data old-data rename-reader") || { echo "ERROR: unknown live variant '$v'" >&2; exit 1; }; done
has_part() { grep -qw -- "$1" <<<"$PARTS"; }

# What each live variant runs: the schema files of the API's SCHEMAS_DIR (the LAST one is its writer schema) and of
# each sink's (the last one is its reader schema). Paths are relative to the repo's schemas/ or to ./schemas.
api_files_of()    { case "$1" in old-data) echo "events/v1.avsc";; *) echo "events/v1.avsc events/v2.avsc";; esac; }
sink_a_files_of() { case "$1" in rename-reader) echo "events/v1.avsc events/v2.avsc";; *) echo "events/v1.avsc";; esac; }
sink_b_files_of() { case "$1" in rename-reader) echo "events/v1.avsc events/v2.avsc live/v2-rename-type.avsc";; *) echo "events/v1.avsc events/v2.avsc";; esac; }
last_of() { awk '{print $NF}' <<<"$1"; }
# Variant order of repeat r: as listed in odd repeats, reversed in even ones (drift never hits the same one first).
ordered() { if [ $(( $1 % 2 )) = 0 ]; then tr ' ' '\n' <<<"$LIVE_VARIANTS" | tac | paste -sd' ' -; else echo "$LIVE_VARIANTS"; fi; }
INVOCATION="$(printf '%03x' $(( $(date +%s) & 0xfff )))"
PREFIX="c10-$INVOCATION"                   # every registry subject this run creates starts with it (cleanup by prefix)
vnum() { case "$1" in new-data) echo 1;; old-data) echo 2;; rename-reader) echo 3;; esac; }
run_id() { printf 'c10%01x%01x%s' "$(vnum "$1")" "$2" "$INVOCATION"; }   # 8 hex chars

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"      # loadtests/k6/stage-3/C10
STAGE_DIR="$(dirname "$HERE")"
RUNNER_DIR="$(dirname "$STAGE_DIR")"
ANALYZE="$RUNNER_DIR/analyze.py"
REPO="$(cd "$RUNNER_DIR/../.." && pwd)"
API_DIR="$REPO/services/ingest-api"
SINK_DIR="$REPO/services/consumer-sink"
CLI="$REPO/tools/schema-check/src/cli.ts"
HARNESS="$HERE/c10.mjs"
OUT="$HERE/results/$RESULTS_NAME"
CAP="$OUT/captures"; RUNS_TSV="$OUT/runs.tsv"; SUMMARY="$OUT/summary.tsv"; LIVE_TSV="$OUT/live.tsv"; CI_TSV="$OUT/ci.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }

# ---- 3. Plan / dry run ---------------------------------------------------------
NCH=$(grep -c '"id":' "$HERE/schemas/changes.json")
per_repeat_s() {
  local s=0
  has_part registry && s=$(( s + 10 ))
  has_part ci && s=$(( s + NCH * $(wc -w <<<"$CI_LEVELS") + 5 ))
  has_part decode && s=$(( s + 10 ))
  has_part live && s=$(( s + $(wc -w <<<"$LIVE_VARIANTS") * (15 + 10 + SEND_S + 5 + 15 + 10 + GAP_S) ))
  echo "$s"
}
echo "== C10: $REPEATS repeats of [$PARTS]; $NCH changes; levels [$LEVELS]; CI levels [$CI_LEVELS]; live [$LIVE_VARIANTS] at $RATE events/s for ${SEND_S}s =="
echo "== expected total time: about $(( (REPEATS * $(per_repeat_s) + 59) / 60 )) min; results in $OUT =="
if [ "$DRY_RUN" = 1 ]; then
  echo "  registry: node c10.mjs registry --levels \"$LEVELS\" (subjects $PREFIX-r<R>-<change>-<level>, hard-deleted after each pair)"
  echo "  ci:       SCHEMAS_DIR=<one dir per change/level> node tools/schema-check/src/cli.ts check --candidate <file>, for [$CI_LEVELS]; then cli.ts fixtures on schemas/"
  echo "  decode:   node c10.mjs decode --copies $COPIES (subjects $PREFIX-r<R>-dec-<change> at NONE, then FULL_TRANSITIVE)"
  echo "  live:     API taskset -c $SERVER_CPUS, :$API_PORT; sink a taskset -c $SINK_A_CPUS, :$SINK_A_PORT; sink b taskset -c $SINK_B_CPUS, :$SINK_B_PORT; k6 on $K6_CPUS"
  echo "            subject $PREFIX-live-<run id> (v1, v2 at FULL_TRANSITIVE); topics c10-<run id>, c10-<run id>-dlq-a, -dlq-b ($PARTITIONS partitions, RF 3)"
  echo "            API env: $API_ENV"
  echo "            sink env: $SINK_ENV"
  for rep in $(seq 1 "$REPEATS"); do
    for p in registry ci decode; do has_part "$p" && echo "  repeat $rep  $p"; done
    if has_part live; then
      for v in $(ordered "$rep"); do
        echo "  repeat $rep  live $(printf '%-14s' "$v") RUN_ID $(run_id "$v" "$rep")  API writes $(last_of "$(api_files_of "$v")")  sink a reads $(last_of "$(sink_a_files_of "$v")")  sink b reads $(last_of "$(sink_b_files_of "$v")")  sends $(( RATE * SEND_S ))"
      done
    fi
  done
  exit 0
fi

# ---- 4. Helpers -----------------------------------------------------------------
live_broker() { docker ps --format '{{.Names}}' | grep -E '^ep-kafka[0-9]+$' | sort | head -1; }
kt() { timeout "${TMO:-20}" docker exec "$(live_broker)" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP_INT" "$@"; }
kg() { timeout "${TMO:-20}" docker exec "$(live_broker)" /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP_INT" "$@"; }
pgq() { docker exec "$PG_CONTAINER" psql -U "$PG_USER" -d "$PG_DB" -tAc "$1"; }
alive() { [ -r "/proc/$1/stat" ] && ! awk '{exit ($3=="Z")?0:1}' "/proc/$1/stat"; }   # a killed child waiting to be reaped is not alive
now() { date +%s.%N; }
since() { awk -v a="$1" -v b="${2:-$(now)}" 'BEGIN{printf "%.1f", b-a}'; }
harness() { taskset -c "$TOOL_CPUS" env SCHEMA_REGISTRY_URL="$REGISTRY_URL" node "$HARNESS" "$@"; }

# Sum of one metric on a /metrics page (port), name exact, optional label filter, e.g. msum 8001 ep_sink_rows_inserted_total
msum() {
  curl -fsS --max-time 2 "localhost:$1/metrics" 2>/dev/null \
    | awk -v n="$2" -v f="${3:-}" '$1 !~ /^#/ { split($1, a, "{"); if (a[1]==n && (f=="" || index($1, f)>0)) s+=$NF } END{printf "%d", s+0}'
}
# "value:count;..." of one label of a metric, e.g. mlabels 8001 ep_schema_records_decoded_total writer_id -> "3:6000;4:12"
mlabels() {
  curl -fsS --max-time 2 "localhost:$1/metrics" 2>/dev/null \
    | awk -v n="$2" -v l="$3" '$1 !~ /^#/ { split($1, a, "{"); if (a[1]!=n) next; v="?"; if (match($1, l "=\"[^\"]*\"")) v=substr($1, RSTART+length(l)+2, RLENGTH-length(l)-3); if ($NF+0 > 0) out = out (out==""?"":";") v ":" ($NF+0) } END{print (out==""?"-":out)}'
}

preflight() {
  for c in taskset curl node python3 awk jq timeout; do command -v "$c" >/dev/null || die "'$c' not found in PATH"; done
  [ -f "$REPO/packages/schema/dist/index.js" ] || die "packages/schema/dist missing: pnpm --filter @eventpulse/schema build"
  [ -f "$CLI" ] || die "$CLI missing"
  curl -fsS --max-time 3 "$REGISTRY_URL/subjects" >/dev/null \
    || die "schema registry not reachable at $REGISTRY_URL (start the stack: docker compose -f infra/compose/docker-compose.yml -f infra/compose/docker-compose.kafka.yml up -d)"
  has_part live || return 0
  for c in k6 docker ss; do command -v "$c" >/dev/null || die "'$c' not found in PATH"; done
  [ -x "$RUNNER_DIR/runner.sh" ] || die "$RUNNER_DIR/runner.sh missing or not executable"
  [ -f "$ANALYZE" ] || die "$ANALYZE missing"
  curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null || die "Prometheus not ready at $PROM_URL"
  local c n=0
  for c in $(docker ps -a --format '{{.Names}}' | grep -E '^ep-kafka[0-9]+$'); do
    [ "$(docker inspect -f '{{.State.Health.Status}}' "$c")" = healthy ] || die "$c is not healthy"; n=$(( n + 1 ))
  done
  [ "$n" = 3 ] || die "expected 3 broker containers, found $n"
  kt --list >/dev/null || die "kafka-topics.sh inside a broker failed"
  pgq "select 1" >/dev/null || die "cannot run psql in container $PG_CONTAINER"
  pgq "select 1 from information_schema.tables where table_name='dlq_meta'" | grep -q 1 || die "dlq_meta missing: run the migrations"
  local p
  for p in "$API_PORT" "$SINK_A_PORT" "$SINK_B_PORT"; do
    ss -ltn "sport = :$p" | grep -q LISTEN && die "something already listens on :$p (an old ingest-api or consumer-sink?). Stop it first"
  done
  local d
  for d in "$API_DIR" "$SINK_DIR"; do
    [ -f "$d/dist/main.js" ] || die "$d/dist/main.js missing: build it (pnpm --filter @eventpulse/$(basename "$d") build)"
    [ -f "$d/.env" ] || die "$d/.env missing"
  done
  grep -rq "ep_schema_records_decoded_total" "$SINK_DIR/dist" 2>/dev/null \
    || die "consumer-sink dist has no ep_schema_records_decoded_total (added by C10): rebuild (pnpm --filter @eventpulse/consumer-sink build)"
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
end_offsets() {   # end_offsets <topic>: total records in the topic
  docker exec "$(live_broker)" /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server "$BOOTSTRAP_INT" --topic "$1" --time -1 2>/dev/null \
    | awk -F: '{s+=$3} END{printf "%d", s+0}'
}
# Records a group still has to read on one topic: sum(log end) - sum(committed); a partition never committed counts from 0.
group_backlog() {
  kg --describe --group "$1" 2>/dev/null \
    | awk -v t="$2" '$2 == t && $5 ~ /^[0-9]+$/ { e+=$5; if ($4 ~ /^[0-9]+$/) c+=$4; n++ } END{ if (n==0) print "NA"; else print e-c }'
}

# --- ingest-api and the two consumer-sinks (one of each per live trial) ---------------------------
API_PID=""; SINK_A_PID=""; SINK_B_PID=""
start_api() {   # start_api <SCHEMAS_DIR>
  # shellcheck disable=SC2086
  ( cd "$API_DIR" && exec env KAFKA_BROKERS="$K_BROKERS" KAFKA_TOPIC="$T" API_KEYS="$API_KEY:$TENANT" $API_ENV \
      SCHEMAS_DIR="$1" SCHEMA_SUBJECT="$SUBJ" SCHEMA_REGISTRY_URL="$REGISTRY_URL" \
      taskset -c "$SERVER_CPUS" node --env-file=.env dist/main.js ) >>"$CAP/$testid.api.out" 2>&1 &
  API_PID=$!
  local _
  # /readyz waits for the writer schema id (S3-F7): a writer schema the registry does not have never gets ready.
  for _ in $(seq 1 300); do curl -fsS --max-time 1 "$BASE_URL/readyz" >/dev/null 2>&1 && return 0; alive "$API_PID" || break; sleep 0.1; done
  return 1
}
start_sink() {   # start_sink <a|b> <port> <cpus> <SCHEMAS_DIR>; sets SINK_<A|B>_PID
  local name="$1" port="$2" cpus="$3" dir="$4" pid i
  # shellcheck disable=SC2086
  ( cd "$SINK_DIR" && exec env KAFKA_BROKERS="$K_BROKERS" CONSUMER_TOPIC="$T" CONSUMER_GROUP_ID="$GROUP-$name" SINK_DLQ_TOPIC="$T-dlq-$name" \
      METRICS_PORT="$port" KAFKA_CLIENT_ID="c10-sink-$name" SCHEMAS_DIR="$dir" SCHEMA_SUBJECT="$SUBJ" SCHEMA_REGISTRY_URL="$REGISTRY_URL" $SINK_ENV \
      taskset -c "$cpus" node --env-file=.env dist/main.js ) >>"$CAP/$testid.sink-$name.out" 2>&1 &
  pid=$!
  if [ "$name" = a ]; then SINK_A_PID=$pid; else SINK_B_PID=$pid; fi
  # Ready = the consumer has its partitions (ep_consumer_rebalances_total >= 1).
  for i in $(seq 1 600); do
    [ "$(msum "$port" ep_consumer_rebalances_total)" -ge 1 ] && return 0
    alive "$pid" || return 1; sleep 0.1
  done
  return 1
}
stop_pid() { local p="${1:-}" _; [ -n "$p" ] || return 0; kill -TERM "$p" 2>/dev/null || true; for _ in $(seq 1 100); do alive "$p" || break; sleep 0.1; done; kill -KILL "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; }
stop_procs() { stop_pid "$SINK_A_PID"; stop_pid "$SINK_B_PID"; stop_pid "$API_PID"; SINK_A_PID=""; SINK_B_PID=""; API_PID=""; }

K6_PID=""
CUR_TENANT=""; CUR_TOPIC=""
drop_trial_data() {
  if [ -n "$CUR_TOPIC" ]; then
    local t; for t in "$CUR_TOPIC" "$CUR_TOPIC-dlq-a" "$CUR_TOPIC-dlq-b"; do kt --delete --topic "$t" >/dev/null 2>&1 || true; done
  fi
  if [ "$KEEP_DATA" != 1 ]; then
    [ -n "$CUR_TOPIC" ] && pgq "delete from dlq_meta where dlq_topic in ('$CUR_TOPIC-dlq-a', '$CUR_TOPIC-dlq-b')" >/dev/null 2>&1 || true
    [ -n "$CUR_TENANT" ] && pgq "delete from events where tenant_id = '$CUR_TENANT'" >/dev/null 2>&1 || true
  fi
  CUR_TENANT=""; CUR_TOPIC=""
}
cleanup() {
  [ -n "$K6_PID" ] && kill "$K6_PID" 2>/dev/null
  pkill -f "k6 run.*stage-3/C10/script.js" 2>/dev/null || true   # runner.sh's k6 child, if the subshell was killed first
  stop_procs; drop_trial_data
  # Every registry subject of this run (throw-away subjects and the live ones) is hard-deleted.
  [ "$DRY_RUN" = 1 ] || harness drop --prefix "$PREFIX" >/dev/null 2>&1 || true
}
trap cleanup EXIT

record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }

drain() {   # wait until both sink groups have nothing left to read; prints seconds or NA
  local t0 i a b
  t0=$(now)
  for i in $(seq 1 $(( DRAIN_TIMEOUT_S / 2 ))); do
    a=$(group_backlog "$GROUP-a" "$T"); b=$(group_backlog "$GROUP-b" "$T")
    if [ "$a" = 0 ] && [ "$b" = 0 ]; then since "$t0"; return 0; fi
    sleep 2
  done
  echo NA; return 1
}

# Per-sink counters (each process is new in every trial, so its values ARE the trial's counts):
# inserted, duplicates, deserialize failures (all reasons), incompatible_schema, dead letters published, ids in use,
# decoded by writer id ("id:n;..."), failures by reason ("reason:n;...").
sink_counts() {
  local p="$1"
  printf '%s\t' "$(msum "$p" ep_sink_rows_inserted_total)" "$(msum "$p" ep_sink_duplicates_total)" \
    "$(msum "$p" ep_schema_deserialize_failures_total)" "$(msum "$p" ep_schema_deserialize_failures_total 'reason="incompatible_schema"')" \
    "$(msum "$p" ep_dlq_published_total)" "$(msum "$p" ep_schema_ids_in_use)" \
    "$(mlabels "$p" ep_schema_records_decoded_total writer_id)" "$(mlabels "$p" ep_schema_deserialize_failures_total reason)"
}

run_k6() {   # extra env names are forwarded to k6 by runner.sh
  ( cd "$RUNNER_DIR" && env RESULTS_ROOT="$HERE/results" RESULTS_NAME="$RESULTS_NAME" LABEL="$testid" SCRIPT="stage-3/C10/script.js" \
      RUN_ID="$rid" VARIANT="$variant" N_EVENTS="$N_EVENTS" RATE="$RATE" DURATION="$(( SEND_S + 5 ))s" API_KEY="$API_KEY" PHASE=measured \
      BASE_URL="$BASE_URL" ROUTE="/healthz" ./runner.sh ) >>"$CAP/$testid.k6.out" 2>&1
}

# ---- 5. The parts -----------------------------------------------------------------
part_registry() {
  local rep="$1" t0; t0=$(date +%s)
  echo; echo "== repeat $rep  registry: $NCH changes x [$LEVELS] =="
  harness registry --repeat "$rep" --out "$OUT" --levels "$LEVELS" --prefix "$PREFIX" | tee -a "$CAP/registry.r$rep.out" \
    || { record "c10-registry-r$rep" registry "$t0" "$(date +%s)" FAILED; echo "!! registry part failed"; return 0; }
  record "c10-registry-r$rep" registry "$t0" "$(date +%s)" ok
}

CI_LIST=""
part_ci() {
  local rep="$1" t0 change level dir file pred code verdict match d
  t0=$(date +%s)
  echo; echo "== repeat $rep  ci: tools/schema-check check --candidate, [$CI_LEVELS] =="
  d="$CAP/ci/r$rep"; mkdir -p "$d"
  [ -n "$CI_LIST" ] || CI_LIST=$(harness ci-dirs --out "$CAP/ci-dirs" --levels "$CI_LEVELS")
  [ -f "$CI_TSV" ] || printf 'repeat\tchange\tlevel\tpredicted\texit\tverdict\tmatch\n' >"$CI_TSV"
  while IFS=$'\t' read -r change level dir file pred; do
    [ -n "$change" ] || continue
    code=0
    ( cd "$REPO" && taskset -c "$TOOL_CPUS" env SCHEMAS_DIR="$dir" SCHEMA_REGISTRY_URL="$REGISTRY_URL" node "$CLI" check --candidate "$file" ) \
      >"$d/$change.$level.out" 2>&1 || code=$?
    case "$code" in 0) verdict=accepted;; 1) verdict=rejected;; *) verdict=error;; esac
    match=NA; [ "$pred" = true ] && [ "$verdict" = accepted ] && match=yes; [ "$pred" = false ] && [ "$verdict" = rejected ] && match=yes
    [ "$match" = NA ] && [ "$verdict" != error ] && match=NO
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$rep" "$change" "$level" "$pred" "$code" "$verdict" "$match" >>"$CI_TSV"
    printf '  %s %-26s %-16s exit %s (%s)\n' "$([ "$match" = NO ] && echo '!!' || echo '  ')" "$change" "$level" "$code" "$verdict"
  done <<<"$CI_LIST"
  # The project's own policy check on the repo's real schemas (what the CI job runs as `make schema-fixtures`).
  code=0
  ( cd "$REPO" && taskset -c "$TOOL_CPUS" env SCHEMA_REGISTRY_URL="$REGISTRY_URL" node "$CLI" fixtures ) >"$d/repo-fixtures.out" 2>&1 || code=$?
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$rep" repo-fixtures "subjects.json" true "$code" "$([ "$code" = 0 ] && echo pass || echo FAIL)" "$([ "$code" = 0 ] && echo yes || echo NO)" >>"$CI_TSV"
  echo "  repo fixtures (schemas/): exit $code"
  record "c10-ci-r$rep" ci "$t0" "$(date +%s)" ok
}

part_decode() {
  local rep="$1" t0; t0=$(date +%s)
  echo; echo "== repeat $rep  decode: bypass under NONE, old reader on new data and new reader on old data =="
  harness decode --repeat "$rep" --out "$OUT" --copies "$COPIES" --prefix "$PREFIX" | tee -a "$CAP/decode.r$rep.out" \
    || { record "c10-decode-r$rep" decode "$t0" "$(date +%s)" FAILED; echo "!! decode part failed"; return 0; }
  record "c10-decode-r$rep" decode "$t0" "$(date +%s)" ok
}

live_trial() {   # live_trial <variant> <repeat>
  variant="$1"; local rep="$2" st=ok t0 t1 j drain_s ids a b rows dlqa dlqb erra errb
  rid=$(run_id "$variant" "$rep"); testid="c10-live-$variant-r$rep"
  T="c10-$rid"; GROUP="c10-$rid"; TENANT="c10-$rid"; SUBJ="$PREFIX-live-$rid"; CUR_TENANT="$TENANT"; CUR_TOPIC="$T"
  N_EVENTS=$(( RATE * SEND_S ))
  echo; echo "== repeat $rep  live / $variant  ($testid, RUN_ID $rid, topic $T, subject $SUBJ) =="
  local t; for t in "$T" "$T-dlq-a" "$T-dlq-b"; do recreate_topic "$t"; done
  # The trial's own subject: v1 and v2 of the real events schema at FULL_TRANSITIVE (the real subject is never touched).
  ids=$(harness register --subject "$SUBJ" --level FULL_TRANSITIVE --files "events/v1.avsc events/v2.avsc") \
    || die "could not register v1/v2 under $SUBJ: $ids"
  echo "$ids" >"$CAP/$testid.ids"
  local sd="$CAP/schemas-$testid"
  harness live-dir --out "$sd/api" --subject "$SUBJ" --files "$(api_files_of "$variant")"
  harness live-dir --out "$sd/sink-a" --subject "$SUBJ" --files "$(sink_a_files_of "$variant")"
  harness live-dir --out "$sd/sink-b" --subject "$SUBJ" --files "$(sink_b_files_of "$variant")"
  start_api "$sd/api" || die "ingest-api not ready (see $CAP/$testid.api.out)"
  start_sink a "$SINK_A_PORT" "$SINK_A_CPUS" "$sd/sink-a" || die "sink a not ready (see $CAP/$testid.sink-a.out)"
  start_sink b "$SINK_B_PORT" "$SINK_B_CPUS" "$sd/sink-b" || die "sink b not ready (see $CAP/$testid.sink-b.out)"
  echo "  up: API writes $(last_of "$(api_files_of "$variant")"), sink a reads $(last_of "$(sink_a_files_of "$variant")"), sink b reads $(last_of "$(sink_b_files_of "$variant")")"

  t0=$(now)
  run_k6 & K6_PID=$!
  wait "$K6_PID" || { st=K6_FAILED; echo "!! k6 failed - see $CAP/$testid.k6.out"; }
  K6_PID=""
  drain_s=$(drain) || { st=DRAIN_TIMEOUT; echo "!! not drained in ${DRAIN_TIMEOUT_S}s"; }
  t1=$(now)
  record "$testid" "live/$variant" "${t0%.*}" "${t1%.*}" "$st"

  a=$(sink_counts "$SINK_A_PORT"); b=$(sink_counts "$SINK_B_PORT")
  # rows of the trial, and rows whose event_id is there more than once (must be 0: the key is (tenant_id, event_id)).
  rows=$(pgq "select count(*) || E'\t' || (count(*) - count(distinct event_id)) from events where tenant_id = '$TENANT'" 2>/dev/null || echo $'NA\tNA')
  dlqa=$(end_offsets "$T-dlq-a"); dlqb=$(end_offsets "$T-dlq-b")
  # The consumer's exception text for its dead letters (dlq_meta: class / code / message of the first one), for the write-up.
  derr() { pgq "select error_class || ' / ' || coalesce(error_code, '-') || ' / ' || left(coalesce(error_message, '-'), 300) from dlq_meta where dlq_topic = '$1' order by id limit 1" 2>/dev/null | tr '\t\n' '  ' || true; }
  erra=$(derr "$T-dlq-a"); errb=$(derr "$T-dlq-b")
  pgq "select error_class, error_code, count(*), min(error_message) from dlq_meta where dlq_topic in ('$T-dlq-a', '$T-dlq-b') group by 1, 2" >"$CAP/$testid.dlq_meta.txt" 2>/dev/null || true
  j=$(find "$OUT" -name "${testid}_*-lap.json" 2>/dev/null | sort | tail -1)
  kv() { [ -n "$j" ] && jq -r "(.metrics[\"$1\"].$2 // .metrics[\"$1\"].values.$2 // 0)" "$j" 2>/dev/null || echo NA; }
  local sent ok drops; sent=$(kv c10_sent count); ok=$(kv resp_202 count); drops=$(kv dropped_iterations count)
  echo "  sink a (inserted dup deser_fail incompatible dlq ids_in_use decoded_by_writer fail_by_reason): $(tr '\t' ' ' <<<"$a")"
  echo "  sink b (same):                                                                       $(tr '\t' ' ' <<<"$b")"
  echo "  postgres rows (all, stored twice): $(tr '\t' ' ' <<<"$rows") | dlq a $dlqa, dlq b $dlqb | accepted $ok of $sent | drained in ${drain_s}s"
  [ -n "$errb" ] && echo "  sink b first decode error: ${errb:0:160}"

  printf '%s\t' "$testid" "$variant" "$rep" "${t0%.*}" "${t1%.*}" "$st" "$N_EVENTS" "$sent" "$ok" "$drops" \
    "$(last_of "$(api_files_of "$variant")")" "$(last_of "$(sink_a_files_of "$variant")")" "$(last_of "$(sink_b_files_of "$variant")")" \
    "$(awk -F'\t' '{printf "%s%s=%s", (NR>1?";":""), $1, $3}' <<<"$ids")" "$rows" "$drain_s" >>"$LIVE_TSV"
  printf '%s' "$a" "$b" >>"$LIVE_TSV"
  printf '%s\t%s\t%s\t%s\n' "$dlqa" "$dlqb" "${erra:--}" "${errb:--}" >>"$LIVE_TSV"

  # One summary row per k6 pass (shared analyzer). --rows = rows stored for the trial (both sinks write the same keys).
  if [ -n "$j" ]; then
    python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase measured --rate "$RATE" --var "variant=$variant" \
      --extra "repeat=$rep" --extra "a_fail=$(cut -f3 <<<"$a")" --extra "b_fail=$(cut -f3 <<<"$b")" --extra "dlq_b=$dlqb" \
      --rows "$(cut -f1 <<<"$rows" | sed 's/NA/0/')" --ok-code 202 --fail-code 503 --out "$SUMMARY" || echo "WARN: analyze.py failed for $testid" >&2
  fi

  stop_procs
  drop_trial_data
  harness drop --prefix "$SUBJ" >/dev/null 2>&1 || true
  sleep "$GAP_S"
}

# ---- 6. Main ------------------------------------------------------------------
preflight
mkdir -p "$CAP"
{
  echo "experiment: C10   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo n/a) $(git -C "$REPO" status --porcelain 2>/dev/null | wc -l) dirty files"
  echo "kernel: $(uname -r)   node: $(node -v 2>/dev/null)   k6: $(k6 version 2>/dev/null | head -1)"
  echo "registry: $REGISTRY_URL  version: $(curl -fsS --max-time 3 "$REGISTRY_URL/v1/metadata/version" 2>/dev/null || echo n/a)  global level: $(curl -fsS --max-time 3 "$REGISTRY_URL/config" 2>/dev/null || echo n/a)"
  echo "avsc (packages/schema): $(jq -r .dependencies.avsc "$REPO/packages/schema/package.json" 2>/dev/null || echo n/a)   schema-check tool: tools/schema-check/src/cli.ts"
  echo "settings: PARTS=$PARTS REPEATS=$REPEATS LEVELS=$LEVELS CI_LEVELS=$CI_LEVELS COPIES=$COPIES"
  echo "live: LIVE_VARIANTS=$LIVE_VARIANTS RATE=$RATE SEND_S=$SEND_S PARTITIONS=$PARTITIONS"
  echo "pinning: api $SERVER_CPUS | sink a $SINK_A_CPUS | sink b $SINK_B_CPUS | k6 $K6_CPUS | c10.mjs + CI tool $TOOL_CPUS (containers not moved)"
  echo "api env: $API_ENV"
  echo "sink env: $SINK_ENV"
  echo "invocation: $INVOCATION (subjects start with $PREFIX; RUN_ID = c10 + variant + repeat + this)"
} >"$OUT/env.txt"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
[ -f "$LIVE_TSV" ] || printf '%s\n' "testid	variant	repeat	start_epoch	end_epoch	status	n_events	sent	accepted	dropped	api_writer	sink_a_reader	sink_b_reader	registered_ids	rows	stored_twice	drain_s	a_inserted	a_duplicates	a_deser_fail	a_incompatible	a_dlq	a_ids_in_use	a_decoded_by_writer	a_fail_by_reason	b_inserted	b_duplicates	b_deser_fail	b_incompatible	b_dlq	b_ids_in_use	b_decoded_by_writer	b_fail_by_reason	kafka_dlq_a	kafka_dlq_b	a_first_error	b_first_error" >"$LIVE_TSV"

for rep in $(seq 1 "$REPEATS"); do
  has_part registry && part_registry "$rep"
  has_part ci && part_ci "$rep"
  has_part decode && part_decode "$rep"
  if has_part live; then for v in $(ordered "$rep"); do live_trial "$v" "$rep"; done; fi
done

echo
if [ -f "$OUT/registry.tsv" ]; then
  echo "== registry verdicts that differ from the prediction: $(awk -F'\t' 'NR>1 && $6=="NO"' "$OUT/registry.tsv" | wc -l) of $(( $(wc -l <"$OUT/registry.tsv") - 1 )) (registry.tsv) =="
  echo "== the same verdict in every repeat: $(awk -F'\t' 'NR>1 { k=$2"/"$3; v[k]=v[k] " " $5 } END { n=0; for (k in v) { split(v[k], a, " "); for (i in a) if (a[i]!=a[1]) { n++; break } } print (n==0 ? "yes" : "NO (" n " pairs changed)") }' "$OUT/registry.tsv") =="
fi
[ -f "$CI_TSV" ] && echo "== CI tool verdicts that differ from the prediction: $(awk -F'\t' 'NR>1 && $7=="NO"' "$CI_TSV" | wc -l), errors (exit 2): $(awk -F'\t' 'NR>1 && $6=="error"' "$CI_TSV" | wc -l) (ci.tsv) =="
[ -f "$OUT/decode.tsv" ] && echo "== decode cells that differ from the prediction: $(awk -F'\t' 'NR>1 && $11=="NO"' "$OUT/decode.tsv" | wc -l) (decode.tsv) =="
if [ -f "$LIVE_TSV" ] && [ "$(wc -l <"$LIVE_TSV")" -gt 1 ]; then
  echo; echo "== live trials ($LIVE_TSV) =="
  cut -f2,3,6,8,9,10,15,16,18,19,20,22,24,26,27,28,30,32 "$LIVE_TSV" | column -t -s $'\t' 2>/dev/null || cat "$LIVE_TSV"
  echo; echo "== k6 passes ($SUMMARY) =="; python3 "$ANALYZE" table "$SUMMARY" 2>/dev/null || echo "(no summary rows)"
fi
echo; echo "Done. Zoom Grafana to the live trials with the epochs in $RUNS_TSV."
