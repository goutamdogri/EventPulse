#!/usr/bin/env bash
# C14: The correctness tax
# ONE command runs everything (about 3 hours):
#     ./run.sh            all three parts
#     ./run.sh api        part A: step test of the ingest API, 4 arms (Redis dedup on/off x Avro/JSON)
#     ./run.sh sink       part B: drain test of the consumer-sink, 3 arms (unique key on/off, Avro/JSON), plus Redis memory
#     ./run.sh outbox     part C: config PUTs on admin-api, 3 arms (no outbox / outbox / outbox + relay)
#
# Each part measures a mechanism where it actually runs: Redis and Avro encode are in the API, the unique key and Avro
# decode are in the sink, the outbox write is in admin-api. Arms alternate inside a repeat and rotate between repeats.
#
# Everything the script stores is throw-away: Postgres database eventpulse_c14, Redis database 14, topics c14-*.
#
# Usage:  DRY_RUN=1 ./run.sh                                  print the plan, run nothing
#         RATES=2000 REPEATS=1 DURATION_S=15 N_DRAIN=100000 OUTBOX_DURATION_S=15 RESULTS_NAME=c14-trial ./run.sh
#                                                             small trial of all parts (never quote its numbers)
set -euo pipefail

PART="${1:-all}"
case "$PART" in all|api|sink|outbox) ;; *) echo "usage: ./run.sh [all|api|sink|outbox]" >&2; exit 1;; esac
wants() { [ "$PART" = all ] || [ "$PART" = "$1" ]; }

# ---- 1. Settings (override from the environment) ------------------------------
RESULTS_NAME="${RESULTS_NAME:-c14-correctness-tax}"
REPEATS="${REPEATS:-3}"
DRY_RUN="${DRY_RUN:-0}"
GAP_S="${GAP_S:-5}"
# part A
RATES="${RATES:-2000 3000 4000 5000 6000 7000 8000}"
DURATION_S="${DURATION_S:-45}"
WARMUP_S="${WARMUP_S:-15}"
ARMS_API="${ARMS_API:-all_on no_redis no_avro all_off}"
KNEE_P99_MS="${KNEE_P99_MS:-500}"
KNEE_ERR_PCT="${KNEE_ERR_PCT:-0.1}"
# part B
N_DRAIN="${N_DRAIN:-1000000}"
ARMS_SINK="${ARMS_SINK:-avro_key avro_nokey json_key}"
DRAIN_TIMEOUT_S="${DRAIN_TIMEOUT_S:-900}"
STALL_S="${STALL_S:-120}"
BATCH="${BATCH:-500}"
# part C
ARMS_OUTBOX="${ARMS_OUTBOX:-no_outbox outbox outbox_relay}"
OUTBOX_RATE="${OUTBOX_RATE:-300}"
OUTBOX_VUS="${OUTBOX_VUS:-50}"
OUTBOX_DURATION_S="${OUTBOX_DURATION_S:-60}"
N_TENANTS=1000

PARTITIONS=6
PROM_URL="${PROM_URL:-http://localhost:9090}"
REGISTRY_URL="${REGISTRY_URL:-http://localhost:8081}"
PG_CONTAINER="${PG_CONTAINER:-ep-postgres}"
REDIS_CONTAINER="${REDIS_CONTAINER:-ep-redis}"
PG_HOST_PORT="${PG_HOST_PORT:-5434}"      # Postgres directly, not pgbouncer: the throw-away database is not in pgbouncer
C14_DB="eventpulse_c14"
REDIS_DB=14
K_BROKERS="${KAFKA_BROKERS:-localhost:9092,localhost:9094,localhost:9096}"
BOOTSTRAP_INT="kafka1:19092,kafka2:19092,kafka3:19092"
API_KEY_C14="c14key"; TENANT="c14-t1"
ADMIN_KEY="c14-admin-key-0123456789"
KEEP_PINNING="${KEEP_PINNING:-0}"
KEEP_DB="${KEEP_DB:-0}"

# Pinning (12 logical CPUs, SMT pairs 0/6 1/7 2/8 3/9 4/10 5/11).
#   part A is exactly K1's plan:  api 0,6 | brokers 1,7,2,8 | k6 3,9,4,10 | Postgres + Redis + monitoring 5,11
#   part B (k6 idle while draining): sinks 0, 6, 3 | brokers 1,7,2,8 | Postgres 4,10 | Redis + monitoring 5,11
#   part C: admin-api 0,6 | relay + brokers 1,7,2,8 | k6 3,9 | Postgres 4,10 | Redis + monitoring 5,11
APP_CPUS="0,6"; KAFKA_CPUS="1,7,2,8"; K6_CPUS_A="3,9,4,10"; K6_CPUS_C="3,9"
MON_CPUS="5,11"; PG_CPUS_A="5,11"; PG_CPUS_BC="4,10"
SINK_CPU_LIST=(0 6 3)

# Producer settings shared by every arm (same as Stage 2 and the other C experiments).
API_ENV="KAFKA_ACKS=-1 KAFKA_IDEMPOTENT=true KAFKA_COMPRESSION=none KAFKA_LINGER_MS=0 BATCH_MAX_MESSAGES=500 BATCH_MAX_WAIT_MS=5 BATCH_MAX_BYTES=900000 BATCH_MAX_IN_FLIGHT=1 KAFKA_KEY_MODE=event IDEM_TTL_S=3600 REDIS_URL=redis://localhost:6379/$REDIS_DB LOG_ENABLED=false"
api_arm_env() {
  case "$1" in
    all_on)   echo "IDEM_ENABLED=true SERIALIZATION=avro";;
    no_redis) echo "IDEM_ENABLED=false SERIALIZATION=avro";;
    no_avro)  echo "IDEM_ENABLED=true SERIALIZATION=json";;
    all_off)  echo "IDEM_ENABLED=false SERIALIZATION=json";;
    *) return 1;;
  esac
}
# SINK_ROLE=main: no retry-tier consumer, which would otherwise read the real events.retry.* topics into the throw-away DB.
SINK_ENV="SINK_ROLE=main CONSUMER_FROM_BEGINNING=true CONSUMER_ASSIGNOR=roundRobin CONSUMER_PARTITIONS_CONCURRENTLY=2 CONSUMER_MAX_BATCH_SIZE=$BATCH SINK_MAX_ROWS=$BATCH PG_POOL_MAX=6 LAG_POLL_MS=1000 LOG_ENABLED=false CONSUMER_SESSION_TIMEOUT_MS=6000 CONSUMER_HEARTBEAT_INTERVAL_MS=1000 CONSUMER_REBALANCE_TIMEOUT_MS=30000"

# Nothing from my shell may change an arm.
for k in KAFKA_ACKS KAFKA_IDEMPOTENT KAFKA_COMPRESSION KAFKA_LINGER_MS BATCH_MAX_MESSAGES BATCH_MAX_WAIT_MS BATCH_MAX_BYTES \
         BATCH_MAX_IN_FLIGHT BATCH_MAX_QUEUE KAFKA_TOPIC KAFKA_KEY_MODE API_KEYS API_KEY IDEM_ENABLED IDEM_TTL_S IDEM_INFLIGHT_TTL_S \
         IDEM_FAILURE_POLICY IDEM_KEY_PREFIX REDIS_URL KAFKA_SEND_TIMEOUT_MS OCCURRED_AT_MAX_FUTURE_S OCCURRED_AT_MAX_PAST_DAYS \
         SERIALIZATION SCHEMA_REGISTRY_URL DATABASE_URL CONSUMER_TOPIC CONSUMER_GROUP_ID SINK_DEDUP SINK_NODEDUP_TABLE SINK_ROLE \
         SINK_PROCESSING_DELAY_MS RETRY_TOPICS_ENABLED CLASSIFIER_OVERRIDE CRASH_AT DEBUG_FAULTS FAULTS FAULT_ERRORS \
         OUTBOX_ENQUEUE_ENABLED OUTBOX_NOTIFY OUTBOX_RELAY_ENABLED RELAY_MODE RELAY_TOPICS CONFIG_TOPIC PG_POOL_MAX PORT METRICS_PORT \
         MODE VARIANT RATE DURATION PHASE N_EVENTS LOG_ENABLED; do unset "$k" || true; done

for a in $ARMS_API; do api_arm_env "$a" >/dev/null || { echo "ERROR: unknown API arm '$a'" >&2; exit 1; }; done
for a in $ARMS_SINK; do case "$a" in avro_key|avro_nokey|json_key) ;; *) echo "ERROR: unknown sink arm '$a'" >&2; exit 1;; esac; done
for a in $ARMS_OUTBOX; do case "$a" in no_outbox|outbox|outbox_relay) ;; *) echo "ERROR: unknown outbox arm '$a'" >&2; exit 1;; esac; done

# rotated <n> <words...>: the list rotated left by n, so no arm is always first
rotated() { local n="$1"; shift; local arr=("$@") len=$# k out=""; for k in $(seq 0 $((len-1))); do out+="${arr[$(( (k + n) % len ))]} "; done; echo "${out% }"; }

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUNNER_DIR="$(cd "$HERE/../.." && pwd)"
ANALYZE="$RUNNER_DIR/analyze.py"
REPO="$(cd "$RUNNER_DIR/../.." && pwd)"
API_DIR="$REPO/services/ingest-api"
SINK_DIR="$REPO/services/consumer-sink"
ADMIN_DIR="$REPO/services/admin-api"
RELAY_DIR="$REPO/services/outbox-relay"
OUT="$HERE/results/$RESULTS_NAME"
CAP="$OUT/captures"
RUNS_TSV="$OUT/runs.tsv"
SUM_API="$OUT/summary.tsv"; KNEE_TSV="$OUT/knee.tsv"
SUM_PREFILL="$OUT/prefill.tsv"; DRAIN_TSV="$OUT/drain.tsv"; MEM_TSV="$OUT/redis-memory.tsv"
SUM_OUTBOX="$OUT/outbox.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }

# ---- 3. Plan / dry run ---------------------------------------------------------
nw() { wc -w <<<"$1"; }
runs_a=$(( REPEATS * $(nw "$RATES") * $(nw "$ARMS_API") ))
min_a=$(( (runs_a * (DURATION_S + WARMUP_S + GAP_S + 20) + 59) / 60 ))
runs_b=$(( REPEATS * $(nw "$ARMS_SINK") ))
min_b=$(( (2 * N_DRAIN / 5000 + runs_b * (N_DRAIN / 15000 + 40) + 59) / 60 ))
runs_c=$(( REPEATS * $(nw "$ARMS_OUTBOX") * 2 ))
min_c=$(( (runs_c * (OUTBOX_DURATION_S + 25) + 59) / 60 ))
total=0
echo "== C14: the correctness tax, part(s): $PART, $REPEATS repeat(s), results in $OUT =="
if wants api;    then echo "  A api:    $runs_a runs: rates [$RATES] x arms [$ARMS_API], ${WARMUP_S}s warm-up + ${DURATION_S}s measured   ~${min_a} min"; total=$((total+min_a)); fi
if wants sink;   then echo "  B sink:   2 prefills + $runs_b drains of $N_DRAIN records: arms [$ARMS_SINK]                 ~${min_b} min (depends on the drain rate)"; total=$((total+min_b)); fi
if wants outbox; then echo "  C outbox: $runs_c passes: arms [$ARMS_OUTBOX] x (${OUTBOX_RATE}/s, then $OUTBOX_VUS VUs), ${OUTBOX_DURATION_S}s each       ~${min_c} min"; total=$((total+min_c)); fi
echo "== expected total time: about $total min =="
if [ "$DRY_RUN" = 1 ]; then
  if wants api; then
    echo "  API: taskset -c $APP_CPUS node dist/main.js, restarted per run, $API_ENV"
    for a in $ARMS_API; do echo "       $a: $(api_arm_env "$a")"; done
    ri=0
    for rate in $RATES; do echo "       repeat 1, $rate req/s: $(rotated $ri $ARMS_API)"; ri=$((ri+1)); done
  fi
  wants sink   && echo "  sinks: 3 x consumer-sink on cpus ${SINK_CPU_LIST[*]}, database $C14_DB, $SINK_ENV"
  wants outbox && echo "  admin-api on $APP_CPUS (:8020), outbox-relay on $KAFKA_CPUS (:8021, arm outbox_relay only), database $C14_DB, $N_TENANTS tenants"
  echo "  pinning: brokers $KAFKA_CPUS | k6 $K6_CPUS_A (A), $K6_CPUS_C (C) | Postgres $PG_CPUS_A (A), $PG_CPUS_BC (B, C) | Redis + monitoring $MON_CPUS"
  exit 0
fi

# ---- 4. Helpers: docker, Kafka, Postgres, Redis --------------------------------
live_broker() { docker ps --format '{{.Names}}' | grep -E '^ep-kafka[0-9]+$' | sort | head -1; }
kt() { timeout 30 docker exec "$(live_broker)" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP_INT" "$@"; }
end_offsets() {   # end_offsets <topic>: records in the topic
  docker exec "$(live_broker)" /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server "$BOOTSTRAP_INT" --topic "$1" --time -1 2>/dev/null \
    | awk -F: '{s+=$3} END{printf "%d", s+0}'
}
full_isr_count() {
  kt --describe --topic "$1" 2>/dev/null | awk '/Partition:/ { r=""; s=""; l=-1; for(k=1;k<=NF;k++){ if($k=="Replicas:") r=$(k+1); if($k=="Isr:") s=$(k+1); if($k=="Leader:") l=$(k+1) } if (l>=0 && split(r,a,",")==split(s,b,",")) n++ } END{print n+0}'
}
recreate_topic() {
  local t="$1" i
  kt --delete --topic "$t" >/dev/null 2>&1 || true
  for i in $(seq 1 60); do kt --list 2>/dev/null | grep -qx "$t" || break; sleep 1; done
  for i in $(seq 1 30); do
    kt --create --topic "$t" --partitions "$PARTITIONS" --replication-factor 3 \
       --config min.insync.replicas=2 --config retention.ms=86400000 >/dev/null 2>&1 && break
    [ "$i" = 30 ] && die "could not create topic $t"; sleep 1
  done
  for i in $(seq 1 30); do [ "$(full_isr_count "$t")" = "$PARTITIONS" ] && return 0; sleep 1; done
  die "topic $t: not all partitions have a full ISR after 30 s"
}

PG_USER=""; PG_PASS=""; PG_MAIN_DB=""; C14_URL=""
pgq()  { docker exec "$PG_CONTAINER" psql -U "$PG_USER" -d "$C14_DB" -X -q -v ON_ERROR_STOP=1 -tAc "$1"; }
pgadm(){ docker exec "$PG_CONTAINER" psql -U "$PG_USER" -d "$PG_MAIN_DB" -X -q -v ON_ERROR_STOP=1 -tAc "$1"; }
redis() { docker exec "$REDIS_CONTAINER" redis-cli "$@"; }
redis14() { docker exec "$REDIS_CONTAINER" redis-cli -n "$REDIS_DB" "$@"; }
redis_used() { redis info memory | tr -d '\r' | awk -F: '$1=="used_memory"{print $2}'; }

CREATED_DB=0
create_db() {   # a fresh throw-away database with the same schema as the real one, no rows
  [ "$CREATED_DB" = 1 ] && return 0
  pgadm "DROP DATABASE IF EXISTS $C14_DB"
  pgadm "CREATE DATABASE $C14_DB"
  CREATED_DB=1
  docker exec "$PG_CONTAINER" sh -c "pg_dump -U '$PG_USER' --schema-only --no-owner '$PG_MAIN_DB' | psql -U '$PG_USER' -d '$C14_DB' -q -v ON_ERROR_STOP=1" >/dev/null \
    || die "could not copy the schema of $PG_MAIN_DB into $C14_DB"
}

# Sum of one metric on one /metrics page (exact name, all label sets; optional label filter).
msum() {
  { curl -fsS --max-time 2 "localhost:$1/metrics" 2>/dev/null || true; } \
    | awk -v n="$2" -v f="${3:-}" '$1 !~ /^#/ { split($1, a, "{"); if (a[1]==n && (f=="" || index($1, f)>0)) s+=$NF } END{printf "%d", s+0}'
}

# Busy and total jiffies of a CPU list such as "3,9,4,10", from /proc/stat. Two snapshots give the busy %.
cpu_snap() {
  awk -v list="$1" 'BEGIN{n=split(list,a,","); for(i=1;i<=n;i++) want["cpu" a[i]]=1}
    ($1 in want){ t=0; for(k=2;k<=9;k++) t+=$k; T+=t; B+=t-$5-$6 } END{print B, T}' /proc/stat
}
cpu_pct() { awk -v a="$1" -v b="$2" 'BEGIN{split(a,x," "); split(b,y," "); d=y[2]-x[2]; printf "%.0f", d>0 ? 100*(y[1]-x[1])/d : 0}'; }

# ---- 5. Processes (everything this script starts, and only that, is stopped by it) -------
declare -A PIDS=()
start_proc() {   # start_proc <name> <dir> <cpus> <logfile> <ENV=value ...>
  local name="$1" dir="$2" cpus="$3" log="$4"; shift 4
  echo "=== $(date -Is) start $name" >>"$log"
  ( cd "$dir" && exec env "$@" taskset -c "$cpus" node --env-file-if-exists=.env dist/main.js ) >>"$log" 2>&1 &
  PIDS[$name]=$!
}
alive() { [ -r "/proc/$1/stat" ] && ! awk '{exit ($3=="Z")?0:1}' "/proc/$1/stat"; }
stop_proc() {
  local p="${PIDS[$1]:-}" i
  [ -n "$p" ] || return 0
  kill -TERM "$p" 2>/dev/null || true
  for i in $(seq 1 100); do alive "$p" || break; sleep 0.1; done
  kill -KILL "$p" 2>/dev/null || true
  wait "$p" 2>/dev/null || true
  unset "PIDS[$1]"
}
stop_all_procs() { local n; for n in "${!PIDS[@]}"; do stop_proc "$n"; done; }
wait_ready() {   # wait_ready <name> <port> <logfile>
  local i
  for i in $(seq 1 60); do
    curl -fsS --max-time 2 "http://localhost:$2/readyz" >/dev/null 2>&1 && return 0
    alive "${PIDS[$1]}" || die "$1 died while starting (see $3)"
    sleep 1
  done
  die "$1 not ready after 60 s (see $3)"
}
start_api() {   # start_api <api arm> <topic> <logfile>
  # shellcheck disable=SC2046,SC2086
  start_proc api "$API_DIR" "$APP_CPUS" "$3" PORT=8000 KAFKA_BROKERS="$K_BROKERS" KAFKA_TOPIC="$2" \
    API_KEYS="$API_KEY_C14:$TENANT" SCHEMA_REGISTRY_URL="$REGISTRY_URL" $API_ENV $(api_arm_env "$1")
  wait_ready api 8000 "$3"
}

# ---- 6. Pinning ----------------------------------------------------------------
declare -A OLD_CPUSET=()
KAFKA_CONTAINERS=""; MON_CONTAINERS=""
detect_containers() {
  KAFKA_CONTAINERS=$(docker ps -a --format '{{.Names}}' | grep -E '^ep-kafka[0-9]+$' | sort | tr '\n' ' ')
  [ "$(wc -w <<<"$KAFKA_CONTAINERS")" = 3 ] || die "expected 3 broker containers, found [$KAFKA_CONTAINERS]"
  MON_CONTAINERS=$(docker ps --format '{{.Names}} {{.Image}}' \
    | awk '$2 ~ /prometheus|grafana|node-exporter|node_exporter|kafka-exporter|postgres-exporter|redis_exporter|redis-exporter/ || $1=="'"$REDIS_CONTAINER"'" {print $1}' | tr '\n' ' ')
}
pin_container() {
  local c="$1" cpus="$2"
  [ -n "${OLD_CPUSET[$c]+x}" ] || OLD_CPUSET["$c"]="$(docker inspect -f '{{.HostConfig.CpusetCpus}}' "$c")"
  docker update --cpuset-cpus "$cpus" "$c" >/dev/null && echo "pinned $c -> $cpus"
}
pin_for() {   # pin_for <Postgres cpus>
  local c
  for c in $KAFKA_CONTAINERS; do pin_container "$c" "$KAFKA_CPUS"; done
  for c in $MON_CONTAINERS; do pin_container "$c" "$MON_CPUS"; done
  pin_container "$PG_CONTAINER" "$1"
}
restore_pinning() {
  [ "$KEEP_PINNING" = 1 ] && return 0
  local c old
  for c in "${!OLD_CPUSET[@]}"; do
    old="${OLD_CPUSET[$c]}"; [ -n "$old" ] || old="0-$(( $(nproc) - 1 ))"
    docker update --cpuset-cpus "$old" "$c" >/dev/null 2>&1 || true
  done
}

STARTED=0
cleanup() {
  set +e
  stop_all_procs
  if [ "$STARTED" = 1 ]; then
    local t
    for t in c14-api c14-drain-avro c14-drain-json c14-config; do kt --delete --topic "$t" >/dev/null 2>&1; done
    redis14 flushdb >/dev/null 2>&1
    if [ "$CREATED_DB" = 1 ] && [ "$KEEP_DB" != 1 ]; then pgadm "DROP DATABASE IF EXISTS $C14_DB" >/dev/null 2>&1; fi
  fi
  restore_pinning
}
trap cleanup EXIT

# ---- 7. Preflight --------------------------------------------------------------
need_build() {   # need_build <dir> <package>
  [ -f "$1/dist/main.js" ] || die "$1/dist/main.js missing: run 'pnpm --filter $2 build'"
}
preflight() {
  local c p f
  for c in k6 taskset curl docker python3 awk node jq timeout ss; do command -v "$c" >/dev/null || die "'$c' not found in PATH"; done
  [ -x "$RUNNER_DIR/runner.sh" ] || die "$RUNNER_DIR/runner.sh missing or not executable"
  [ -f "$ANALYZE" ] || die "$ANALYZE missing"
  local outputs=()
  wants api && outputs+=("$SUM_API")
  wants sink && outputs+=("$DRAIN_TSV")
  wants outbox && outputs+=("$SUM_OUTBOX")
  for f in "${outputs[@]}"; do
    [ ! -s "$f" ] || die "$f already exists. Use another RESULTS_NAME (rows of two runs must not be mixed), or move the folder away"
  done
  curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null \
    || die "Prometheus not ready at $PROM_URL (start the stack: docker compose -f infra/compose/docker-compose.yml -f infra/compose/docker-compose.kafka.yml up -d)"
  detect_containers
  for c in $KAFKA_CONTAINERS; do [ "$(docker inspect -f '{{.State.Health.Status}}' "$c")" = healthy ] || die "$c is not healthy"; done
  kt --list >/dev/null || die "kafka-topics.sh inside a broker failed"
  for p in 8000 8001 8002 8003 8020 8021; do
    ! ss -ltn "sport = :$p" | grep -q LISTEN || die "something already listens on :$p. Stop it first"
  done
  PG_USER=$(docker exec "$PG_CONTAINER" printenv POSTGRES_USER) || die "container $PG_CONTAINER is not running"
  PG_PASS=$(docker exec "$PG_CONTAINER" printenv POSTGRES_PASSWORD)
  PG_MAIN_DB=$(docker exec "$PG_CONTAINER" printenv POSTGRES_DB)
  C14_URL="postgres://$PG_USER:$(PW="$PG_PASS" python3 -c 'import os,urllib.parse; print(urllib.parse.quote(os.environ["PW"], safe=""))')@localhost:$PG_HOST_PORT/$C14_DB"
  if wants sink || wants outbox; then
    local tbl
    for tbl in events sink_offsets tenants tenant_config outbox dlq_meta; do
      [ "$(pgadm "SELECT to_regclass('public.$tbl') IS NOT NULL")" = t ] || die "table $tbl missing in $PG_MAIN_DB: run 'pnpm --filter @eventpulse/consumer-sink migrate:up'"
    done
  fi
  [ "$(redis ping 2>/dev/null | tr -d '\r')" = PONG ] || die "redis-cli ping in $REDIS_CONTAINER failed"
  [ "$(redis14 dbsize | tr -d '\r')" = 0 ] || die "Redis database $REDIS_DB is not empty. This script flushes it, so it refuses to start (look at it: docker exec $REDIS_CONTAINER redis-cli -n $REDIS_DB dbsize)"
  curl -fsS --max-time 3 "$REGISTRY_URL/subjects/events.raw-value/versions" >/dev/null || die "schema events.raw-value not in the registry: run 'make schemas'"
  if wants api || wants sink; then need_build "$API_DIR" @eventpulse/ingest-api; fi
  if wants sink; then need_build "$SINK_DIR" @eventpulse/consumer-sink; fi
  if wants outbox; then
    need_build "$ADMIN_DIR" @eventpulse/admin-api
    need_build "$RELAY_DIR" @eventpulse/outbox-relay
    grep -rq "OUTBOX_ENQUEUE_ENABLED" "$ADMIN_DIR/dist" || die "admin-api dist has no OUTBOX_ENQUEUE_ENABLED (added for C14): run 'pnpm --filter @eventpulse/admin-api build'"
    curl -fsS --max-time 3 "$REGISTRY_URL/subjects/config.changed-value/versions" >/dev/null || die "schema config.changed-value not in the registry: run 'make schemas'"
  fi
}

record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }
lap_json() { find "$OUT" -name "$1_*-lap.json" 2>/dev/null | sort | tail -1; }

# ---- 8. Part A: the step test ---------------------------------------------------
api_run() {   # api_run <repeat> <rate> <arm>
  local rep="$1" rate="$2" arm="$3" testid="c14-api-r$1-$2-$3" log="$CAP/api.server.out"
  local t0 t1 st=ok o0 o1 k0 k1 a0 a1 idem0 idem1 reg j
  echo; echo "== A repeat $rep, $rate req/s, $arm =="
  recreate_topic c14-api
  redis14 flushdb >/dev/null
  start_api "$arm" c14-api "$log"
  # Warm-up without remote write and outside the measured window: JIT, connections, first Kafka metadata.
  taskset -c "$K6_CPUS_A" k6 run -q -e MODE=step -e "RATE=$(( rate < 2000 ? rate : 2000 ))" -e "DURATION=${WARMUP_S}s" \
    -e "API_KEY=$API_KEY_C14" -e VARIANT=warmup -e PHASE=warmup "$HERE/script.js" >/dev/null 2>&1 || true
  sleep 3
  o0=$(end_offsets c14-api); idem0=$(msum 8000 ep_idem_requests_total 'result="new"')
  k0=$(cpu_snap "$K6_CPUS_A"); a0=$(cpu_snap "$APP_CPUS"); t0=$(date +%s)
  ( cd "$RUNNER_DIR" && env RESULTS_ROOT="$HERE/results" RESULTS_NAME="$RESULTS_NAME" LABEL="$testid" SCRIPT="stage-3/C14/script.js" \
      K6_CPUS="$K6_CPUS_A" MODE=step VARIANT="$arm" RATE="$rate" DURATION="${DURATION_S}s" PHASE=measured \
      API_KEY="$API_KEY_C14" BASE_URL="http://localhost:8000" ROUTE="/healthz" ./runner.sh ) || { st=FAILED; echo "!! $testid: k6 failed"; }
  t1=$(date +%s); k1=$(cpu_snap "$K6_CPUS_A"); a1=$(cpu_snap "$APP_CPUS")
  sleep 2
  o1=$(end_offsets c14-api); idem1=$(msum 8000 ep_idem_requests_total 'result="new"')
  reg=$(msum 8000 ep_schema_registry_requests_total)
  record "$testid" "api" "$t0" "$t1" "$st"
  j=$(lap_json "$testid")
  if [ -n "$j" ]; then
    python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase measured --rate "$rate" --var "variant=$arm" \
      --ok-code 202 --fail-code 503 --p99-limit-ms "$KNEE_P99_MS" --err-limit-pct "$KNEE_ERR_PCT" --rows "$((o1-o0))" \
      --extra "repeat=$rep" --extra "k6_cpu_pct=$(cpu_pct "$k0" "$k1")" --extra "api_cpu_pct=$(cpu_pct "$a0" "$a1")" \
      --extra "idem_new=$((idem1-idem0))" --extra "registry_reqs=$reg" --out "$SUM_API" || echo "WARN: analyze.py failed for $testid" >&2
  fi
  stop_proc api
  sleep "$GAP_S"
}

# Knee and plateau per arm, from summary.tsv.
#   a run passes  = accepted >= 95 % of offered, p99 < KNEE_P99_MS, errors < KNEE_ERR_PCT
#   knee          = the highest rate at which at least 2 of 3 runs pass
#   plateau       = per repeat the best accepted_rps over all rates, then the median of the repeats
write_knee() {
  [ -s "$SUM_API" ] || return 0
  awk -F'\t' -v lim="$KNEE_P99_MS" -v el="$KNEE_ERR_PCT" '
    function median(s,   a,n,i,j,t){ n=split(s,a," "); for(i=2;i<=n;i++){t=a[i]+0; for(j=i-1;j>0 && a[j]+0>t;j--) a[j+1]=a[j]; a[j+1]=t}
      return n%2 ? a[(n+1)/2] : (a[n/2]+a[n/2+1])/2 }
    NR==1 { for(i=1;i<=NF;i++) c[$i]=i; next }
    { v=$c["variant"]; r=$c["rate"]; arms[v]=1; acc=$c["accepted_rps"]+0; runs[v,r]++; rates[v,r]=r
      if (acc >= 0.95*r && $c["p99_ms"]+0 < lim && $c["err_pct"]+0 < el) pass[v,r]++
      if ($c["k6_cpu_pct"]+0 > 70) hot[v,r]++
      rep=$c["repeat"]; reps[v,rep]=1; if (acc > best[v,rep]) best[v,rep]=acc }
    END {
      print "variant\tknee_rps\tplateau_rps\tfirst_rate_with_k6_over_70pct"
      for (v in arms) {
        knee="none"; kn=0; first="none"
        for (k in runs) { split(k,p,SUBSEP); if (p[1]!=v) continue; r=p[2]+0
          if (pass[k]*3 >= runs[k]*2 && r > kn) { kn=r; knee=r }
          if (hot[k] && (first=="none" || r < first+0)) first=r }
        s=""; for (k in reps) { split(k,p,SUBSEP); if (p[1]==v) s=s " " best[k] }
        printf "%s\t%s\t%.0f\t%s\n", v, knee, median(s), first
      }
    }' "$SUM_API" >"$KNEE_TSV"
}

part_api() {
  echo; echo "######## part A: API step test ########"
  pin_for "$PG_CPUS_A"
  local rep rate arm ri
  for rep in $(seq 1 "$REPEATS"); do
    ri=0
    for rate in $RATES; do
      for arm in $(rotated $(( rep - 1 + ri )) $ARMS_API); do api_run "$rep" "$rate" "$arm"; done
      ri=$((ri+1))
    done
  done
  kt --delete --topic c14-api >/dev/null 2>&1 || true
  write_knee
}

# ---- 9. Part B: the drain test --------------------------------------------------
declare -A N_TOPIC=()
prefill() {   # prefill <avro|json>
  local fmt="$1" arm testid="c14-prefill-$1" t0 t1 st=ok j m0 m1 keys
  arm=all_on; [ "$fmt" = json ] && arm=all_off    # avro prefill runs with Redis on: it doubles as the memory measurement
  echo; echo "== B prefill $N_DRAIN records ($fmt) =="
  recreate_topic "c14-drain-$fmt"
  redis14 flushdb >/dev/null; sleep 2
  start_api "$arm" "c14-drain-$fmt" "$CAP/prefill.server.out"
  m0=$(redis_used); t0=$(date +%s)
  ( cd "$RUNNER_DIR" && env RESULTS_ROOT="$HERE/results" RESULTS_NAME="$RESULTS_NAME" LABEL="$testid" SCRIPT="stage-3/C14/script.js" \
      K6_CPUS="$K6_CPUS_C" MODE=prefill VARIANT="prefill_$fmt" N_EVENTS="$N_DRAIN" PHASE=prefill \
      API_KEY="$API_KEY_C14" BASE_URL="http://localhost:8000" ROUTE="/healthz" ./runner.sh ) || { st=FAILED; echo "!! $testid: k6 failed"; }
  t1=$(date +%s); sleep 2
  m1=$(redis_used)
  N_TOPIC[$fmt]=$(end_offsets "c14-drain-$fmt")
  [ "${N_TOPIC[$fmt]}" -gt 0 ] || die "prefill $fmt produced no records (see $CAP/prefill.server.out)"
  record "$testid" "prefill" "$t0" "$t1" "$st"
  j=$(lap_json "$testid")
  if [ -n "$j" ]; then
    python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase prefill --rate 0 --var "variant=$fmt" \
      --p99-limit-ms 100000 --rows "${N_TOPIC[$fmt]}" --out "$SUM_PREFILL" || true
  fi
  if [ "$fmt" = avro ]; then
    keys=$(redis14 dbsize | tr -d '\r')
    printf 'keys\tused_memory_before\tused_memory_after\tbytes_per_key\tMB_per_million_keys\n' >"$MEM_TSV"
    awk -v k="$keys" -v a="$m0" -v b="$m1" 'BEGIN{ if (k>0) printf "%d\t%d\t%d\t%.1f\t%.1f\n", k, a, b, (b-a)/k, (b-a)/k; else printf "0\t%d\t%d\tNA\tNA\n", a, b }' >>"$MEM_TSV"
    echo "  Redis: $(tail -1 "$MEM_TSV" | tr '\t' ' ')"
  fi
  stop_proc api
  redis14 flushdb >/dev/null
}

sink_sum() { local n s=0; for n in 1 2 3; do s=$(( s + $(msum $((8000+n)) "$1") )); done; echo "$s"; }

drain_run() {   # drain_run <repeat> <arm>
  local rep="$1" arm="$2" testid="c14-drain-r$1-$2" fmt table n group extra="" i st=ok
  fmt=avro; [ "$arm" = json_key ] && fmt=json
  table=events
  if [ "$arm" = avro_nokey ]; then table=events_nodedup; extra="SINK_DEDUP=false DEBUG_FAULTS=true SINK_NODEDUP_TABLE=events_nodedup"; fi
  n="${N_TOPIC[$fmt]}"; group="$testid-$(date +%s)"
  echo; echo "== B repeat $rep, $arm: draining $n records into $table =="
  pgq "TRUNCATE events, events_nodedup, sink_offsets"
  pgq "CHECKPOINT"      # every arm starts from the same Postgres state
  local t0 t1 now tf="" vf=0 v=0 last=-1 tlast
  t0=$(date +%s)
  for i in 1 2 3; do
    # shellcheck disable=SC2086
    start_proc "sink$i" "$SINK_DIR" "${SINK_CPU_LIST[$((i-1))]}" "$CAP/drain.sink$i.out" KAFKA_BROKERS="$K_BROKERS" \
      DATABASE_URL="$C14_URL" SCHEMA_REGISTRY_URL="$REGISTRY_URL" CONSUMER_TOPIC="c14-drain-$fmt" CONSUMER_GROUP_ID="$group" \
      METRICS_PORT="$((8000+i))" KAFKA_CLIENT_ID="c14-sink-$i" $SINK_ENV $extra
  done
  tlast=$(date +%s)
  while :; do
    v=$(sink_sum ep_sink_rows_inserted_total); now=$(date +%s.%N)
    if [ -z "$tf" ] && [ "$v" -gt 0 ]; then tf=$now; vf=$v; fi
    [ "$v" -ge "$n" ] && break
    if [ "$v" != "$last" ]; then last=$v; tlast=${now%.*}; fi
    if [ $(( ${now%.*} - tlast )) -ge "$STALL_S" ]; then st=STALL; echo "!! no new rows for ${STALL_S}s at $v/$n"; break; fi
    if [ $(( ${now%.*} - t0 )) -ge "$DRAIN_TIMEOUT_S" ]; then st=TIMEOUT; echo "!! not drained after ${DRAIN_TIMEOUT_S}s ($v/$n)"; break; fi
    sleep 1
  done
  t1=$(date +%s)
  local dups reg rows secs rps pk="NA" tbl_size
  dups=$(sink_sum ep_sink_duplicates_total); reg=$(sink_sum ep_schema_registry_requests_total)
  for i in 1 2 3; do stop_proc "sink$i"; done
  rows=$(pgq "SELECT count(*) FROM $table")
  tbl_size=$(pgq "SELECT pg_table_size('$table')")
  [ "$table" = events ] && pk=$(pgq "SELECT pg_relation_size('events_pkey')")
  [ "$rows" = "$n" ] || { [ "$st" = ok ] && st=ROWS_MISMATCH; echo "!! $rows rows stored for $n records"; }
  secs=$(awk -v a="${tf:-0}" -v b="$now" 'BEGIN{printf "%.1f", a>0 ? b-a : 0}')
  rps=$(awk -v s="$secs" -v a="$vf" -v b="$v" 'BEGIN{if (s>0) printf "%.0f", (b-a)/s; else print "NA"}')
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$testid" "$rep" "$arm" "$t0" "$t1" "$st" \
    "$n" "$rows" "$secs" "$rps" "$dups" "$reg" "$pk" "$tbl_size" >>"$DRAIN_TSV"
  record "$testid" "drain" "$t0" "$t1" "$st"
  echo "  $rps rows/s over ${secs}s, rows $rows, duplicates $dups, registry requests $reg, events_pkey $pk bytes  [$st]"
  sleep "$GAP_S"
}

part_sink() {
  echo; echo "######## part B: sink drain test ########"
  pin_for "$PG_CPUS_BC"
  create_db
  pgq "DROP TABLE IF EXISTS events_nodedup"
  # The "no key" table is events with everything (columns, defaults, the secondary index) except the primary key.
  pgq "CREATE TABLE events_nodedup (LIKE events INCLUDING ALL)"
  pgq "ALTER TABLE events_nodedup DROP CONSTRAINT events_nodedup_pkey"
  prefill avro
  prefill json
  printf 'testid\trepeat\tvariant\tstart_epoch\tend_epoch\tstatus\trecords\trows\tseconds\trows_per_s\tduplicates\tregistry_reqs\tpkey_bytes\ttable_bytes\n' >"$DRAIN_TSV"
  local rep arm
  for rep in $(seq 1 "$REPEATS"); do
    for arm in $(rotated $(( rep - 1 )) $ARMS_SINK); do drain_run "$rep" "$arm"; done
  done
  kt --delete --topic c14-drain-avro >/dev/null 2>&1 || true
  kt --delete --topic c14-drain-json >/dev/null 2>&1 || true
}

# ---- 10. Part C: the outbox -------------------------------------------------------
outbox_pass() {   # outbox_pass <repeat> <arm> <rate|max>
  local rep="$1" arm="$2" pass="$3" testid="c14-outbox-r$1-$2-$3" t0 t1 st=ok j k0 k1 rows0 rows1 unpub=0 i rate=0
  [ "$pass" = rate ] && rate="$OUTBOX_RATE"
  echo; echo "== C repeat $rep, $arm, pass $pass =="
  rows0=$(pgq "SELECT count(*) FROM outbox")
  k0=$(cpu_snap "$K6_CPUS_C"); t0=$(date +%s)
  ( cd "$RUNNER_DIR" && env RESULTS_ROOT="$HERE/results" RESULTS_NAME="$RESULTS_NAME" LABEL="$testid" SCRIPT="stage-3/C14/script-outbox.js" \
      K6_CPUS="$K6_CPUS_C" MODE="$pass" VARIANT="$arm" RATE="$OUTBOX_RATE" VUS="$OUTBOX_VUS" DURATION="${OUTBOX_DURATION_S}s" PHASE=measured \
      N_TENANTS="$N_TENANTS" API_KEY="$ADMIN_KEY" BASE_URL="http://localhost:8020" ROUTE="/healthz" ./runner.sh ) || { st=FAILED; echo "!! $testid: k6 failed"; }
  t1=$(date +%s); k1=$(cpu_snap "$K6_CPUS_C")
  rows1=$(pgq "SELECT count(*) FROM outbox")
  unpub=$(pgq "SELECT count(*) FROM outbox WHERE published_at IS NULL")
  record "$testid" "outbox" "$t0" "$t1" "$st"
  j=$(lap_json "$testid")
  if [ -n "$j" ]; then
    python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase measured --rate "$rate" --var "variant=$arm" --var "pass=$pass" \
      --ok-code 200 --fail-code 503 --p99-limit-ms 100000 \
      --extra "repeat=$rep" --extra "k6_cpu_pct=$(cpu_pct "$k0" "$k1")" --extra "outbox_rows=$((rows1-rows0))" --extra "unpublished_at_end=$unpub" \
      --out "$SUM_OUTBOX" || echo "WARN: analyze.py failed for $testid" >&2
  fi
  if [ "$arm" = outbox_relay ]; then    # let the relay finish this pass's rows before the next pass starts
    echo "  waiting for the relay to publish $unpub rows (up to 300 s)"
    for i in $(seq 1 60); do [ "$(pgq "SELECT count(*) FROM outbox WHERE published_at IS NULL")" = 0 ] && break; sleep 5; done
  fi
  sleep "$GAP_S"
}

outbox_run() {   # outbox_run <repeat> <arm>: fresh tables, fresh admin-api, then both passes
  local rep="$1" arm="$2" extra=""
  [ "$arm" = no_outbox ] && extra="OUTBOX_ENQUEUE_ENABLED=false DEBUG_FAULTS=true"
  pgq "TRUNCATE outbox, tenant_config RESTART IDENTITY"
  # every tenant already has a config, so every measured PUT is the same UPDATE (never a first INSERT)
  pgq "INSERT INTO tenant_config (tenant_id, config, version) SELECT tenant_id, '{}', 1 FROM tenants"
  pgq "CHECKPOINT"
  # shellcheck disable=SC2086
  start_proc admin "$ADMIN_DIR" "$APP_CPUS" "$CAP/outbox.admin.out" PORT=8020 ADMIN_API_KEY="$ADMIN_KEY" DATABASE_URL="$C14_URL" \
    PG_POOL_MAX=5 CONFIG_TOPIC=c14-config SCHEMA_REGISTRY_URL="$REGISTRY_URL" LOG_ENABLED=false $extra
  wait_ready admin 8020 "$CAP/outbox.admin.out"
  if [ "$arm" = outbox_relay ]; then
    start_proc relay "$RELAY_DIR" "$KAFKA_CPUS" "$CAP/outbox.relay.out" PORT=8021 DATABASE_URL="$C14_URL" \
      KAFKA_BROKERS="$K_BROKERS" RELAY_TOPICS=c14-config
    wait_ready relay 8021 "$CAP/outbox.relay.out"
  fi
  taskset -c "$K6_CPUS_C" k6 run -q -e MODE=rate -e "RATE=$OUTBOX_RATE" -e DURATION=10s -e "API_KEY=$ADMIN_KEY" \
    -e "N_TENANTS=$N_TENANTS" -e VARIANT=warmup -e PHASE=warmup "$HERE/script-outbox.js" >/dev/null 2>&1 || true
  sleep 3
  outbox_pass "$rep" "$arm" rate
  outbox_pass "$rep" "$arm" max
  stop_proc relay; stop_proc admin
}

part_outbox() {
  echo; echo "######## part C: outbox writes ########"
  pin_for "$PG_CPUS_BC"
  create_db
  pgq "INSERT INTO tenants (tenant_id, name) SELECT 'c14-t' || lpad(g::text, 4, '0'), 'c14' FROM generate_series(0, $((N_TENANTS-1))) g ON CONFLICT DO NOTHING"
  recreate_topic c14-config
  local rep arm
  for rep in $(seq 1 "$REPEATS"); do
    for arm in $(rotated $(( rep - 1 )) $ARMS_OUTBOX); do outbox_run "$rep" "$arm"; done
  done
  kt --delete --topic c14-config >/dev/null 2>&1 || true
}

# ---- 11. Main -------------------------------------------------------------------
preflight
STARTED=1
mkdir -p "$CAP"
{
  echo "experiment: C14   part: $PART   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo n/a) $(git -C "$REPO" status --porcelain 2>/dev/null | wc -l) dirty files"
  echo "kernel: $(uname -r)   node: $(node -v)   k6: $(k6 version 2>/dev/null | head -1)   postgres: $(pgadm 'show server_version')"
  echo "redis: $(redis info server | tr -d '\r' | awk -F: '$1=="redis_version"{print $2}')   used_memory at start: $(redis_used)"
  echo "settings: REPEATS=$REPEATS RATES=[$RATES] DURATION_S=$DURATION_S WARMUP_S=$WARMUP_S N_DRAIN=$N_DRAIN BATCH=$BATCH OUTBOX_RATE=$OUTBOX_RATE OUTBOX_VUS=$OUTBOX_VUS OUTBOX_DURATION_S=$OUTBOX_DURATION_S"
  echo "pinning: app $APP_CPUS | brokers $KAFKA_CPUS | k6 $K6_CPUS_A (A), $K6_CPUS_C (C) | pg $PG_CPUS_A (A), $PG_CPUS_BC (B,C) | sinks ${SINK_CPU_LIST[*]} | redis + monitoring $MON_CPUS"
  echo "api env: $API_ENV"
  for a in $ARMS_API; do echo "api arm $a: $(api_arm_env "$a")"; done
  echo "sink env: $SINK_ENV"
  echo "ulimit -n: $(ulimit -n)"
} >>"$OUT/env.txt"
[ -s "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"

# if/then instead of &&: with && a failure inside a part would not stop the script (set -e is off in an && list)
if wants api;    then part_api;    fi
if wants sink;   then part_sink;   fi
if wants outbox; then part_outbox; fi

if wants api; then
  echo; echo "== A: step test ($SUM_API) =="; python3 "$ANALYZE" table "$SUM_API" || true
  echo; echo "== A: knee and plateau ($KNEE_TSV) =="; column -t -s $'\t' "$KNEE_TSV" || true
fi
if wants sink; then
  echo; echo "== B: drains ($DRAIN_TSV) =="; column -t -s $'\t' "$DRAIN_TSV" || true
  echo; echo "== B: Redis memory ($MEM_TSV) =="; column -t -s $'\t' "$MEM_TSV" || true
fi
if wants outbox; then
  echo; echo "== C: config PUTs ($SUM_OUTBOX) =="; python3 "$ANALYZE" table "$SUM_OUTBOX" || true
fi
echo; echo "Done. Zoom Grafana to the times in $RUNS_TSV (epoch seconds)."
