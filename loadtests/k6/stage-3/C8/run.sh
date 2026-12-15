#!/usr/bin/env bash
# C8: Outbox failure modes
# ONE command runs everything:
#     ./run.sh            part 1 (crash): 3 repeats x 3 crash points x 2 moments, one 60 s stream each
#                         part 2 (multi): 3 repeats x RELAY_MODE single/multi with two relays, one 60 s stream each
#                         about 40 min in total
#
# The outbox relay publishes committed outbox rows to Kafka: claim (attempts + 1, committed), lock, produce and wait
# for the acks, mark published_at, commit. C8 breaks it on purpose and asks:
#   - killed BEFORE it produces: are the rows only late (never lost), and how late?
#   - killed AFTER Kafka acked but before the mark is committed: is the batch published twice, and is the number of
#     copies exactly the size of that batch?
#   - two relays at once without the leader lock (RELAY_MODE=multi): does one tenant's stream reach the consumer out
#     of version order, how often, and does a consumer that applies by version still end on the right config?
# The "consumer" is order-check.py (in this folder): a console consumer piped into it, it counts duplicates (same
# event_id twice) and order violations (a new event older than one already seen for that tenant) and writes them to
# node_exporter's textfile directory for Grafana.
#
# The stream of ordered changes is k6 (script.js): RATE config PUTs/s over TENANTS fresh tenants, through the real
# admin-api (one transaction = version + 1 and one outbox row).
#
# Part 1, crash. Variables: CRASH point (relay:before-publish | relay:after-publish-before-mark |
# relay:after-mark-before-commit) and MOMENT:
#   steady    relay A runs from the start; at CRASH_AT_S it is armed through POST /debug/faults and dies at its next
#             batch, which holds whatever committed in the last few ms (usually 1 row)
#   backlog   no relay for the first CRASH_AT_S s (rows pile up: RATE x CRASH_AT_S); relay A then starts armed with
#             FAULTS=relay:<point>@b1 and dies in its FIRST batch, a full RELAY_BATCH_SIZE (100) rows
# Then the relay stays dead DOWN_S s, a new relay (no fault) starts on the same port, the stream goes on to DURATION_S,
# and the script waits until every row is published and the checker has read every record. A watcher relay
# (OUTBOX_RELAY_ENABLED=false, port 8022) only reports the backlog gauges, so the oldest unpublished age is visible
# while relay A is dead.
#
# Part 2, multi. The variable is RELAY_MODE (single | multi), always TWO relays (8021 on cpu 1, 8022 on cpu 7). Both
# start BACKLOG_S s after the stream (a backlog of RATE x BACKLOG_S rows, then the steady stream). single: one holds
# the advisory lock, the other stands by. multi: both claim with SKIP LOCKED and publish at the same time.
#
# Usage:  DRY_RUN=1 ./run.sh                                                                    print the plan, run nothing
#         PARTS=crash CRASH_LIST=relay:after-publish-before-mark MOMENT_LIST=backlog REPEATS=1 RESULTS_NAME=c8-trial ./run.sh
#         PARTS=multi MODE_LIST=multi MULTI_REPEATS=1 RESULTS_NAME=c8-trial ./run.sh
#
# Env knobs: PARTS, RATE, TENANTS, DURATION_S, CRASH_LIST, MOMENT_LIST, REPEATS, CRASH_AT_S, DOWN_S, MODE_LIST,
#            MULTI_REPEATS, BACKLOG_S, BATCH_SIZE, PARTITIONS, GAP_S, DRAIN_TIMEOUT_S, RESULTS_NAME, DRY_RUN (see README).
set -euo pipefail

# ---- 1. Settings (override from the environment) ------------------------------
PARTS="${PARTS:-crash multi}"
RATE="${RATE:-50}"                              # config PUTs/s (= outbox rows/s)
TENANTS="${TENANTS:-10}"                        # 10 tenants at 50/s: one change per tenant every 200 ms
DURATION_S="${DURATION_S:-60}"
DURATION="${DURATION_S}s"
CRASH_LIST="${CRASH_LIST:-relay:before-publish relay:after-publish-before-mark relay:after-mark-before-commit}"
MOMENT_LIST="${MOMENT_LIST:-steady backlog}"
REPEATS="${REPEATS:-3}"                         # repeats of part 1 (every cell = point x moment once per repeat)
CRASH_AT_S="${CRASH_AT_S:-20}"                  # seconds into the stream: arm (steady) or start the armed relay (backlog)
DOWN_S="${DOWN_S:-10}"                          # how long the killed relay stays dead before a new one starts
MODE_LIST="${MODE_LIST:-single multi}"          # part 2; the order flips every other repeat
MULTI_REPEATS="${MULTI_REPEATS:-3}"
BACKLOG_S="${BACKLOG_S:-20}"                    # part 2: both relays start this many seconds into the stream
BATCH_SIZE="${BATCH_SIZE:-100}"                 # RELAY_BATCH_SIZE (the relay default, written out)
PARTITIONS="${PARTITIONS:-6}"
GAP_S="${GAP_S:-10}"                            # quiet seconds after each trial, so they are separate in Grafana
DRAIN_TIMEOUT_S="${DRAIN_TIMEOUT_S:-120}"       # longest wait for "every row published" and "checker read everything"
CRASH_WAIT_S="${CRASH_WAIT_S:-15}"              # longest wait for the armed relay to die
RESULTS_NAME="${RESULTS_NAME:-c8-outbox-failure-modes}"
ADMIN_PORT=8020; RELAY_A_PORT=8021; RELAY_B_PORT=8022   # the ports Prometheus scrapes (jobs eventpulse-admin-api / -outbox-relay)
PROM_URL="${PROM_URL:-http://localhost:9090}"
PG_CONTAINER="${PG_CONTAINER:-ep-postgres}"; PG_USER="${PG_USER:-eventpulse}"; PG_DB="${PG_DB:-eventpulse}"
# Pinning (same layout as C1 to C7): admin-api 0,6 | relay A 1, relay B / watcher 7 | brokers 2,8,3,9 | k6 4,10 |
# monitoring + Postgres + the order checker 5,11.
ADMIN_CPUS="${ADMIN_CPUS:-0,6}"
RELAY_A_CPUS="${RELAY_A_CPUS:-1}"
RELAY_B_CPUS="${RELAY_B_CPUS:-7}"
KAFKA_CPUS="${KAFKA_CPUS:-2,8,3,9}"
export K6_CPUS="${K6_CPUS:-4,10}"
MON_CPUS="${MON_CPUS:-5,11}"
KEEP_PINNING="${KEEP_PINNING:-0}"
DRY_RUN="${DRY_RUN:-0}"
RETENTION_MS="${RETENTION_MS:-86400000}"
K_BROKERS="${KAFKA_BROKERS:-localhost:9092,localhost:9094,localhost:9096}"
BOOTSTRAP_INT="kafka1:19092,kafka2:19092,kafka3:19092"        # for the CLI tools inside the containers
ADMIN_KEY="c8-admin-key-0123456789"                           # >= 16 characters; overrides ADMIN_API_KEY of the .env

# The relay settings of every relay in C8. The defaults, written out, except the gauge poll (500 ms instead of 2 s,
# so the oldest-unpublished-age line has enough points) and a short standby poll. RELAY_TOPICS = the trial's topic
# and a lock key of this invocation only: nothing else in the database or on another relay is touched.
RELAY_ENV="RELAY_BATCH_SIZE=$BATCH_SIZE RELAY_POLL_MS=200 RELAY_LISTEN=true RELAY_STANDBY_POLL_MS=1000 RELAY_BACKOFF_INITIAL_MS=200 RELAY_BACKOFF_MAX_MS=10000 RELAY_SEND_TIMEOUT_MS=10000 RELAY_RETENTION_MS=0 OUTBOX_GAUGE_POLL_MS=500 LOG_ENABLED=true KAFKA_LOG_LEVEL=error"
ADMIN_ENV="OUTBOX_NOTIFY=true LOG_ENABLED=false"
# Anything of my shell that could change a run is removed (node --env-file .env does not override variables that are
# already set).
for k in RELAY_MODE RELAY_LOCK_KEY RELAY_BATCH_SIZE RELAY_POLL_MS RELAY_LISTEN RELAY_STANDBY_POLL_MS RELAY_BACKOFF_INITIAL_MS RELAY_BACKOFF_MAX_MS \
         RELAY_SEND_TIMEOUT_MS RELAY_TOPICS RELAY_RETENTION_MS RELAY_RETENTION_INTERVAL_MS RELAY_RETENTION_BATCH OUTBOX_GAUGE_POLL_MS OUTBOX_RELAY_ENABLED \
         OUTBOX_NOTIFY CONFIG_TOPIC ADMIN_API_KEY PG_POOL_MAX PG_STATEMENT_TIMEOUT_MS BODY_LIMIT LOG_ENABLED KAFKA_LOG_LEVEL KAFKA_CLIENT_ID \
         DEBUG_FAULTS FAULTS FAULT_ERRORS PORT; do unset "$k" || true; done

die() { echo "ERROR: $*" >&2; exit 1; }
for p in $PARTS; do case "$p" in crash|multi) ;; *) die "unknown part '$p' (crash multi)";; esac; done
for c in $CRASH_LIST; do case "$c" in relay:before-publish|relay:after-publish-before-mark|relay:after-mark-before-commit) ;; *) die "unknown crash point '$c'";; esac; done
for m in $MOMENT_LIST; do case "$m" in steady|backlog) ;; *) die "unknown moment '$m' (steady backlog)";; esac; done
for m in $MODE_LIST; do case "$m" in single|multi) ;; *) die "unknown RELAY_MODE '$m' (single multi)";; esac; done
[ $(( CRASH_AT_S + DOWN_S + 10 )) -le "$DURATION_S" ] || die "CRASH_AT_S + DOWN_S + 10 must fit in DURATION_S (the stream must still run after the restart)"
[ $(( BACKLOG_S + 10 )) -le "$DURATION_S" ] || die "BACKLOG_S + 10 must fit in DURATION_S"
has_part() { [[ " $PARTS " == *" $1 "* ]]; }
short() { echo "${1#relay:}"; }                 # relay:before-publish -> before-publish

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"      # loadtests/k6/stage-3/C8
STAGE_DIR="$(dirname "$HERE")"
RUNNER_DIR="$(dirname "$STAGE_DIR")"
ANALYZE="$RUNNER_DIR/analyze.py"
REPO="$(cd "$RUNNER_DIR/../.." && pwd)"
ADMIN_DIR="$REPO/services/admin-api"
RELAY_DIR="$REPO/services/outbox-relay"
TEXTFILE_DIR="${TEXTFILE_DIR:-$REPO/infra/compose/textfile}"   # mounted into node_exporter (docker-compose.yml)
OUT="$HERE/results/$RESULTS_NAME"
CAP="$OUT/captures"; RUNS_TSV="$OUT/runs.tsv"; CRASH_TSV="$OUT/crash.tsv"; MULTI_TSV="$OUT/multi.tsv"
# One analyze.py summary per part: the two parts compare different variables (crash point vs relay mode) and
# analyze.py refuses to mix columns in one file.
SUMMARY_CRASH="$OUT/summary-crash.tsv"; SUMMARY_MULTI="$OUT/summary-multi.tsv"

# Per invocation: 4 hex of the start time. Tenants of a trial: c8<inv><part letter><repeat><trial no>-tNN, so every
# trial starts with fresh tenants (versions from 1). The advisory lock key is this invocation's own.
INVOCATION="$(printf '%04x' $(( $(date +%s) & 0xffff )))"
LOCK_KEY=$(( 5000000 + $(date +%s) % 1000000 ))
# The cells of part 1 in a fixed order (point x moment); a repeat runs them in this order (odd) or reversed (even).
CELLS=""; for m in $MOMENT_LIST; do for c in $CRASH_LIST; do CELLS="$CELLS $(short "$c")/$m"; done; done; CELLS="${CELLS# }"
flip() {   # the variant order of repeat $1: as given on odd repeats, reversed on even ones
  if [ $(( $1 % 2 )) = 1 ]; then echo "$2"; else tr ' ' '\n' <<<"$2" | tac | tr '\n' ' ' | sed 's/ $//'; fi
}

# ---- 3. Plan / dry run ---------------------------------------------------------
n_cells=$(wc -w <<<"$CELLS"); n_modes=$(wc -w <<<"$MODE_LIST")
per_trial=$(( 20 + DURATION_S + 15 + GAP_S ))           # start + stream + drain/collect + gap
crash_s=0; multi_s=0
has_part crash && crash_s=$(( REPEATS * n_cells * per_trial ))
has_part multi && multi_s=$(( MULTI_REPEATS * n_modes * per_trial ))
echo "== C8: parts [$PARTS], results in $OUT =="
echo "== stream: $RATE config PUTs/s over $TENANTS tenants for $DURATION ($(( RATE * DURATION_S )) outbox rows per trial), RELAY_BATCH_SIZE=$BATCH_SIZE =="
has_part crash && echo "== part 1: $REPEATS repeats x $n_cells cells [$CELLS]: crash at ${CRASH_AT_S}s, dead ${DOWN_S}s, about $(( (crash_s + 59) / 60 )) min =="
has_part multi && echo "== part 2: $MULTI_REPEATS repeats x RELAY_MODE [$MODE_LIST], two relays start at ${BACKLOG_S}s (backlog $(( RATE * BACKLOG_S )) rows), about $(( (multi_s + 59) / 60 )) min =="
echo "== expected total time: about $(( (crash_s + multi_s + 59) / 60 )) min =="
if [ "$DRY_RUN" = 1 ]; then
  echo "  admin-api: PORT=$ADMIN_PORT ADMIN_API_KEY=<c8 key> CONFIG_TOPIC=<trial topic> $ADMIN_ENV taskset -c $ADMIN_CPUS node --env-file=.env dist/main.js (services/admin-api)"
  echo "  relays:    KAFKA_BROKERS=$K_BROKERS RELAY_TOPICS=<trial topic> RELAY_LOCK_KEY=$LOCK_KEY RELAY_MODE=<single|multi> $RELAY_ENV"
  echo "             relay A :$RELAY_A_PORT on cpu $RELAY_A_CPUS, relay B / watcher :$RELAY_B_PORT on cpu $RELAY_B_CPUS (watcher: OUTBOX_RELAY_ENABLED=false)"
  echo "             node --env-file=.env dist/main.js (services/outbox-relay)"
  echo "  checker:   kafka-console-consumer (inside a broker) | taskset -c $MON_CPUS python3 order-check.py -> $TEXTFILE_DIR/ep_c8.prom"
  echo "  k6:        pinned to $K6_CPUS, via loadtests/k6/runner.sh (SCRIPT=stage-3/C8/script.js, BASE_URL=http://localhost:$ADMIN_PORT)"
  echo "  pinning:   brokers -> $KAFKA_CPUS, monitoring/Postgres -> $MON_CPUS (docker update, restored at exit)"
  if has_part crash; then for rep in $(seq 1 "$REPEATS"); do
    no=0; for cell in $(flip "$rep" "$CELLS"); do
      no=$((no+1)); pt="${cell%/*}"; mo="${cell#*/}"
      if [ "$mo" = steady ]; then how="relay A up from 0 s, POST /debug/faults faults=relay:$pt at ${CRASH_AT_S}s"; else how="no relay until ${CRASH_AT_S}s, then relay A with FAULTS=relay:$pt@b1"; fi
      echo "  crash repeat $rep trial $no: c8-c-r${rep}-${mo}-${pt}  topic c8-c-r${rep}-p${no}  tenants c8${INVOCATION}c${rep}$(printf '%02d' "$no")-t01..  $how; new relay ${DOWN_S}s after the kill"
    done
  done; fi
  if has_part multi; then for rep in $(seq 1 "$MULTI_REPEATS"); do
    no=0; for m in $(flip "$rep" "$MODE_LIST"); do
      no=$((no+1)); echo "  multi repeat $rep trial $no: c8-m-r${rep}-${m}  topic c8-m-r${rep}-p${no}  RELAY_MODE=$m, relays A+B start at ${BACKLOG_S}s"
    done
  done; fi
  exit 0
fi

# ---- 4. Helpers -----------------------------------------------------------------
KAFKA_CONTAINERS=""; MON_CONTAINERS=""; FMT_OPT=""
live_broker() { docker ps --format '{{.Names}}' | grep -E '^ep-kafka[0-9]+$' | sort | head -1; }
kt() { timeout "${TMO:-20}" docker exec "$(live_broker)" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP_INT" "$@"; }
pgq() { docker exec "$PG_CONTAINER" psql -U "$PG_USER" -d "$PG_DB" -tAc "$1"; }
alive() { [ -r "/proc/$1/stat" ] && ! awk '{exit ($3=="Z")?0:1}' "/proc/$1/stat"; }   # a killed child waiting to be reaped is not alive
now_s() { date +%s.%N | cut -c1-14; }                                                 # epoch with 3 decimals
since() { awk -v a="$1" -v b="${2:-$(now_s)}" 'BEGIN{printf "%.1f", b-a}'; }
sleep_until() { local d; d=$(awk -v t="$1" -v n="$(now_s)" 'BEGIN{d=t-n; print (d>0)?d:0}'); sleep "$d"; }

# Sum of one metric on one /metrics page (labels ignored unless a filter is given), or 0.
msum() {
  curl -fsS --max-time 1 "localhost:$1/metrics" 2>/dev/null \
    | awk -v n="$2" -v f="${3:-}" '$1 !~ /^#/ { split($1, a, "{"); if (a[1]==n && (f=="" || index($1, f)>0)) s+=$NF } END{printf "%d", s+0}'
}

detect_containers() {
  KAFKA_CONTAINERS=$(docker ps -a --format '{{.Names}}' | grep -E '^ep-kafka[0-9]+$' | sort | tr '\n' ' ')
  [ "$(wc -w <<<"$KAFKA_CONTAINERS")" = 3 ] || die "expected 3 broker containers, found [$KAFKA_CONTAINERS]"
  MON_CONTAINERS=$(docker ps --format '{{.Names}} {{.Image}}' \
    | awk '$2 ~ /prometheus|grafana|node-exporter|node_exporter|kafka-exporter|postgres-exporter|redis_exporter|redis-exporter|schema-registry/ || $1=="'"$PG_CONTAINER"'" {print $1}' | tr '\n' ' ')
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
  # The console consumer's formatter options were renamed in Kafka 4.x (--property -> --formatter-property).
  if docker exec "$(live_broker)" /opt/kafka/bin/kafka-console-consumer.sh --help 2>&1 | grep -q -- '--formatter-property'; then FMT_OPT=--formatter-property; else FMT_OPT=--property; fi
  pgq "select 1" >/dev/null || die "cannot run psql in container $PG_CONTAINER"
  pgq "select count(*) from information_schema.tables where table_name in ('tenants','tenant_config','outbox')" | grep -qx 3 \
    || die "tables tenants / tenant_config / outbox missing: run the migrations (db/migrations/0008_tenant_config_outbox.sql)"
  curl -fsS --max-time 3 "http://localhost:8081/subjects/config.changed-value/versions/latest" >/dev/null \
    || die "schema config.changed-value not in the registry at :8081 (make schemas): the admin-api cannot encode without it"
  local p
  for p in "$ADMIN_PORT" "$RELAY_A_PORT" "$RELAY_B_PORT"; do
    ss -ltn "sport = :$p" | grep -q LISTEN && die "something already listens on :$p (an admin-api or outbox-relay of 'make up'?). Stop it first"
  done
  [ -d "$TEXTFILE_DIR" ] && [ -w "$TEXTFILE_DIR" ] || die "textfile dir $TEXTFILE_DIR missing or not writable"
  [ -f "$ADMIN_DIR/dist/main.js" ] || die "$ADMIN_DIR/dist/main.js missing: run 'pnpm --filter @eventpulse/admin-api build'"
  [ -f "$ADMIN_DIR/.env" ] || die "$ADMIN_DIR/.env missing (DATABASE_URL)"
  [ -f "$RELAY_DIR/dist/main.js" ] || die "$RELAY_DIR/dist/main.js missing: run 'pnpm --filter @eventpulse/outbox-relay build'"
  grep -rq "ep_outbox_relay_claim_lost_total" "$RELAY_DIR/dist" || die "outbox-relay dist has no ep_outbox_relay_claim_lost_total (added for C8): run 'pnpm --filter @eventpulse/outbox-relay build'"
  grep -rq "claimLost" "$REPO/packages/outbox/dist" || die "packages/outbox dist has no claimLost hook (added for C8): run 'pnpm --filter @eventpulse/outbox-relay build'"
  [ -f "$RELAY_DIR/.env" ] || die "$RELAY_DIR/.env missing (DATABASE_URL)"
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
topic_total() {
  docker exec "$(live_broker)" /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server "$BOOTSTRAP_INT" --topic "$TOPIC" --time -1 2>/dev/null \
    | awk -F: '{s+=$3} END{print s+0}'
}

# The trial's tenants (fresh: versions start at 1) and, at the end, everything the trial left in Postgres.
create_tenants() {
  local vals="" n
  for n in $(seq 1 "$TENANTS"); do vals="$vals${vals:+,}('$TPFX-t$(printf '%02d' "$n")','C8 $TPFX')"; done
  pgq "INSERT INTO tenants (tenant_id, name) VALUES $vals ON CONFLICT DO NOTHING" >/dev/null
}
drop_trial_rows() {   # the outbox rows of the topic and the tenants (like the e2e cleanup). Only C8 names.
  [ -n "${TOPIC:-}" ] && [ -n "${TPFX:-}" ] || return 0
  pgq "DELETE FROM outbox WHERE topic = '$TOPIC'; DELETE FROM tenant_config WHERE tenant_id LIKE '$TPFX-t%'; DELETE FROM tenants WHERE tenant_id LIKE '$TPFX-t%'" >/dev/null 2>&1 || true
}

# --- processes -------------------------------------------------------------------
ADMIN_PID=""; RELAY_A_PID=""; RELAY_B_PID=""; CHECK_PID=""; K6_PID=""
start_admin() {
  ( cd "$ADMIN_DIR" && exec env PORT="$ADMIN_PORT" ADMIN_API_KEY="$ADMIN_KEY" CONFIG_TOPIC="$TOPIC" $ADMIN_ENV \
      taskset -c "$ADMIN_CPUS" node --env-file=.env dist/main.js ) >>"$CAP/$testid.admin.out" 2>&1 &
  ADMIN_PID=$!
  local _
  for _ in $(seq 1 300); do curl -fsS --max-time 1 "localhost:$ADMIN_PORT/readyz" >/dev/null 2>&1 && return 0; alive "$ADMIN_PID" || break; sleep 0.1; done
  die "admin-api not ready (see $CAP/$testid.admin.out)"
}
# start_relay <A|B> <port> <cpus> <log suffix> [VAR=value ...]   sets RELAY_A_PID or RELAY_B_PID
start_relay() {
  local which="$1" port="$2" cpus="$3" suf="$4"; shift 4
  # shellcheck disable=SC2086
  ( cd "$RELAY_DIR" && exec env PORT="$port" KAFKA_BROKERS="$K_BROKERS" RELAY_TOPICS="$TOPIC" RELAY_LOCK_KEY="$LOCK_KEY" \
      KAFKA_CLIENT_ID="c8-relay-$suf" $RELAY_ENV "$@" taskset -c "$cpus" node --env-file=.env dist/main.js ) >>"$CAP/$testid.relay-$suf.out" 2>&1 &
  if [ "$which" = A ]; then RELAY_A_PID=$!; else RELAY_B_PID=$!; fi
}
wait_ready() {   # wait_ready <port> <pid>: /readyz (Postgres and, unless disabled, the Kafka producer)
  local _
  for _ in $(seq 1 300); do curl -fsS --max-time 1 "localhost:$1/readyz" >/dev/null 2>&1 && return 0; alive "$2" || return 1; sleep 0.1; done
  return 1
}
stop_pid() {   # SIGTERM (a relay finishes its batch and releases the lock), up to 10 s, then SIGKILL
  local p="$1" i
  [ -n "$p" ] || return 0
  kill -TERM "$p" 2>/dev/null || true
  for i in $(seq 1 100); do alive "$p" || break; sleep 0.1; done
  kill -KILL "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true
}

# The order checker: a console consumer INSIDE a broker container piped into order-check.py on the host. The
# consumer writes its own pid to a file in the container first, so it can be killed there: killing the docker exec
# client alone would leave the Java process running inside the container.
start_checker() {   # start_checker <part> <variant> <moment>
  local cc="/tmp/c8-$testid.pid"
  ( docker exec "$(live_broker)" sh -c "echo \$\$ > $cc; exec /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server $BOOTSTRAP_INT \
        --topic $TOPIC --from-beginning --group c8-check-$testid \
        $FMT_OPT print.partition=true $FMT_OPT print.offset=true $FMT_OPT print.headers=true $FMT_OPT print.key=true $FMT_OPT print.value=false" 2>>"$CAP/$testid.checker.err" \
    | tr -d '\r' | taskset -c "$MON_CPUS" python3 -u "$HERE/order-check.py" --textfile "$TEXTFILE_DIR" --state "$CAP/$testid.check.state" \
        --violations "$CAP/$testid.violations.tsv" --labels "testid=$testid,part=$1,variant=$2,moment=$3" ) 2>>"$CAP/$testid.checker.err" &
  CHECK_PID=$!
}
check_val() { awk -F= -v k="$1" '$1==k {v=$2} END{print (v=="" ? 0 : v)}' "$CAP/$testid.check.state" 2>/dev/null || echo 0; }
stop_checker() {
  [ -n "${CHECK_PID:-}" ] || return 0
  docker exec "$(live_broker)" sh -c "[ -f /tmp/c8-$testid.pid ] && kill \$(cat /tmp/c8-$testid.pid); rm -f /tmp/c8-$testid.pid" 2>/dev/null || true
  local i; for i in $(seq 1 100); do alive "$CHECK_PID" || break; sleep 0.1; done
  kill_tree "$CHECK_PID"; wait "$CHECK_PID" 2>/dev/null || true
  CHECK_PID=""
  rm -f "$TEXTFILE_DIR/ep_c8.prom"
}

kill_tree() { local c; for c in $(pgrep -P "$1" 2>/dev/null); do kill_tree "$c"; done; kill -TERM "$1" 2>/dev/null || true; }
stop_all() {
  if [ -n "${K6_PID:-}" ] && kill -0 "$K6_PID" 2>/dev/null; then kill_tree "$K6_PID"; wait "$K6_PID" 2>/dev/null || true; fi
  K6_PID=""
  stop_pid "$RELAY_A_PID"; stop_pid "$RELAY_B_PID"; stop_pid "$ADMIN_PID"
  RELAY_A_PID=""; RELAY_B_PID=""; ADMIN_PID=""
  stop_checker
}
cleanup() {
  stop_all
  drop_trial_rows     # an aborted trial must not leave unpublished rows for a deleted topic behind
  restore_pinning
}
trap cleanup EXIT

record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }   # testid phase start end status

run_k6() {   # run_k6 <label> [extra VAR=value ...]   (extra env names are forwarded to k6 by runner.sh)
  local label="$1"; shift
  ( cd "$RUNNER_DIR" && env RESULTS_ROOT="$HERE/results" RESULTS_NAME="$RESULTS_NAME" LABEL="$label" SCRIPT="stage-3/C8/script.js" \
      RATE="$RATE" DURATION="$DURATION" TENANTS="$TENANTS" TENANT_PREFIX="$TPFX" ADMIN_KEY="$ADMIN_KEY" \
      BASE_URL="http://localhost:$ADMIN_PORT" ROUTE="/healthz" "$@" ./runner.sh ) >>"$CAP/$label.k6.out" 2>&1
}
lap_json() { find "$OUT" -name "${1}_*-lap.json" 2>/dev/null | sort | tail -1; }
jc() { [ -n "$1" ] && jq -r --arg m "$2" '.metrics[$m].count // .metrics[$m].values.count // 0' "$1" || echo NA; }

# After the stream: every row of the topic published, then the checker has read every record of the topic.
wait_published() {
  local i
  for i in $(seq 1 "$DRAIN_TIMEOUT_S"); do
    [ "$(pgq "SELECT count(*) FROM outbox WHERE topic='$TOPIC' AND published_at IS NULL")" = 0 ] && return 0; sleep 1
  done
  return 1
}
wait_checker() {
  local total i; total=$(topic_total)
  for i in $(seq 1 $(( DRAIN_TIMEOUT_S * 2 ))); do
    [ "$(check_val consumed)" -ge "$total" ] && return 0; sleep 0.5
  done
  return 1
}
# Postgres view of the trial's rows: "rows published retried max_attempts delay_p50_s delay_p99_s delay_max_s"
#   retried = rows with attempts > 1 (claimed more than once; the relay's upper bound on duplicates)
#   delay   = published_at - created_at (commit -> marked; for a republished row the LAST mark)
pg_stats() {
  pgq "SELECT count(*), count(published_at), count(*) FILTER (WHERE attempts > 1), coalesce(max(attempts),0),
         coalesce(round(percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM published_at - created_at))::numeric, 3), 0),
         coalesce(round(percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM published_at - created_at))::numeric, 3), 0),
         coalesce(round(max(extract(epoch FROM published_at - created_at))::numeric, 3), 0)
       FROM outbox WHERE topic = '$TOPIC'" | tr '|' ' ' | tr -d '\r'
}
summarize() {   # summarize <summary file> <testid> <var name> <var value> [--extra k=v ...]
  local out="$1"; shift
  local j; j=$(lap_json "$1"); local id="$1" vn="$2" vv="$3"; shift 3
  [ -n "$j" ] || { echo "WARN: no lap JSON for $id" >&2; return 0; }
  python3 "$ANALYZE" row --json "$j" --testid "$id" --phase measured --rate "$RATE" --var "$vn=$vv" "$@" \
    --ok-code 200 --fail-code 503 --out "$out" || echo "WARN: analyze.py failed for $id" >&2
}

# ---- 5. Part 1: one crash trial -----------------------------------------------------------
crash_trial() {   # crash_trial <trial no> <short point> <moment>
  local no="$1" pt="$2" mo="$3" point="relay:$2" status=ok t0 t1 t_crash t_kill="" t_restart died=no fault_rows=NA
  local pub_k=NA unpub_k=NA claimed_k=NA kafka_k=NA down_s=NA rows published retried maxatt d50 d99 dmax kafka total_puts j
  testid="c8-c-r${rep}-${mo}-${pt}"; TOPIC="c8-c-r${rep}-p${no}"; TPFX="c8${INVOCATION}c${rep}$(printf '%02d' "$no")"
  echo; echo "== crash repeat $rep trial $no: $point, $mo ($testid, topic $TOPIC, tenants $TPFX-t01..) =="
  CAP_FILE="$CAP/$testid.txt"; : >"$CAP_FILE"
  for c in $KAFKA_CONTAINERS; do for _ in $(seq 1 60); do [ "$(docker inspect -f '{{.State.Health.Status}}' "$c")" = healthy ] && break; sleep 1; done; done
  recreate_topic "$TOPIC"; create_tenants
  start_checker crash "$pt" "$mo"
  start_admin
  # The watcher: a relay that publishes nothing and only reports ep_outbox_unpublished / oldest age every 500 ms.
  start_relay B "$RELAY_B_PORT" "$RELAY_B_CPUS" watcher OUTBOX_RELAY_ENABLED=false RELAY_MODE=single
  wait_ready "$RELAY_B_PORT" "$RELAY_B_PID" || die "watcher relay not ready (see $CAP/$testid.relay-watcher.out)"
  if [ "$mo" = steady ]; then
    start_relay A "$RELAY_A_PORT" "$RELAY_A_CPUS" a1 RELAY_MODE=single DEBUG_FAULTS=true
    wait_ready "$RELAY_A_PORT" "$RELAY_A_PID" || die "relay A not ready (see $CAP/$testid.relay-a1.out)"
    for _ in $(seq 1 50); do [ "$(msum "$RELAY_A_PORT" ep_outbox_relay_is_leader)" = 1 ] && break; sleep 0.1; done
  fi
  echo "=== $testid start $(date -Is): point $point, moment $mo, RELAY_BATCH_SIZE=$BATCH_SIZE, lock key $LOCK_KEY" >>"$CAP_FILE"

  t0=$(now_s)
  run_k6 "$testid" PART=crash VARIANT="$pt" MOMENT="$mo" &
  K6_PID=$!
  t_crash=$(awk -v a="$t0" -v b="$CRASH_AT_S" 'BEGIN{printf "%.3f", a+b}')
  sleep_until "$t_crash"
  if [ "$mo" = steady ]; then
    curl -fsS --max-time 2 -X POST "localhost:$RELAY_A_PORT/debug/faults" -H 'content-type: application/json' \
      -d "{\"faults\":\"$point\"}" >>"$CAP_FILE" 2>&1 || { status=ARM_FAILED; echo "!! could not arm relay A"; }
    echo >>"$CAP_FILE"
  else
    start_relay A "$RELAY_A_PORT" "$RELAY_A_CPUS" a1 RELAY_MODE=single DEBUG_FAULTS=true FAULTS="$point@b1"
  fi
  echo "=== $testid armed $(date -Is) ($(since "$t0") s into the stream): $point $([ "$mo" = steady ] && echo 'via POST /debug/faults' || echo '@b1 at start')" >>"$CAP_FILE"
  # Watch relay A's pid every 20 ms. Right after it dies: what Postgres and Kafka hold at that moment.
  for _ in $(seq 1 $(( CRASH_WAIT_S * 50 ))); do alive "$RELAY_A_PID" || { died=yes; break; }; sleep 0.02; done
  if [ "$died" = yes ]; then
    t_kill=$(now_s); wait "$RELAY_A_PID" 2>/dev/null || true
    read -r pub_k unpub_k claimed_k < <(pgq "SELECT count(published_at), count(*) - count(published_at), count(*) FILTER (WHERE published_at IS NULL AND attempts > 0) FROM outbox WHERE topic='$TOPIC'" | tr '|' ' ' | tr -d '\r')
    kafka_k=$(topic_total)
    fault_rows=$(grep -a "CRASH_AT=$point" "$CAP/$testid.relay-a1.out" | head -1 | sed -n 's/.*rows=\([0-9]*\).*/\1/p')
    [ -n "$fault_rows" ] || { fault_rows=NA; status=DIED_OTHERWISE; echo "!! relay A died without the [fault] line"; }
    echo "=== $testid kill $(date -Is) ($(since "$t0") s): published $pub_k, unpublished $unpub_k, claimed-not-published $claimed_k, kafka records $kafka_k, fault rows=$fault_rows" >>"$CAP_FILE"
    echo "  relay A killed at $(since "$t0") s: batch rows=$fault_rows; published $pub_k, kafka $kafka_k (kafka - published = $(( kafka_k - pub_k )) copies to come), claimed-not-published $claimed_k"
  else
    status=NO_CRASH; echo "!! relay A did not die within ${CRASH_WAIT_S}s"; stop_pid "$RELAY_A_PID"; t_kill=$(now_s)
  fi
  RELAY_A_PID=""
  sleep_until "$(awk -v a="$t_kill" -v b="$DOWN_S" 'BEGIN{printf "%.3f", a+b}')"
  start_relay A "$RELAY_A_PORT" "$RELAY_A_CPUS" a2 RELAY_MODE=single
  wait_ready "$RELAY_A_PORT" "$RELAY_A_PID" || { status=NO_RESTART; echo "!! the new relay did not get ready"; }
  t_restart=$(now_s); down_s=$(since "$t_kill" "$t_restart")
  echo "=== $testid restart $(date -Is) ($(since "$t0") s): new relay ready, down ${down_s}s" >>"$CAP_FILE"

  wait "$K6_PID" || { [ "$status" = ok ] && status=FAILED; echo "!! $testid: k6 failed (dropped iterations?) - see $CAP/$testid.k6.out"; }
  K6_PID=""
  wait_published || { [ "$status" = ok ] && status=DRAIN_TIMEOUT; echo "!! unpublished rows left after ${DRAIN_TIMEOUT_S}s"; }
  wait_checker || { [ "$status" = ok ] && status=CHECK_SHORT; echo "!! the checker did not read every record"; }
  t1=$(date +%s)
  local repub_a2 batch_a2; repub_a2=$(msum "$RELAY_A_PORT" ep_outbox_republished_total); batch_a2=$(msum "$RELAY_A_PORT" ep_outbox_relay_batch_rows_count)
  total_puts=$(msum "$ADMIN_PORT" ep_outbox_enqueued_total)
  kafka=$(topic_total)
  stop_all
  read -r rows published retried maxatt d50 d99 dmax < <(pg_stats)
  local consumed distinct dups viol gaps copies lost
  consumed=$(check_val consumed); distinct=$(check_val distinct); dups=$(check_val duplicates); viol=$(check_val violations)
  gaps=$(check_val version_gaps); copies=$(check_val max_copies)
  lost=$(( rows - distinct ))
  echo "=== $testid end $(date -Is): rows $rows, kafka $kafka, consumer distinct $distinct dups $dups violations $viol gaps $gaps" >>"$CAP_FILE"
  j=$(lap_json "$testid")
  record "$testid" "crash $point $mo" "${t0%.*}" "$t1" "$status"
  printf '%s\n' "$testid	$rep	$pt	$mo	${t0%.*}	$t1	$status	$died	$fault_rows	$pub_k	$unpub_k	$claimed_k	$kafka_k	$down_s	$total_puts	$rows	$published	$retried	$maxatt	$d50	$d99	$dmax	$kafka	$consumed	$distinct	$dups	$copies	$viol	$gaps	$lost	$repub_a2	$batch_a2	$(jc "$j" 'c8_puts{outcome:ok}')	$(jc "$j" dropped_iterations)" >>"$CRASH_TSV"
  echo "  rows $rows (retried $retried, max attempts $maxatt), kafka $kafka, consumer: distinct $distinct, duplicates $dups, violations $viol, version gaps $gaps, lost $lost"
  echo "  delay commit->published p50/p99/max ${d50}/${d99}/${dmax} s, down ${down_s} s  [$status]"
  summarize "$SUMMARY_CRASH" "$testid" crash "$pt" --rows "$rows" --extra "moment=$mo" --extra "repeat=$rep" --extra "batch_at_crash=$fault_rows" --extra "dups=$dups" \
    --extra "lost=$lost" --extra "violations=$viol" --extra "retried=$retried" --extra "delay_max_s=$dmax"
  drop_trial_rows
  kt --delete --topic "$TOPIC" >/dev/null 2>&1 || true
  sleep "$GAP_S"
}

# ---- 6. Part 2: one two-relay trial ---------------------------------------------------------
multi_trial() {   # multi_trial <trial no> <single|multi>
  local no="$1" mode="$2" status=ok t0 t1 t_start rows published retried maxatt d50 d99 dmax kafka total_puts j
  testid="c8-m-r${rep}-${mode}"; TOPIC="c8-m-r${rep}-p${no}"; TPFX="c8${INVOCATION}m${rep}$(printf '%02d' "$no")"
  echo; echo "== multi repeat $rep trial $no: RELAY_MODE=$mode ($testid, topic $TOPIC, tenants $TPFX-t01..) =="
  CAP_FILE="$CAP/$testid.txt"; : >"$CAP_FILE"
  for c in $KAFKA_CONTAINERS; do for _ in $(seq 1 60); do [ "$(docker inspect -f '{{.State.Health.Status}}' "$c")" = healthy ] && break; sleep 1; done; done
  recreate_topic "$TOPIC"; create_tenants
  start_checker multi "$mode" backlog
  start_admin
  echo "=== $testid start $(date -Is): RELAY_MODE=$mode, two relays from ${BACKLOG_S}s, RELAY_BATCH_SIZE=$BATCH_SIZE, lock key $LOCK_KEY" >>"$CAP_FILE"

  t0=$(now_s)
  run_k6 "$testid" PART=multi VARIANT="$mode" MOMENT=backlog &
  K6_PID=$!
  sleep_until "$(awk -v a="$t0" -v b="$BACKLOG_S" 'BEGIN{printf "%.3f", a+b}')"
  t_start=$(now_s)
  start_relay A "$RELAY_A_PORT" "$RELAY_A_CPUS" a RELAY_MODE="$mode"
  start_relay B "$RELAY_B_PORT" "$RELAY_B_CPUS" b RELAY_MODE="$mode"
  wait_ready "$RELAY_A_PORT" "$RELAY_A_PID" || { status=NOT_READY; echo "!! relay A not ready"; }
  wait_ready "$RELAY_B_PORT" "$RELAY_B_PID" || { status=NOT_READY; echo "!! relay B not ready"; }
  echo "=== $testid relays started $(date -Is) ($(since "$t0") s): leaders A=$(msum "$RELAY_A_PORT" ep_outbox_relay_is_leader) B=$(msum "$RELAY_B_PORT" ep_outbox_relay_is_leader)" >>"$CAP_FILE"

  wait "$K6_PID" || { [ "$status" = ok ] && status=FAILED; echo "!! $testid: k6 failed (dropped iterations?) - see $CAP/$testid.k6.out"; }
  K6_PID=""
  wait_published || { [ "$status" = ok ] && status=DRAIN_TIMEOUT; echo "!! unpublished rows left after ${DRAIN_TIMEOUT_S}s"; }
  wait_checker || { [ "$status" = ok ] && status=CHECK_SHORT; echo "!! the checker did not read every record"; }
  t1=$(date +%s)
  local pa pb ra rb la lb ba bb
  pa=$(msum "$RELAY_A_PORT" ep_outbox_published_total); pb=$(msum "$RELAY_B_PORT" ep_outbox_published_total)
  ra=$(msum "$RELAY_A_PORT" ep_outbox_republished_total); rb=$(msum "$RELAY_B_PORT" ep_outbox_republished_total)
  la=$(msum "$RELAY_A_PORT" ep_outbox_relay_claim_lost_total); lb=$(msum "$RELAY_B_PORT" ep_outbox_relay_claim_lost_total)
  ba=$(msum "$RELAY_A_PORT" ep_outbox_relay_batch_rows_count); bb=$(msum "$RELAY_B_PORT" ep_outbox_relay_batch_rows_count)
  total_puts=$(msum "$ADMIN_PORT" ep_outbox_enqueued_total)
  kafka=$(topic_total)
  stop_all
  read -r rows published retried maxatt d50 d99 dmax < <(pg_stats)
  # The backlog: rows committed before the relays started, the last of their ids, and how long it took to publish them.
  local backlog_rows backlog_max_id catchup_s
  read -r backlog_rows backlog_max_id catchup_s < <(pgq "SELECT count(*), coalesce(max(id),0),
      coalesce(round((extract(epoch FROM max(published_at)) - $t_start)::numeric, 3), 0)
      FROM outbox WHERE topic='$TOPIC' AND created_at < to_timestamp($t_start)" | tr '|' ' ' | tr -d '\r')
  local consumed distinct dups viol gaps depth lost v_backlog v_steady
  consumed=$(check_val consumed); distinct=$(check_val distinct); dups=$(check_val duplicates); viol=$(check_val violations)
  gaps=$(check_val version_gaps); depth=$(check_val depth_max); lost=$(( rows - distinct ))
  v_backlog=$(awk -F'\t' -v m="$backlog_max_id" '$4 != "" && $4+0 <= m+0 {n++} END{print n+0}' "$CAP/$testid.violations.tsv" 2>/dev/null || echo NA)
  v_steady=$(awk -F'\t' -v m="$backlog_max_id" '$4 != "" && $4+0 > m+0 {n++} END{print n+0}' "$CAP/$testid.violations.tsv" 2>/dev/null || echo NA)
  echo "=== $testid end $(date -Is): rows $rows (backlog $backlog_rows up to id $backlog_max_id), kafka $kafka, published A $pa B $pb, violations $viol (backlog $v_backlog, steady $v_steady)" >>"$CAP_FILE"
  j=$(lap_json "$testid")
  record "$testid" "multi $mode" "${t0%.*}" "$t1" "$status"
  printf '%s\n' "$testid	$rep	$mode	${t0%.*}	$t1	$status	$total_puts	$rows	$backlog_rows	$catchup_s	$published	$pa	$pb	$retried	$maxatt	$ra	$rb	$la	$lb	$ba	$bb	$d50	$d99	$dmax	$kafka	$consumed	$distinct	$dups	$viol	$v_backlog	$v_steady	$depth	$gaps	$lost	$(jc "$j" 'c8_puts{outcome:ok}')	$(jc "$j" dropped_iterations)" >>"$MULTI_TSV"
  echo "  rows $rows (backlog $backlog_rows, published in ${catchup_s}s), published by A $pa / B $pb, retried rows $retried (claim lost A $la / B $lb)"
  echo "  consumer: distinct $distinct, duplicates $dups, violations $viol (backlog $v_backlog, steady $v_steady, deepest $depth), gaps $gaps, lost $lost  [$status]"
  summarize "$SUMMARY_MULTI" "$testid" mode "$mode" --rows "$rows" --extra "repeat=$rep" --extra "violations=$viol" --extra "v_backlog=$v_backlog" --extra "v_steady=$v_steady" \
    --extra "dups=$dups" --extra "lost=$lost" --extra "retried=$retried" --extra "pub_a=$pa" --extra "pub_b=$pb"
  drop_trial_rows
  kt --delete --topic "$TOPIC" >/dev/null 2>&1 || true
  sleep "$GAP_S"
}

# ---- 7. Main ------------------------------------------------------------------
preflight
mkdir -p "$CAP"
{
  echo "experiment: C8   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo n/a) $(git -C "$REPO" status --porcelain 2>/dev/null | wc -l) dirty files"
  echo "kernel: $(uname -r)   node: $(node -v 2>/dev/null)   k6: $(k6 version 2>/dev/null | head -1)"
  echo "settings: PARTS=[$PARTS] RATE=$RATE TENANTS=$TENANTS DURATION=$DURATION CRASH_LIST=[$CRASH_LIST] MOMENT_LIST=[$MOMENT_LIST] REPEATS=$REPEATS CRASH_AT_S=$CRASH_AT_S DOWN_S=$DOWN_S MODE_LIST=[$MODE_LIST] MULTI_REPEATS=$MULTI_REPEATS BACKLOG_S=$BACKLOG_S BATCH_SIZE=$BATCH_SIZE PARTITIONS=$PARTITIONS"
  echo "pinning: admin-api $ADMIN_CPUS | relay A $RELAY_A_CPUS | relay B/watcher $RELAY_B_CPUS | brokers $KAFKA_CPUS | k6 $K6_CPUS | monitoring/pg/checker $MON_CPUS"
  echo "relay env: $RELAY_ENV RELAY_LOCK_KEY=$LOCK_KEY"
  echo "admin env: $ADMIN_ENV"
  echo "postgres: $(pgq 'show server_version' | tr -d ' ')   console consumer option: $FMT_OPT"
  echo "invocation: $INVOCATION"
} >"$OUT/env.txt"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
[ -f "$CRASH_TSV" ] || printf 'testid\trepeat\tpoint\tmoment\tstart_epoch\tend_epoch\tstatus\tdied\tbatch_at_crash\tpublished_at_kill\tunpublished_at_kill\tclaimed_at_kill\tkafka_at_kill\tdown_s\tenqueued\trows\tpublished\tretried\tmax_attempts\tdelay_p50_s\tdelay_p99_s\tdelay_max_s\tkafka\tconsumed\tdistinct\tduplicates\tmax_copies\tviolations\tversion_gaps\tlost\trepublished_new_relay\tbatches_new_relay\tputs_ok\tdropped\n' >"$CRASH_TSV"
[ -f "$MULTI_TSV" ] || printf 'testid\trepeat\tmode\tstart_epoch\tend_epoch\tstatus\tenqueued\trows\tbacklog_rows\tcatchup_s\tpublished\tpub_a\tpub_b\tretried\tmax_attempts\trepub_a\trepub_b\tclaim_lost_a\tclaim_lost_b\tbatches_a\tbatches_b\tdelay_p50_s\tdelay_p99_s\tdelay_max_s\tkafka\tconsumed\tdistinct\tduplicates\tviolations\tviolations_backlog\tviolations_steady\treorder_depth_max\tversion_gaps\tlost\tputs_ok\tdropped\n' >"$MULTI_TSV"

for c in $KAFKA_CONTAINERS; do pin_container "$c" "$KAFKA_CPUS"; done
for c in $MON_CONTAINERS; do pin_container "$c" "$MON_CPUS"; done

if has_part crash; then
  for rep in $(seq 1 "$REPEATS"); do
    echo; echo "######## crash repeat $rep: cell order [$(flip "$rep" "$CELLS")] ########"
    no=0; for cell in $(flip "$rep" "$CELLS"); do no=$((no+1)); crash_trial "$no" "${cell%/*}" "${cell#*/}"; done
  done
fi
if has_part multi; then
  for rep in $(seq 1 "$MULTI_REPEATS"); do
    echo; echo "######## multi repeat $rep: mode order [$(flip "$rep" "$MODE_LIST")] ########"
    no=0; for m in $(flip "$rep" "$MODE_LIST"); do no=$((no+1)); multi_trial "$no" "$m"; done
  done
fi

if has_part crash; then echo; echo "== crash trials ($CRASH_TSV) =="; column -t -s $'\t' "$CRASH_TSV" 2>/dev/null || cat "$CRASH_TSV"; fi
if has_part multi; then echo; echo "== two-relay trials ($MULTI_TSV) =="; column -t -s $'\t' "$MULTI_TSV" 2>/dev/null || cat "$MULTI_TSV"; fi
if has_part crash; then echo; echo "== k6 streams, part 1 ($SUMMARY_CRASH) =="; python3 "$ANALYZE" table "$SUMMARY_CRASH" 2>/dev/null || echo "(no summary rows)"; fi
if has_part multi; then echo; echo "== k6 streams, part 2 ($SUMMARY_MULTI) =="; python3 "$ANALYZE" table "$SUMMARY_MULTI" 2>/dev/null || echo "(no summary rows)"; fi
echo; echo "Done. Zoom Grafana to the times in $RUNS_TSV (epoch seconds)."
