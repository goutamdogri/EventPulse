#!/usr/bin/env bash
# C11: Registry unavailable
# ONE command runs everything:
#     ./run.sh            3 outage kinds x 3 repeats = 9 trials, about 25 min (DRY_RUN=1 prints it)
#
# Every process of the pipeline reaches the schema registry through toxiproxy (proxy "registry", localhost:18081 ->
# host:8081), so the registry can be taken away from them while run.sh itself still talks to it directly on :8081.
# One trial (t = seconds since k6 started; defaults in brackets):
#
#   before t=0     fresh topic + two DLQ topics; a fresh subject with events/v1 and events/v2 (FULL_TRANSITIVE).
#                  WARM processes start and get their schema ids while the registry is up:
#                    API A  :8000  writes events/v2     (the main traffic)
#                    API N  :8030  writes events/v1     (idle until the "new id" moment)
#                    sink W :8001  reads with events/v2 (group <trial>-w)
#   t=0            k6: RATE events/s to API A for WARM_S + OUTAGE_S + AFTER_S [20 + 60 + 30 s]
#   t=WARM_S       OUTAGE starts, one of:
#                    down   toxiproxy proxy disabled: connection refused (what clients see when the registry is stopped)
#                    hang   toxiproxy "timeout" toxic, timeout 0: connections open, nothing ever answers (a hung
#                           registry or a network black hole); every call costs SCHEMA_REGISTRY_TIMEOUT_MS
#                    stop   docker stop of the real registry container (ep-schema-registry); recovery includes its restart
#   +DEPLOY_AT_S   [5]  a deploy needs the registry: `schema-check register` of a new subject through the proxy
#   +COLD_AT_S     [10] COLD processes start (restart / new pod / scale-out during the outage):
#                    sink C :8002  reads with events/v2, new group <trial>-c, from the beginning of the topic
#                    API C  :8031  writes events/v2; run.sh POSTs one event per second to it (ids -8002-)
#   +NEWID_AT_S    [30] k6 sends NEWID_RATE [5] events/s for NEWID_S [10 s] to API N: v1 records, a writer id the
#                       warm sink W has never seen
#   t=WARM_S+OUTAGE_S   the registry comes back (proxy enabled / toxic removed / docker start + healthy)
#                  then the same deploy again (must work), k6 runs AFTER_S more seconds, both sink groups drain.
#   after          audit: rows in Postgres = events accepted (k6 + probes), stored twice = 0, dead letters = 0.
#
# A 1 s monitor (cheap: two /metrics pages and a few HTTP status codes) writes captures/<testid>.timeline.tsv and the
# node_exporter textfile ep_c11.prom (outage marker + registry reachable through the proxy) for Grafana.
#
# Usage:  DRY_RUN=1 ./run.sh                                                    print the plan, run nothing
#         OUTAGES=down REPEATS=1 RESULTS_NAME=c11-trial ./run.sh                one trial (never quote it)
#
# Env knobs: OUTAGES, REPEATS, RATE, WARM_S, OUTAGE_S, AFTER_S, COLD_AT_S, DEPLOY_AT_S, NEWID_AT_S, NEWID_S,
#            NEWID_RATE, PARTITIONS, SINK_PAUSE_MS, REGISTRY_TIMEOUT_MS, INIT_RETRY_MAX_MS, DRAIN_TIMEOUT_S, GAP_S,
#            KEEP_DATA, RESULTS_NAME, DRY_RUN (see README).
set -euo pipefail

# ---- 1. Settings (override from the environment) ------------------------------
OUTAGES="${OUTAGES:-down hang stop}"
REPEATS="${REPEATS:-3}"
RATE="${RATE:-200}"                         # events/s to the warm API A (correctness, not load: kept low)
WARM_S="${WARM_S:-20}"                      # registry up, everything warm
OUTAGE_S="${OUTAGE_S:-60}"                  # registry away
AFTER_S="${AFTER_S:-30}"                    # load after the registry is back
DEPLOY_AT_S="${DEPLOY_AT_S:-5}"             # into the outage: the deploy step (schema-check register)
COLD_AT_S="${COLD_AT_S:-10}"                # into the outage: cold sink C and cold API C start
NEWID_AT_S="${NEWID_AT_S:-30}"              # into the outage: API N starts sending v1 records
NEWID_S="${NEWID_S:-10}"
NEWID_RATE="${NEWID_RATE:-5}"
PARTITIONS="${PARTITIONS:-3}"
SINK_PAUSE_MS="${SINK_PAUSE_MS:-5000}"       # consumer-sink default: partition pause after a failed chunk
REGISTRY_TIMEOUT_MS="${REGISTRY_TIMEOUT_MS:-2000}"   # SCHEMA_REGISTRY_TIMEOUT_MS of every service (its default)
INIT_RETRY_MAX_MS="${INIT_RETRY_MAX_MS:-5000}"       # SCHEMA_INIT_RETRY_MAX_MS of the APIs (its default)
DRAIN_TIMEOUT_S="${DRAIN_TIMEOUT_S:-120}"   # longest wait until both sink groups have nothing left to read
REGISTRY_START_TIMEOUT_S="${REGISTRY_START_TIMEOUT_S:-180}"   # stop: longest wait for the restarted registry
GAP_S="${GAP_S:-10}"                        # quiet seconds after each trial, so they are separate in Grafana
KEEP_DATA="${KEEP_DATA:-0}"                 # 1 = keep the trial's events and dlq_meta rows (default: deleted)
RESULTS_NAME="${RESULTS_NAME:-c11-registry-unavailable}"
API_PORT=8000; SINK_W_PORT=8001; SINK_C_PORT=8002     # scraped by Prometheus
API_N_PORT="${API_N_PORT:-8030}"; API_C_PORT="${API_C_PORT:-8031}"   # NOT scraped: read by run.sh (timeline, captures)
BASE_URL="http://localhost:$API_PORT"
PROM_URL="${PROM_URL:-http://localhost:9090}"
REGISTRY_URL="${REGISTRY_URL:-http://localhost:8081}"    # run.sh's own setup and cleanup (direct)
PROXY_URL="${PROXY_URL:-http://localhost:18081}"         # what every service and the deploy probe use
TOXI_URL="${TOXI_URL:-http://localhost:8474}"
TOXIC="c11_hang"
REGISTRY_CONTAINER="${REGISTRY_CONTAINER:-ep-schema-registry}"
TEXTFILE_DIR="${TEXTFILE_DIR:-}"            # default: <repo>/infra/compose/textfile (node_exporter's textfile dir)
PG_CONTAINER="${PG_CONTAINER:-ep-postgres}"; PG_USER="${PG_USER:-eventpulse}"; PG_DB="${PG_DB:-eventpulse}"
# Pinning (taskset only; the containers are not moved): API A 0,6 | API N + API C 2,8 | sink W 1 | sink C 7 |
# k6 4,10 | monitor, CLI tools 5,11 (the registry and toxiproxy containers also live there, compose cpuset).
SERVER_CPUS="${SERVER_CPUS:-0,6}"
EXTRA_API_CPUS="${EXTRA_API_CPUS:-2,8}"
SINK_W_CPUS="${SINK_W_CPUS:-1}"
SINK_C_CPUS="${SINK_C_CPUS:-7}"
export K6_CPUS="${K6_CPUS:-4,10}"
TOOL_CPUS="${TOOL_CPUS:-5,11}"
DRY_RUN="${DRY_RUN:-0}"
RETENTION_MS="${RETENTION_MS:-86400000}"
K_BROKERS="${KAFKA_BROKERS:-localhost:9092,localhost:9094,localhost:9096}"
BOOTSTRAP_INT="kafka1:19092,kafka2:19092,kafka3:19092"        # for the CLI tools inside the containers
API_KEY="c11key"

# The APIs: the Stage 2 producer settings, Avro on (written out), idempotency off, registry through the proxy.
API_ENV="KAFKA_ACKS=-1 KAFKA_IDEMPOTENT=true KAFKA_COMPRESSION=none KAFKA_LINGER_MS=0 BATCH_MAX_MESSAGES=500 BATCH_MAX_WAIT_MS=5 BATCH_MAX_BYTES=900000 BATCH_MAX_IN_FLIGHT=1 KAFKA_KEY_MODE=event IDEM_ENABLED=false SERIALIZATION=avro SCHEMA_REGISTRY_URL=$PROXY_URL SCHEMA_REGISTRY_TIMEOUT_MS=$REGISTRY_TIMEOUT_MS SCHEMA_INIT_RETRY_MAX_MS=$INIT_RETRY_MAX_MS"
# The consumer-sinks: main consumer only (retry tiers off: a registry outage never reaches the classifier, the chunk is
# paused before parsing), DLQ on (so a wrong classification WOULD show), dedup on (both sinks write the same rows).
SINK_ENV="SINK_ROLE=main RETRY_TOPICS_ENABLED=false CONSUMER_FROM_BEGINNING=true CONSUMER_PARTITIONS_CONCURRENTLY=1 CONSUMER_MAX_BATCH_SIZE=500 SINK_MAX_ROWS=500 PG_POOL_MAX=4 LAG_POLL_MS=1000 LOG_ENABLED=true SINK_DEDUP=true SINK_DLQ_ENABLED=true SINK_ACCEPT_JSON=false DLQ_SIZE_POLL_MS=1000 SINK_PAUSE_MS=$SINK_PAUSE_MS SCHEMA_REGISTRY_URL=$PROXY_URL SCHEMA_REGISTRY_TIMEOUT_MS=$REGISTRY_TIMEOUT_MS"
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

for o in $OUTAGES; do grep -qwx -- "$o" <(tr ' ' '\n' <<<"down hang stop") || { echo "ERROR: unknown outage '$o' (known: down hang stop)" >&2; exit 1; }; done
[ "$COLD_AT_S" -lt "$OUTAGE_S" ] && [ "$DEPLOY_AT_S" -lt "$OUTAGE_S" ] && [ $(( NEWID_AT_S + NEWID_S )) -le "$OUTAGE_S" ] \
  || { echo "ERROR: COLD_AT_S, DEPLOY_AT_S and NEWID_AT_S + NEWID_S must fall inside OUTAGE_S" >&2; exit 1; }
DURATION_S=$(( WARM_S + OUTAGE_S + AFTER_S ))
# Outage order of repeat r: as listed in odd repeats, reversed in even ones (drift never hits the same one first).
ordered() { if [ $(( $1 % 2 )) = 0 ]; then tr ' ' '\n' <<<"$OUTAGES" | tac | paste -sd' ' -; else echo "$OUTAGES"; fi; }
INVOCATION="$(printf '%03x' $(( $(date +%s) & 0xfff )))"
PREFIX="c11-$INVOCATION"                   # every registry subject this run creates starts with it (cleanup by prefix)
onum() { case "$1" in down) echo 1;; hang) echo 2;; stop) echo 3;; esac; }
run_id() { printf 'c11%01x%01x%s' "$(onum "$1")" "$2" "$INVOCATION"; }   # 8 hex chars

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"      # loadtests/k6/stage-3/C11
STAGE_DIR="$(dirname "$HERE")"
RUNNER_DIR="$(dirname "$STAGE_DIR")"
ANALYZE="$RUNNER_DIR/analyze.py"
REPO="$(cd "$RUNNER_DIR/../.." && pwd)"
API_DIR="$REPO/services/ingest-api"
SINK_DIR="$REPO/services/consumer-sink"
CLI="$REPO/tools/schema-check/src/cli.ts"
HARNESS="$STAGE_DIR/C10/c10.mjs"          # C10's helper: register files under a subject, make a SCHEMAS_DIR, drop by prefix
TEXTFILE_DIR="${TEXTFILE_DIR:-$REPO/infra/compose/textfile}"
PROMFILE="$TEXTFILE_DIR/ep_c11.prom"
OUT="$HERE/results/$RESULTS_NAME"
CAP="$OUT/captures"; RUNS_TSV="$OUT/runs.tsv"; SUMMARY="$OUT/summary.tsv"; TRIALS_TSV="$OUT/trials.tsv"
STATE=""                                   # temp dir of flags shared with the background monitor (made after the plan)

die() { echo "ERROR: $*" >&2; exit 1; }

# ---- 3. Plan / dry run ---------------------------------------------------------
NTRIALS=$(( REPEATS * $(wc -w <<<"$OUTAGES") ))
TRIAL_S=$(( 25 + DURATION_S + 15 + 10 + GAP_S ))
STOPS=$(grep -ow stop <<<"$OUTAGES" | wc -l)   # stop trials also wait for the registry container to restart (~30 s)
echo "== C11: $REPEATS repeats x outages [$OUTAGES] = $NTRIALS trials; $RATE events/s for ${DURATION_S}s per trial (outage from +${WARM_S}s for ${OUTAGE_S}s) =="
echo "== expected total time: about $(( (NTRIALS * TRIAL_S + STOPS * REPEATS * 30 + 59) / 60 )) min; results in $OUT =="
if [ "$DRY_RUN" = 1 ]; then
  echo "  all services: SCHEMA_REGISTRY_URL=$PROXY_URL (toxiproxy 'registry' -> host:8081); run.sh itself uses $REGISTRY_URL"
  echo "  API A taskset -c $SERVER_CPUS :$API_PORT (writes v2) | API N + API C taskset -c $EXTRA_API_CPUS :$API_N_PORT (v1) :$API_C_PORT (v2, cold)"
  echo "  sink W taskset -c $SINK_W_CPUS :$SINK_W_PORT (warm) | sink C taskset -c $SINK_C_CPUS :$SINK_C_PORT (cold) | k6 $K6_CPUS | monitor + CLI $TOOL_CPUS"
  echo "  timeline (s after k6 start): outage on $WARM_S | deploy probe $(( WARM_S + DEPLOY_AT_S )) | cold sink + cold API $(( WARM_S + COLD_AT_S ))" \
       "| new-id events $(( WARM_S + NEWID_AT_S ))-$(( WARM_S + NEWID_AT_S + NEWID_S )) ($NEWID_RATE/s) | outage off $(( WARM_S + OUTAGE_S )) | k6 ends $DURATION_S"
  echo "  API env: $API_ENV"
  echo "  sink env: $SINK_ENV"
  echo "  textfile: $PROMFILE"
  for rep in $(seq 1 "$REPEATS"); do
    for o in $(ordered "$rep"); do
      echo "  repeat $rep  $(printf '%-5s' "$o") RUN_ID $(run_id "$o" "$rep")  topic c11-$(run_id "$o" "$rep")  events $(( RATE * DURATION_S )) + $(( NEWID_RATE * NEWID_S )) new-id + ~$(( OUTAGE_S - COLD_AT_S + AFTER_S )) probes"
    done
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
sleep_until() { local d; d=$(awk -v t="$1" -v n="$(now)" 'BEGIN{d=t-n; printf "%.2f", (d>0?d:0)}'); sleep "$d"; }
harness() { taskset -c "$TOOL_CPUS" env SCHEMA_REGISTRY_URL="$REGISTRY_URL" node "$HARNESS" "$@"; }
code_of() { curl -s -o /dev/null -w '%{http_code}' --max-time "${2:-1}" "$1" 2>/dev/null || true; }   # 000 = no answer

# One /metrics page into a file; then sums from that file (name exact, optional label filter).
mpage() { curl -fsS --max-time 1 "localhost:$1/metrics" >"$2" 2>/dev/null || : >"$2"; }
fsum() { awk -v n="$2" -v f="${3:-}" '$1 !~ /^#/ { split($1, a, "{"); if (a[1]==n && (f=="" || index($1, f)>0)) s+=$NF } END{printf "%d", s+0}' "$1"; }
msum() { local f="$STATE/m.$1.$$"; mpage "$1" "$f"; fsum "$f" "$2" "${3:-}"; rm -f "$f"; }
mlabels() {   # "value:count;..." of one label of a metric on a port
  curl -fsS --max-time 2 "localhost:$1/metrics" 2>/dev/null \
    | awk -v n="$2" -v l="$3" '$1 !~ /^#/ { split($1, a, "{"); if (a[1]!=n) next; v="?"; if (match($1, l "=\"[^\"]*\"")) v=substr($1, RSTART+length(l)+2, RLENGTH-length(l)-3); if ($NF+0 > 0) out = out (out==""?"":";") v ":" ($NF+0) } END{print (out==""?"-":out)}'
}

# --- the registry, toxiproxy and the outage ------------------------------------------
toxi_proxy_json() { curl -fsS --max-time 3 "$TOXI_URL/proxies/registry"; }
toxi_enable() { curl -fsS --max-time 3 -X POST "$TOXI_URL/proxies/registry" -H 'Content-Type: application/json' -d "{\"enabled\":$1}" >/dev/null; }
toxic_add() {   # everything the clients send is swallowed; with timeout 0 the connection is never closed
  curl -fsS --max-time 3 -X POST "$TOXI_URL/proxies/registry/toxics" -H 'Content-Type: application/json' \
    -d "{\"name\":\"$TOXIC\",\"type\":\"timeout\",\"stream\":\"upstream\",\"toxicity\":1.0,\"attributes\":{\"timeout\":0}}" >/dev/null
}
toxic_del() { curl -fsS --max-time 3 -X DELETE "$TOXI_URL/proxies/registry/toxics/$TOXIC" >/dev/null 2>&1 || true; }
registry_running() { [ "$(docker inspect -f '{{.State.Running}}' "$REGISTRY_CONTAINER" 2>/dev/null)" = true ]; }
wait_url() {   # wait_url <url> <limit s>: prints seconds until it answers, or NA
  local t0 i; t0=$(now)
  for i in $(seq 1 $(( $2 * 4 ))); do curl -fsS --max-time 1 "$1" >/dev/null 2>&1 && { since "$t0"; return 0; }; sleep 0.25; done
  echo NA; return 1
}
outage_on() {
  case "$1" in
    down) toxi_enable false ;;
    hang) toxic_add ;;
    stop) docker stop -t 10 "$REGISTRY_CONTAINER" >/dev/null ;;
  esac
  echo 1 >"$STATE/outage"
}
outage_off() {   # prints: seconds until the registry answers on :8081 directly, and through the proxy
  local direct=0 proxied
  case "$1" in
    down) toxi_enable true ;;
    hang) toxic_del ;;
    stop) docker start "$REGISTRY_CONTAINER" >/dev/null; direct=$(wait_url "$REGISTRY_URL/subjects" "$REGISTRY_START_TIMEOUT_S") || true ;;
  esac
  echo 0 >"$STATE/outage"
  proxied=$(wait_url "$PROXY_URL/subjects" 30) || true
  printf '%s\t%s' "$direct" "$proxied"
}
registry_restore() {   # whatever state we stopped in: container running, proxy enabled, no toxic
  registry_running || docker start "$REGISTRY_CONTAINER" >/dev/null 2>&1 || true
  toxi_enable true 2>/dev/null || true
  toxic_del
  echo 0 >"$STATE/outage" 2>/dev/null || true
}

preflight() {
  for c in taskset curl node python3 awk jq timeout k6 docker ss; do command -v "$c" >/dev/null || die "'$c' not found in PATH"; done
  [ -f "$REPO/packages/schema/dist/index.js" ] || die "packages/schema/dist missing: pnpm --filter @eventpulse/schema build"
  [ -f "$CLI" ] || die "$CLI missing"
  [ -f "$HARNESS" ] || die "$HARNESS missing (C10's helper is reused)"
  [ -x "$RUNNER_DIR/runner.sh" ] || die "$RUNNER_DIR/runner.sh missing or not executable"
  [ -f "$ANALYZE" ] || die "$ANALYZE missing"
  curl -fsS --max-time 3 "$REGISTRY_URL/subjects" >/dev/null \
    || die "schema registry not reachable at $REGISTRY_URL (start the stack: docker compose -f infra/compose/docker-compose.yml -f infra/compose/docker-compose.kafka.yml up -d)"
  registry_running || die "container $REGISTRY_CONTAINER is not running (REGISTRY_CONTAINER=?)"
  toxi_proxy_json >/dev/null || die "toxiproxy proxy 'registry' missing at $TOXI_URL: run 'make toxiproxy'"
  [ "$(toxi_proxy_json | jq -r .upstream)" = "host.docker.internal:8081" ] || die "toxiproxy proxy registry does not point at host.docker.internal:8081"
  registry_restore
  [ "$(toxi_proxy_json | jq '.toxics | length')" = 0 ] || die "toxiproxy proxy registry still has toxics: $(toxi_proxy_json | jq -c '.toxics')"
  curl -fsS --max-time 3 "$PROXY_URL/subjects" >/dev/null || die "the registry does not answer through the proxy at $PROXY_URL"
  curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null || die "Prometheus not ready at $PROM_URL"
  [ -d "$TEXTFILE_DIR" ] || die "textfile dir $TEXTFILE_DIR missing (node_exporter's textfile collector reads it)"
  local c n=0
  for c in $(docker ps -a --format '{{.Names}}' | grep -E '^ep-kafka[0-9]+$'); do
    [ "$(docker inspect -f '{{.State.Health.Status}}' "$c")" = healthy ] || die "$c is not healthy"; n=$(( n + 1 ))
  done
  [ "$n" = 3 ] || die "expected 3 broker containers, found $n"
  kt --list >/dev/null || die "kafka-topics.sh inside a broker failed"
  pgq "select 1" >/dev/null || die "cannot run psql in container $PG_CONTAINER"
  pgq "select 1 from information_schema.tables where table_name='dlq_meta'" | grep -q 1 || die "dlq_meta missing: run the migrations"
  local p
  for p in "$API_PORT" "$SINK_W_PORT" "$SINK_C_PORT" "$API_N_PORT" "$API_C_PORT"; do
    ss -ltn "sport = :$p" | grep -q LISTEN && die "something already listens on :$p (an old ingest-api or consumer-sink?). Stop it first"
  done
  local d
  for d in "$API_DIR" "$SINK_DIR"; do
    [ -f "$d/dist/main.js" ] || die "$d/dist/main.js missing: build it (pnpm --filter @eventpulse/$(basename "$d") build)"
    [ -f "$d/.env" ] || die "$d/.env missing"
  done
  grep -rq "ep_schema_writer_ids_cached" "$SINK_DIR/dist" 2>/dev/null \
    || die "consumer-sink dist has no ep_schema_writer_ids_cached (added by C11): rebuild (pnpm --filter @eventpulse/consumer-sink build)"
  grep -rq "ep_schema_writer_ready" "$API_DIR/dist" 2>/dev/null \
    || die "ingest-api dist has no ep_schema_writer_ready (added by C11): rebuild (pnpm --filter @eventpulse/ingest-api build)"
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

# --- the processes of one trial ---------------------------------------------------------------
API_A_PID=""; API_N_PID=""; API_C_PID=""; SINK_W_PID=""; SINK_C_PID=""; LAST_PID=""
start_api() {   # start_api <name> <port> <cpus> <SCHEMAS_DIR> <wait 0|1>; sets LAST_PID
  local name="$1" port="$2" cpus="$3" dir="$4" pid _
  # shellcheck disable=SC2086
  ( cd "$API_DIR" && exec env KAFKA_BROKERS="$K_BROKERS" KAFKA_TOPIC="$T" API_KEYS="$API_KEY:$TENANT" PORT="$port" KAFKA_CLIENT_ID="c11-api-$name" $API_ENV \
      SCHEMAS_DIR="$dir" SCHEMA_SUBJECT="$SUBJ" taskset -c "$cpus" node --env-file=.env dist/main.js ) >>"$CAP/$testid.api-$name.out" 2>&1 &
  pid=$!; LAST_PID=$pid
  [ "$5" = 1 ] || return 0
  # /readyz waits for the writer schema id (S3-F7): only a warm API passes this.
  for _ in $(seq 1 300); do [ "$(code_of "http://localhost:$port/readyz")" = 200 ] && return 0; alive "$pid" || break; sleep 0.1; done
  return 1
}
start_sink() {   # start_sink <name> <port> <cpus> <SCHEMAS_DIR> <wait 0|1>; sets LAST_PID
  local name="$1" port="$2" cpus="$3" dir="$4" pid i
  # shellcheck disable=SC2086
  ( cd "$SINK_DIR" && exec env KAFKA_BROKERS="$K_BROKERS" CONSUMER_TOPIC="$T" CONSUMER_GROUP_ID="$GROUP-$name" SINK_DLQ_TOPIC="$T-dlq-$name" \
      METRICS_PORT="$port" KAFKA_CLIENT_ID="c11-sink-$name" SCHEMAS_DIR="$dir" SCHEMA_SUBJECT="$SUBJ" $SINK_ENV \
      taskset -c "$cpus" node --env-file=.env dist/main.js ) >>"$CAP/$testid.sink-$name.out" 2>&1 &
  pid=$!; LAST_PID=$pid
  [ "$5" = 1 ] || return 0
  # Ready = the consumer has its partitions (ep_consumer_rebalances_total >= 1).
  for i in $(seq 1 600); do
    [ "$(msum "$port" ep_consumer_rebalances_total)" -ge 1 ] && return 0
    alive "$pid" || return 1; sleep 0.1
  done
  return 1
}
stop_pid() { local p="${1:-}" _; [ -n "$p" ] || return 0; kill -TERM "$p" 2>/dev/null || true; for _ in $(seq 1 100); do alive "$p" || break; sleep 0.1; done; kill -KILL "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; }
stop_procs() {
  stop_pid "$SINK_W_PID"; stop_pid "$SINK_C_PID"; stop_pid "$API_A_PID"; stop_pid "$API_N_PID"; stop_pid "$API_C_PID"
  SINK_W_PID=""; SINK_C_PID=""; API_A_PID=""; API_N_PID=""; API_C_PID=""
}

# --- the 1 s monitor: timeline + textfile for Grafana -----------------------------------------
# Columns: t (s since k6 start), outage (0/1), proxy (registry answers through the proxy 1/0), then per sink (w, c):
# lag, inserted, duplicates, registry chunk failures, writer ids cached, readyz code; API A readyz and writer_ready;
# API C readyz and the status of the one probe POST of this second (- before it starts).
TL_HEADER="t	outage	proxy	w_lag	w_inserted	w_dup	w_reg_fail	w_cached	w_ready	c_lag	c_inserted	c_dup	c_reg_fail	c_cached	c_ready	a_ready	a_writer_ready	capi_ready	capi_post"
write_promfile() {   # write_promfile <outage 0/1> <reachable 0/1>
  {
    echo "# HELP ep_c11_registry_outage 1 while C11 keeps the schema registry away from the services (by outage kind)."
    echo "# TYPE ep_c11_registry_outage gauge"
    echo "ep_c11_registry_outage{outage=\"$OUT_KIND_TAG\"} $1"
    echo "# HELP ep_c11_registry_reachable 1 when the registry answered GET /subjects through the toxiproxy port in the last second."
    echo "# TYPE ep_c11_registry_reachable gauge"
    echo "ep_c11_registry_reachable $2"
  } >"$PROMFILE.tmp" && mv "$PROMFILE.tmp" "$PROMFILE"
}
monitor() {   # runs in the background for one trial; t0 = k6 start (epoch, fractional)
  local t0="$1" k=0 t o px w c probe body
  trap 'exit 0' TERM INT
  while :; do
    t=$(since "$t0")
    o=$(cat "$STATE/outage" 2>/dev/null || echo 0)
    px=0; [ "$(code_of "$PROXY_URL/subjects" 0.5)" = 200 ] && px=1
    write_promfile "$o" "$px" 2>/dev/null || true
    w="$STATE/m.w"; c="$STATE/m.c"; mpage "$SINK_W_PORT" "$w"; mpage "$SINK_C_PORT" "$c"
    probe="-"
    if [ -f "$STATE/cold_started" ]; then
      body=$(printf '{"event_id":"%s-0000-4000-8002-%012x","type":"c11.probe","occurred_at":"%s","schema_version":1,"payload":{"n":%d}}' "$RID" "$k" "$(date -u +%Y-%m-%dT%H:%M:%S.000Z)" "$k")
      probe=$(curl -s -o /dev/null -w '%{http_code}' --max-time 1 -X POST "http://localhost:$API_C_PORT/v1/events" \
                -H 'content-type: application/json' -H "authorization: Bearer $API_KEY" --data "$body" 2>/dev/null || true)
      echo "$k	$probe" >>"$STATE/probes"; k=$(( k + 1 ))
    fi
    printf '%s\t%s\t%s\t' "$t" "$o" "$px"
    printf '%s\t' "$(fsum "$w" ep_consumer_lag)" "$(fsum "$w" ep_sink_rows_inserted_total)" "$(fsum "$w" ep_sink_duplicates_total)" \
      "$(fsum "$w" ep_consumer_chunk_failures_total 'reason="registry_unavailable"')" "$(fsum "$w" ep_schema_writer_ids_cached)" "$(code_of "localhost:$SINK_W_PORT/readyz")"
    printf '%s\t' "$(fsum "$c" ep_consumer_lag)" "$(fsum "$c" ep_sink_rows_inserted_total)" "$(fsum "$c" ep_sink_duplicates_total)" \
      "$(fsum "$c" ep_consumer_chunk_failures_total 'reason="registry_unavailable"')" "$(fsum "$c" ep_schema_writer_ids_cached)" "$(code_of "localhost:$SINK_C_PORT/readyz")"
    printf '%s\t%s\t%s\t%s\n' "$(code_of "$BASE_URL/readyz")" "$(msum "$API_PORT" ep_schema_writer_ready)" "$(code_of "localhost:$API_C_PORT/readyz")" "$probe"
    sleep 1
  done
}
MON_PID=""
stop_monitor() { [ -n "$MON_PID" ] && { kill "$MON_PID" 2>/dev/null || true; wait "$MON_PID" 2>/dev/null || true; }; MON_PID=""; }

K6_PID=""
CUR_TENANT=""; CUR_TOPIC=""
drop_trial_data() {
  if [ -n "$CUR_TOPIC" ]; then
    local t; for t in "$CUR_TOPIC" "$CUR_TOPIC-dlq-w" "$CUR_TOPIC-dlq-c"; do kt --delete --topic "$t" >/dev/null 2>&1 || true; done
  fi
  if [ "$KEEP_DATA" != 1 ]; then
    [ -n "$CUR_TOPIC" ] && pgq "delete from dlq_meta where dlq_topic in ('$CUR_TOPIC-dlq-w', '$CUR_TOPIC-dlq-c')" >/dev/null 2>&1 || true
    [ -n "$CUR_TENANT" ] && pgq "delete from events where tenant_id = '$CUR_TENANT'" >/dev/null 2>&1 || true
  fi
  CUR_TENANT=""; CUR_TOPIC=""
}
cleanup() {
  [ -n "$K6_PID" ] && kill "$K6_PID" 2>/dev/null
  pkill -f "k6 run.*stage-3/C11/script.js" 2>/dev/null || true   # runner.sh's k6 child, if the subshell was killed first
  stop_monitor
  rm -f "$PROMFILE" "$PROMFILE.tmp"
  stop_procs
  [ "$DRY_RUN" = 1 ] || registry_restore
  drop_trial_data
  # Every registry subject of this run is hard-deleted (the registry must be answering again for that).
  if [ "$DRY_RUN" != 1 ]; then
    wait_url "$REGISTRY_URL/subjects" 60 >/dev/null 2>&1 || true
    harness drop --prefix "$PREFIX" >/dev/null 2>&1 || true
  fi
  [ -n "$STATE" ] && rm -rf "$STATE"
}
trap cleanup EXIT

record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }

drain() {   # wait until both sink groups have nothing left to read; prints seconds or NA
  local t0 i a b
  t0=$(now)
  for i in $(seq 1 $(( DRAIN_TIMEOUT_S / 2 ))); do
    a=$(group_backlog "$GROUP-w" "$T"); b=$(group_backlog "$GROUP-c" "$T")
    if [ "$a" = 0 ] && [ "$b" = 0 ]; then since "$t0"; return 0; fi
    sleep 2
  done
  echo NA; return 1
}

deploy_probe() {   # deploy_probe <tag>: the deploy step (schema-check register) through the proxy; prints "exit<TAB>seconds"
  local t0 code=0
  t0=$(now)
  ( cd "$REPO" && taskset -c "$TOOL_CPUS" env SCHEMAS_DIR="$SD/deploy" SCHEMA_REGISTRY_URL="$PROXY_URL" timeout 60 node "$CLI" register ) \
    >"$CAP/$testid.deploy-$1.out" 2>&1 || code=$?
  printf '%s\t%s' "$code" "$(since "$t0")"
}

subject_ids() {   # "v1=<id>;v2=<id>" of the trial subject, asked directly (not through the proxy)
  local v out=""
  for v in 1 2; do out="$out${out:+;}v$v=$(curl -fsS --max-time 3 "$REGISTRY_URL/subjects/$SUBJ/versions/$v" 2>/dev/null | jq -r '.id // "NA"' 2>/dev/null || echo NA)"; done
  echo "$out"
}

# Timeline analysis (awk over captures/<testid>.timeline.tsv). Columns as in TL_HEADER.
tl_max() { awk -F'\t' -v c="$2" 'NR>1 && $c ~ /^[0-9]+$/ && $c+0 > m {m=$c+0} END{print m+0}' "$1"; }
# First t >= from where column c satisfies (c <= lim) and the sink has answered; minus from. NA if never.
tl_first_le() { awk -F'\t' -v c="$2" -v lim="$3" -v from="$4" 'NR>1 && $1+0 >= from && $c ~ /^[0-9]+$/ && $c+0 <= lim { printf "%.1f", $1-from; f=1; exit } END{ if (!f) print "NA" }' "$1"; }
tl_first_eq() { awk -F'\t' -v c="$2" -v v="$3" -v from="$4" 'NR>1 && $1+0 >= from && $c == v { printf "%.1f", $1-from; f=1; exit } END{ if (!f) print "NA" }' "$1"; }
tl_count() { awk -F'\t' -v c="$2" -v v="$3" -v a="$4" -v b="$5" 'NR>1 && $1+0 >= a && $1+0 < b && $c == v {n++} END{print n+0}' "$1"; }

# ---- 5. One trial -----------------------------------------------------------------
trial() {   # trial <outage> <repeat>
  local kind="$1" rep="$2" st=ok t0 t1 drain_s tl ids_before ids_after
  local dep_out dep_after back on_epoch off_epoch cold_rel off_rel
  RID=$(run_id "$kind" "$rep"); testid="c11-$kind-r$rep"; OUT_KIND_TAG="$kind"
  T="c11-$RID"; GROUP="c11-$RID"; TENANT="c11-$RID"; SUBJ="$PREFIX-live-$RID"; CUR_TENANT="$TENANT"; CUR_TOPIC="$T"
  SD="$CAP/schemas-$testid"
  echo; echo "== repeat $rep  outage $kind  ($testid, RUN_ID $RID, topic $T, subject $SUBJ) =="
  registry_restore
  wait_url "$REGISTRY_URL/subjects" "$REGISTRY_START_TIMEOUT_S" >/dev/null || die "registry not answering at $REGISTRY_URL before $testid"
  local t; for t in "$T" "$T-dlq-w" "$T-dlq-c"; do recreate_topic "$t"; done
  harness register --subject "$SUBJ" --level FULL_TRANSITIVE --files "events/v1.avsc events/v2.avsc" >"$CAP/$testid.ids" \
    || die "could not register v1/v2 under $SUBJ: $(cat "$CAP/$testid.ids")"
  ids_before=$(subject_ids)
  harness live-dir --out "$SD/v2" --subject "$SUBJ" --files "events/v1.avsc events/v2.avsc"   # API A, API C, both sinks
  harness live-dir --out "$SD/v1" --subject "$SUBJ" --files "events/v1.avsc"                  # API N
  harness live-dir --out "$SD/deploy" --subject "$SUBJ-deploy" --files "events/v1.avsc events/v2.avsc"   # the deploy probe
  rm -f "$STATE/cold_started" "$STATE/probes"; echo 0 >"$STATE/outage"

  start_api a "$API_PORT" "$SERVER_CPUS" "$SD/v2" 1 && API_A_PID=$LAST_PID || { API_A_PID=$LAST_PID; die "API A not ready (see $CAP/$testid.api-a.out)"; }
  start_api n "$API_N_PORT" "$EXTRA_API_CPUS" "$SD/v1" 1 && API_N_PID=$LAST_PID || { API_N_PID=$LAST_PID; die "API N not ready (see $CAP/$testid.api-n.out)"; }
  start_sink w "$SINK_W_PORT" "$SINK_W_CPUS" "$SD/v2" 1 && SINK_W_PID=$LAST_PID || { SINK_W_PID=$LAST_PID; die "sink W not ready (see $CAP/$testid.sink-w.out)"; }
  echo "  warm: API A :$API_PORT (v2), API N :$API_N_PORT (v1), sink W :$SINK_W_PORT (reader v2); ids $ids_before"

  t0=$(now)
  ( cd "$RUNNER_DIR" && env RESULTS_ROOT="$HERE/results" RESULTS_NAME="$RESULTS_NAME" LABEL="$testid" SCRIPT="stage-3/C11/script.js" \
      RUN_ID="$RID" OUTAGE="$kind" RATE="$RATE" DURATION="${DURATION_S}s" API_KEY="$API_KEY" PHASE=measured \
      NEWID_URL="http://localhost:$API_N_PORT" NEWID_RATE="$NEWID_RATE" NEWID_START_S="$(( WARM_S + NEWID_AT_S ))" NEWID_S="$NEWID_S" \
      BASE_URL="$BASE_URL" ROUTE="/healthz" ./runner.sh ) >>"$CAP/$testid.k6.out" 2>&1 &
  K6_PID=$!
  tl="$CAP/$testid.timeline.tsv"; echo "$TL_HEADER" >"$tl"
  ( taskset -cp "$TOOL_CPUS" $BASHPID >/dev/null 2>&1 || true; monitor "$t0" ) >>"$tl" 2>/dev/null &
  MON_PID=$!

  # --- the outage ---
  sleep_until "$(awk -v a="$t0" -v b="$WARM_S" 'BEGIN{printf "%.3f", a+b}')"
  local w_cached_on; w_cached_on=$(msum "$SINK_W_PORT" ep_schema_writer_ids_cached)
  on_epoch=$(now); outage_on "$kind"
  echo "  +$(since "$t0")s outage on ($kind); sink W had $w_cached_on writer id(s) cached"
  sleep_until "$(awk -v a="$on_epoch" -v b="$DEPLOY_AT_S" 'BEGIN{printf "%.3f", a+b}')"
  dep_out=$(deploy_probe outage)
  echo "  +$(since "$t0")s deploy (schema-check register) during the outage: exit $(cut -f1 <<<"$dep_out") after $(cut -f2 <<<"$dep_out")s"
  sleep_until "$(awk -v a="$on_epoch" -v b="$COLD_AT_S" 'BEGIN{printf "%.3f", a+b}')"
  cold_rel=$(since "$t0")
  start_sink c "$SINK_C_PORT" "$SINK_C_CPUS" "$SD/v2" 0; SINK_C_PID=$LAST_PID
  start_api c "$API_C_PORT" "$EXTRA_API_CPUS" "$SD/v2" 0; API_C_PID=$LAST_PID
  touch "$STATE/cold_started"
  echo "  +${cold_rel}s cold sink C :$SINK_C_PORT and cold API C :$API_C_PORT started (one probe POST per second from now on)"
  sleep_until "$(awk -v a="$on_epoch" -v b="$OUTAGE_S" 'BEGIN{printf "%.3f", a+b}')"
  off_rel=$(since "$t0"); off_epoch=$(now)
  back=$(outage_off "$kind")
  echo "  +${off_rel}s outage off; registry answers directly after $(cut -f1 <<<"$back")s, through the proxy after $(cut -f2 <<<"$back")s"
  dep_after=$(deploy_probe after)
  echo "  +$(since "$t0")s deploy after the outage: exit $(cut -f1 <<<"$dep_after") after $(cut -f2 <<<"$dep_after")s"
  record "$testid-outage" "outage/$kind" "${on_epoch%.*}" "${off_epoch%.*}" ok

  wait "$K6_PID" || { st=K6_FAILED; echo "!! k6 failed - see $CAP/$testid.k6.out"; }
  K6_PID=""
  drain_s=$(drain) || { st=DRAIN_TIMEOUT; echo "!! not drained in ${DRAIN_TIMEOUT_S}s"; }
  sleep 2; stop_monitor; rm -f "$PROMFILE"
  t1=$(now)
  record "$testid" "trial/$kind" "${t0%.*}" "${t1%.*}" "$st"
  ids_after=$(subject_ids)

  # --- what happened ---
  local wf="$STATE/fin.w" cf="$STATE/fin.c" af="$STATE/fin.a"
  mpage "$SINK_W_PORT" "$wf"; mpage "$SINK_C_PORT" "$cf"; mpage "$API_PORT" "$af"
  cp "$wf" "$CAP/$testid.sink-w.metrics.txt"; cp "$cf" "$CAP/$testid.sink-c.metrics.txt"; cp "$af" "$CAP/$testid.api-a.metrics.txt"
  curl -fsS --max-time 2 "localhost:$API_N_PORT/metrics" >"$CAP/$testid.api-n.metrics.txt" 2>/dev/null || true
  curl -fsS --max-time 2 "localhost:$API_C_PORT/metrics" >"$CAP/$testid.api-c.metrics.txt" 2>/dev/null || true
  sink_cols() {   # inserted dup reg_chunk_fail registry_get_errors registry_get_ok dlq rebalances decoded_by_writer
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s' "$(fsum "$1" ep_sink_rows_inserted_total)" "$(fsum "$1" ep_sink_duplicates_total)" \
      "$(fsum "$1" ep_consumer_chunk_failures_total 'reason="registry_unavailable"')" \
      "$(fsum "$1" ep_schema_registry_requests_total 'result="error"')" "$(fsum "$1" ep_schema_registry_requests_total 'result="ok"')" \
      "$(fsum "$1" ep_dlq_published_total)" "$(fsum "$1" ep_consumer_rebalances_total)" \
      "$(awk '$1 ~ /^ep_schema_records_decoded_total\{/ && $NF+0>0 { match($1, /writer_id="[^"]*"/); o = o (o==""?"":";") substr($1, RSTART+11, RLENGTH-12) ":" $NF+0 } END{print (o==""?"-":o)}' "$1")"
  }
  local w c rows j sent ok drops a503 n_retry probes p202 p503 pother
  w=$(sink_cols "$wf"); c=$(sink_cols "$cf")
  local capi_lookup_err; capi_lookup_err=$(fsum "$CAP/$testid.api-c.metrics.txt" ep_schema_registry_requests_total 'op="lookup",result="error"')
  local a_reg; a_reg=$(fsum "$af" ep_schema_registry_requests_total)
  rows=$(pgq "select count(*) || E'\t' || (count(*) - count(distinct event_id)) || E'\t' || count(*) filter (where event_id not like '%-4000-8002-%') from events where tenant_id = '$TENANT'" 2>/dev/null || echo $'NA\tNA\tNA')
  local dlqw dlqc; dlqw=$(end_offsets "$T-dlq-w"); dlqc=$(end_offsets "$T-dlq-c")
  pgq "select dlq_topic, error_class, error_code, count(*) from dlq_meta where dlq_topic in ('$T-dlq-w', '$T-dlq-c') group by 1, 2, 3" >"$CAP/$testid.dlq_meta.txt" 2>/dev/null || true
  j=$(find "$OUT" -name "${testid}_*-lap.json" 2>/dev/null | sort | tail -1)
  kv() { [ -n "$j" ] && jq -r "(.metrics[\"$1\"].$2 // .metrics[\"$1\"].values.$2 // 0)" "$j" 2>/dev/null || echo NA; }
  sent=$(kv c11_sent count); ok=$(kv resp_202 count); a503=$(kv resp_503 count); drops=$(kv dropped_iterations count); n_retry=$(kv c11_attempts count)
  probes=$(wc -l <"$STATE/probes" 2>/dev/null || echo 0)
  p202=$(awk -F'\t' '$2==202' "$STATE/probes" 2>/dev/null | wc -l); p503=$(awk -F'\t' '$2==503' "$STATE/probes" 2>/dev/null | wc -l); pother=$(( probes - p202 - p503 ))
  cp "$STATE/probes" "$CAP/$testid.probes.tsv" 2>/dev/null || true
  # From the timeline: peak lags; seconds after the outage ended until each sink is back under one second of input
  # (lag <= RATE); cold API: readyz answers during the outage, and seconds after the outage until readyz = 200;
  # cold sink: seconds from its start until readyz = 200 (joined the group: ready although it can decode nothing).
  local w_peak c_peak w_catch c_catch capi_ready_out capi_ready_after csink_ready w_stall
  w_peak=$(tl_max "$tl" 4); c_peak=$(tl_max "$tl" 10)
  w_catch=$(tl_first_le "$tl" 4 "$RATE" "$off_rel"); c_catch=$(tl_first_le "$tl" 10 "$RATE" "$off_rel")
  capi_ready_out=$(tl_count "$tl" 18 200 "$cold_rel" "$off_rel")
  capi_ready_after=$(tl_first_eq "$tl" 18 200 "$off_rel"); csink_ready=$(tl_first_eq "$tl" 15 200 "$cold_rel")
  # The warm sink stalls when its lag first exceeds 2 s of input inside the outage (the new-id records): t - outage start.
  w_stall=$(awk -F'\t' -v lim="$(( 2 * RATE ))" -v a="$WARM_S" -v b="$off_rel" 'NR>1 && $1+0>=a && $1+0<b && $4+0>lim {printf "%.1f", $1-a; f=1; exit} END{if(!f) print "NA"}' "$tl")

  echo "  API A: accepted $ok of $sent (k6, main + newid), 503 $a503, retried attempts $n_retry, dropped $drops; registry calls after start: $a_reg in total"
  echo "  cold API C: readyz 200 during the outage $capi_ready_out times; ready ${capi_ready_after}s after; probes $probes (202 $p202, 503 $p503, other $pother); failed lookups $capi_lookup_err"
  echo "  sink W (ins dup regfail reg_err reg_ok dlq rebal decoded): $(tr '\t' ' ' <<<"$w")| peak lag $w_peak, stalled at +${w_stall}s of the outage, caught up ${w_catch}s after"
  echo "  sink C (same):                                            $(tr '\t' ' ' <<<"$c")| peak lag $c_peak, readyz 200 after ${csink_ready}s, caught up ${c_catch}s after"
  echo "  postgres rows (all, stored twice, from k6): $(tr '\t' ' ' <<<"$rows") | dlq w $dlqw, dlq c $dlqc | ids before $ids_before after $ids_after | drained in ${drain_s}s"

  printf '%s\t' "$testid" "$kind" "$rep" "${t0%.*}" "${t1%.*}" "$st" "${on_epoch%.*}" "${off_epoch%.*}" "$back" \
    "$sent" "$ok" "$a503" "$n_retry" "$drops" "$a_reg" "$dep_out" "$dep_after" \
    "$probes" "$p202" "$p503" "$pother" "$capi_ready_out" "$capi_ready_after" "$capi_lookup_err" \
    "$w_cached_on" "$w" "$w_peak" "$w_stall" "$w_catch" "$c" "$c_peak" "$csink_ready" "$c_catch" \
    "$rows" "$dlqw" "$dlqc" "$ids_before" "$ids_after" >>"$TRIALS_TSV"
  echo "$drain_s" >>"$TRIALS_TSV"

  # One summary row per trial (shared analyzer). --rows = rows from k6's events (the probe events are not k6's).
  if [ -n "$j" ]; then
    python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase measured --rate "$RATE" --var "outage=$kind" \
      --extra "repeat=$rep" --extra "w_peak_lag=$w_peak" --extra "c_peak_lag=$c_peak" --extra "w_catchup_s=$w_catch" \
      --extra "c_catchup_s=$c_catch" --extra "capi_ready_s=$capi_ready_after" --extra "dlq=$(( dlqw + dlqc ))" \
      --rows "$(cut -f3 <<<"$rows" | sed 's/NA/0/')" --ok-code 202 --fail-code 503 --out "$SUMMARY" || echo "WARN: analyze.py failed for $testid" >&2
  fi

  stop_procs
  drop_trial_data
  harness drop --prefix "$SUBJ" >/dev/null 2>&1 || true
  sleep "$GAP_S"
}

# ---- 6. Main ------------------------------------------------------------------
STATE="$(mktemp -d "${TMPDIR:-/tmp}/c11.XXXXXX")"
preflight
mkdir -p "$CAP"
{
  echo "experiment: C11   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo n/a) $(git -C "$REPO" status --porcelain 2>/dev/null | wc -l) dirty files"
  echo "kernel: $(uname -r)   node: $(node -v 2>/dev/null)   k6: $(k6 version 2>/dev/null | head -1)"
  echo "registry: $REGISTRY_URL  version: $(curl -fsS --max-time 3 "$REGISTRY_URL/v1/metadata/version" 2>/dev/null || echo n/a)  container: $REGISTRY_CONTAINER ($(docker inspect -f '{{.Config.Image}}' "$REGISTRY_CONTAINER" 2>/dev/null || echo n/a))"
  echo "toxiproxy: $TOXI_URL  version: $(curl -fsS --max-time 3 "$TOXI_URL/version" 2>/dev/null || echo n/a)  proxy: $(toxi_proxy_json 2>/dev/null | jq -c '{listen, upstream, enabled}' 2>/dev/null || echo n/a)"
  echo "settings: OUTAGES=$OUTAGES REPEATS=$REPEATS RATE=$RATE WARM_S=$WARM_S OUTAGE_S=$OUTAGE_S AFTER_S=$AFTER_S DEPLOY_AT_S=$DEPLOY_AT_S COLD_AT_S=$COLD_AT_S"
  echo "          NEWID_AT_S=$NEWID_AT_S NEWID_S=$NEWID_S NEWID_RATE=$NEWID_RATE PARTITIONS=$PARTITIONS SINK_PAUSE_MS=$SINK_PAUSE_MS REGISTRY_TIMEOUT_MS=$REGISTRY_TIMEOUT_MS INIT_RETRY_MAX_MS=$INIT_RETRY_MAX_MS"
  echo "pinning: API A $SERVER_CPUS | API N + API C $EXTRA_API_CPUS | sink W $SINK_W_CPUS | sink C $SINK_C_CPUS | k6 $K6_CPUS | monitor + CLI $TOOL_CPUS (containers not moved)"
  echo "api env: $API_ENV"
  echo "sink env: $SINK_ENV"
  echo "invocation: $INVOCATION (subjects start with $PREFIX; RUN_ID = c11 + outage + repeat + this)"
} >"$OUT/env.txt"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
[ -f "$TRIALS_TSV" ] || printf '%s\n' "testid	outage	repeat	start_epoch	end_epoch	status	outage_on_epoch	outage_off_epoch	registry_back_direct_s	registry_back_proxy_s	sent	accepted	resp_503	retried_attempts	dropped	api_a_registry_calls	deploy_outage_exit	deploy_outage_s	deploy_after_exit	deploy_after_s	probes	probe_202	probe_503	probe_other	capi_ready_during_outage	capi_ready_after_s	capi_failed_lookups	w_cached_at_outage	w_inserted	w_dup	w_reg_chunk_fail	w_registry_err	w_registry_ok	w_dlq	w_rebalances	w_decoded_by_writer	w_peak_lag	w_stall_at_s	w_catchup_s	c_inserted	c_dup	c_reg_chunk_fail	c_registry_err	c_registry_ok	c_dlq	c_rebalances	c_decoded_by_writer	c_peak_lag	c_ready_after_start_s	c_catchup_s	rows	stored_twice	rows_from_k6	kafka_dlq_w	kafka_dlq_c	ids_before	ids_after	drain_s" >"$TRIALS_TSV"

for rep in $(seq 1 "$REPEATS"); do
  for o in $(ordered "$rep"); do trial "$o" "$rep"; done
done

echo
if [ "$(wc -l <"$TRIALS_TSV")" -gt 1 ]; then
  echo "== trials ($TRIALS_TSV) =="
  cut -f2,3,6,11,12,17,19,22,26,31,34,37,38,39,45,48,49,50,51,52,54,55,56,57 "$TRIALS_TSV" | column -t -s $'\t' 2>/dev/null || cat "$TRIALS_TSV"
  echo; echo "== k6 passes ($SUMMARY) =="; python3 "$ANALYZE" table "$SUMMARY" 2>/dev/null || echo "(no summary rows)"
fi
echo; echo "Done. Zoom Grafana to the trials and outages with the epochs in $RUNS_TSV."
