#!/usr/bin/env bash
# S10 Hot partition in Kafka. Three parts (PARTS):
#   hot         one tenant at 80 % of TOTAL_RPS through two ingest-api processes into events.raw, the dev processor
#               consuming; the hot tenant salted with K = 0 (off), 1, 4, 8, 16 buckets (admin PUT .../salting). Per run:
#               per-partition produce rate and skew, processor lag per partition, watermark lag, k6 p99 / errors of the
#               hot and the normal tenants.
#   golden      the step 7b suites, run as they are with their reports redirected: golden-salted (hot tenant at 80 %,
#               K = 0/1/4/8/16: Path B vs the reference, rule transitions, partials per window = the merge cost, state
#               size) and ordering-salted (K = 1/4/8/16: partitions used, cross-bucket order violations).
#   partitions  partitions.mjs: a live keyed topic grows from 4 to 8 partitions mid-stream: keys that move, when the
#               producer and the consumer notice, per-key ordering violations, lost / duplicated messages.
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh
#         PARTS=hot KS="0 8" REPEATS=1 DURATION_S=40 RESULTS_NAME=s10-trial ./run.sh     trial (~2 min)
#         ./run.sh                                                                     the full experiment (~45 min)
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="S10"
RESULTS_NAME="${RESULTS_NAME:-s10-$(date +%Y%m%d-%H%M)}"
PARTS="${PARTS:-hot golden partitions}"
REPEATS="${REPEATS:-3}"
KS="${KS:-0 1 4 8 16}"                         # hot part: salting buckets of the hot tenant (0 = not salted)
TOTAL_RPS="${TOTAL_RPS:-2000}"; HOT_SHARE="${HOT_SHARE:-0.8}"; NORMALS="${NORMALS:-9}"
DURATION_S="${DURATION_S:-90}"; MEASURE_S="${MEASURE_S:-60}"   # the last MEASURE_S seconds of each run are measured
PORTS="${PORTS:-8001 8002}"
SERVER_CPUS="${SERVER_CPUS:-0,6}"; K6_CPUS="${K6_CPUS:-3,9,4,10}"
export FROM="${FROM:-4}" TO="${TO:-8}" KEYS="${KEYS:-200}" RATE="${RATE:-2000}" ALTER_AT_S="${ALTER_AT_S:-20}" CONSUMER_DELAY_S="${CONSUMER_DELAY_S:-30}" METADATA_REFRESH_MS="${METADATA_REFRESH_MS:-5000}"
PART_DURATION_S="${PART_DURATION_S:-60}"
ADMIN_URL="${ADMIN_URL:-http://localhost:8020}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
GAP="${GAP:-10}"
DRY_RUN="${DRY_RUN:-0}"

# ---- 2. Paths ----------------------------------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
ANALYZE="$K6_DIR/analyze.py"
API_DIR="$REPO/services/ingest-api"
TENANTS_ENV="$REPO/.run/s10-tenants.env"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
TEXTFILE="$REPO/infra/compose/textfile/ep_s10.prom"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[s10 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for p in $PARTS; do [[ "$p" =~ ^(hot|golden|partitions)$ ]] || die "unknown part '$p'"; done
for k in $KS; do [[ "$k" =~ ^(0|1|2|4|8|16|32)$ ]] || die "K must be 0 (off) or one of 1 2 4 8 16 32, got $k"; done

# ---- 3. Plan -----------------------------------------------------------------------------------------------------
n_k=$(wc -w <<<"$KS"); mins=0
[[ " $PARTS " == *" hot "* ]] && mins=$(( mins + n_k * REPEATS * (DURATION_S + GAP + 5) / 60 ))
[[ " $PARTS " == *" golden "* ]] && mins=$(( mins + REPEATS * 4 ))
[[ " $PARTS " == *" partitions "* ]] && mins=$(( mins + REPEATS * (PART_DURATION_S + 30 + GAP) / 60 ))
log "S10 plan: parts [$PARTS], $REPEATS repeats, about $mins min; results $OUT"
[[ " $PARTS " == *" hot "* ]] && log "  hot: K [$KS], $TOTAL_RPS events/s, hot share $HOT_SHARE, $NORMALS normal tenants, ${DURATION_S}s per run (last ${MEASURE_S}s measured), ingest on [$PORTS]"
[[ " $PARTS " == *" golden "* ]] && log "  golden: tests/stream golden-salted (K 0 1 4 8 16) + ordering-salted (K 1 4 8 16), reports redirected"
[[ " $PARTS " == *" partitions "* ]] && log "  partitions: $FROM -> $TO partitions at ${ALTER_AT_S}s of ${PART_DURATION_S}s, $KEYS keys, $RATE msgs/s, metadata refresh ${METADATA_REFRESH_MS} ms"
if [ "$DRY_RUN" = 1 ]; then
  for r in $(seq 1 "$REPEATS"); do log "  rep $r: hot K order: $(rotate $((r - 1)) $KS)"; done
  log "DRY_RUN=1: nothing was started or measured"
  exit 0
fi

# ---- 4. Helpers --------------------------------------------------------------------------------------------------
set -a; . "$REPO/infra/compose/.env"; [ -f "$REPO/services/admin-api/.env" ] && . "$REPO/services/admin-api/.env"; set +a
P_RAW="${EVENTS_RAW_PARTITIONS:-6}"
prom() {
  curl -fsS --max-time 5 "$PROM_URL/api/v1/query" --data-urlencode "query=$1" --data-urlencode "time=$2" 2>/dev/null \
    | jq -r '.data.result[0].value[1] // empty' 2>/dev/null | awk '{ if ($1 == "NaN") print ""; else printf "%.6g", $1 }'
}
admin() { curl -fsS -X "$1" "$ADMIN_URL$2" -H "Authorization: Bearer ${ADMIN_API_KEY:-}" -H 'content-type: application/json' ${3:+-d "$3"}; }
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }
mkdir -p "$OUT/runs"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"

SERVER_PIDS=()
start_servers() {
  local p
  for p in $PORTS; do
    ( cd "$API_DIR" && exec env PORT="$p" AUTH_SOURCE=postgres KAFKA_KEY_MODE=tenant SALTING=true HOT_LIST_POLL_MS=500 \
        taskset -c "$SERVER_CPUS" node --env-file=.env dist/main.js ) >"$OUT/runs/ingest-$p.out" 2>&1 &
    SERVER_PIDS+=($!)
  done
  for p in $PORTS; do
    for _ in $(seq 1 40); do curl -fsS --max-time 2 "http://localhost:$p/readyz" >/dev/null 2>&1 && continue 2; sleep 1; done
    die "ingest-api on :$p not ready (see $OUT/runs/ingest-$p.out)"
  done
}
stop_servers() { local p; for p in "${SERVER_PIDS[@]}"; do kill "$p" 2>/dev/null || true; done; for p in "${SERVER_PIDS[@]}"; do wait "$p" 2>/dev/null || true; done; SERVER_PIDS=(); }
cleanup() {
  stop_servers
  [ -n "${HOT_TENANT:-}" ] && admin DELETE "/v1/admin/tenants/$HOT_TENANT/salting" >/dev/null 2>&1 || true
  rm -f "$TEXTFILE" "$TEXTFILE.tmp"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

{
  echo "experiment: $EXP_ID   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
  echo "kernel: $(uname -r)   node: $(node -v)   k6: $(k6 version | head -1)"
  echo "settings: PARTS=[$PARTS] REPEATS=$REPEATS KS=[$KS] TOTAL_RPS=$TOTAL_RPS HOT_SHARE=$HOT_SHARE NORMALS=$NORMALS DURATION_S=$DURATION_S MEASURE_S=$MEASURE_S"
  echo "          events.raw partitions: $P_RAW; ingest on [$PORTS] cpus $SERVER_CPUS; k6 cpus $K6_CPUS"
  echo "          partitions part: FROM=$FROM TO=$TO KEYS=$KEYS RATE=$RATE ALTER_AT_S=$ALTER_AT_S of $PART_DURATION_S CONSUMER_DELAY_S=$CONSUMER_DELAY_S METADATA_REFRESH_MS=$METADATA_REFRESH_MS"
} > "$OUT/env.txt"

# ---- 5. Part hot -------------------------------------------------------------------------------------------------
seed_tenants() {   # s10_hot (no practical limit) + s10_n0.. (normal limits), one API key each, kept in .run/s10-tenants.env
  if [ -f "$TENANTS_ENV" ] && grep -q "^S10_SEED=$NORMALS$" "$TENANTS_ENV"; then log "tenants: reusing $TENANTS_ENV"; return; fi
  : "${ADMIN_API_KEY:?ADMIN_API_KEY missing (services/admin-api/.env)}"
  local lim t keys=()
  lim() { printf '{"rate_per_s":%s,"burst":%s,"max_payload_bytes":4096,"max_inflight":%s,"action_rate_per_min":60,"action_concurrency":4,"max_rules":100}' "$1" "$2" "$3"; }
  admin POST /v1/admin/tenants '{"tenant_id":"s10_hot"}' >/dev/null
  admin PUT /v1/admin/tenants/s10_hot/limits "$(lim 100000 200000 8192)" >/dev/null
  local hot_key; hot_key=$(admin POST /v1/admin/tenants/s10_hot/api-keys '{"label":"s10"}' | jq -r .api_key)
  for i in $(seq 0 $(( NORMALS - 1 ))); do
    t="s10_n$i"
    admin POST /v1/admin/tenants "{\"tenant_id\":\"$t\"}" >/dev/null
    admin PUT "/v1/admin/tenants/$t/limits" "$(lim 5000 10000 1024)" >/dev/null
    keys+=("$(admin POST "/v1/admin/tenants/$t/api-keys" '{"label":"s10"}' | jq -r .api_key)")
  done
  mkdir -p "$(dirname "$TENANTS_ENV")"
  { echo "S10_SEED=$NORMALS"; echo "S10_HOT_KEY=$hot_key"; echo "S10_NORMAL_KEYS=$(IFS=,; echo "${keys[*]}")"; } >"$TENANTS_ENV"
}
set_salting() {   # set_salting <K>; 0 = not salted
  if [ "$1" = 0 ]; then admin DELETE "/v1/admin/tenants/$HOT_TENANT/salting" >/dev/null 2>&1 || true
  else admin PUT "/v1/admin/tenants/$HOT_TENANT/salting" "{\"buckets\":$1,\"reason\":\"S10\"}" >/dev/null || die "PUT salting K=$1 failed"; fi
  sleep 3   # HOT_LIST_POLL_MS 500 + margin: every ingest node salts with the new list
}
part_hot() {
  local rep k testid t0 t1 st e W="${MEASURE_S}s" PR='topic="events.raw",job="eventpulse-nodejs"'
  for p in $PORTS; do ss -ltn "sport = :$p" | grep -q LISTEN && die "something already listens on :$p (make api-multi?): stop it first"; done
  [ -f "$API_DIR/dist/main.js" ] || die "$API_DIR/dist/main.js missing: pnpm --filter @eventpulse/ingest-api build"
  curl -fsS --max-time 3 "$ADMIN_URL/healthz" >/dev/null || die "admin-api not reachable at $ADMIN_URL (make up)"
  if curl -fsS --max-time 2 http://localhost:8100/hot-detector 2>/dev/null | jq -e '.enabled == true or .leader == true' >/dev/null 2>&1; then
    die "the tenant-migrator's hot detector is on (:8100/hot-detector): it would salt the hot tenant by itself in the K=0 runs. Stop it or run it with HOT_DETECT=off"
  fi
  seed_tenants; set -a; . "$TENANTS_ENV"; set +a
  HOT_TENANT=s10_hot
  start_servers
  for rep in $(seq 1 "$REPEATS"); do
    for k in $(rotate $((rep - 1)) $KS); do
      testid="s10-hot-k$k-n$rep"; st=ok
      log "  $testid"
      set_salting "$k"
      t0=$(date +%s)
      BASE_URLS=$(for p in $PORTS; do printf 'http://localhost:%s,' "$p"; done | sed 's/,$//') HOT_KEY="$S10_HOT_KEY" NORMAL_KEYS="$S10_NORMAL_KEYS" \
      TOTAL_RPS="$TOTAL_RPS" HOT_SHARE="$HOT_SHARE" DURATION="${DURATION_S}s" SUMMARY="$OUT/runs/$testid.k6.json" \
        taskset -c "$K6_CPUS" k6 run --quiet --no-usage-report "$HERE/script.js" >"$OUT/runs/$testid.k6.out" 2>&1 || st=K6_FAILED
      t1=$(date +%s); e=$t1
      record "$testid" "hot" "$t0" "$t1" "$st"
      sleep 3
      jq -c --arg t "$testid" --arg k "$k" --arg st "$st" '{testid: $t, phase: "hot", k: ($k|tonumber)} + . + {verdict: $st}' "$OUT/runs/$testid.k6.json" >"$OUT/runs/$testid.json" \
        || { log "  WARN: no k6 summary for $testid"; continue; }
      python3 "$ANALYZE" jsonrow --json "$OUT/runs/$testid.json" --out "$OUT/summary-hot.tsv" \
        --extra "produced_eps=$(prom "sum(rate(ep_ingest_produced_total{$PR}[$W]))" "$e")" \
        --extra "partitions_used=$(prom "count(sum by (partition) (rate(ep_ingest_produced_total{$PR}[$W])) > 0.02 * scalar(sum(rate(ep_ingest_produced_total{$PR}[$W]))))" "$e")" \
        --extra "max_partition_share=$(prom "max(sum by (partition) (rate(ep_ingest_produced_total{$PR}[$W]))) / sum(rate(ep_ingest_produced_total{$PR}[$W]))" "$e")" \
        --extra "skew_max_over_avg=$(prom "max(sum by (partition) (rate(ep_ingest_produced_total{$PR}[$W]))) / (sum(rate(ep_ingest_produced_total{$PR}[$W])) / $P_RAW)" "$e")" \
        --extra "salted_eps=$(prom "sum(rate(ep_ingest_salted_events_total[$W]))" "$e")" \
        --extra "proc_eps=$(prom "sum(rate(ep_processor_events_total{job=\"eventpulse-processor\"}[$W]))" "$e")" \
        --extra "proc_lag_max=$(prom "max(max_over_time(ep_processor_consumer_lag{job=\"eventpulse-processor\"}[$W]))" "$e")" \
        --extra "proc_lag_end_max=$(prom "max(ep_processor_consumer_lag{job=\"eventpulse-processor\"})" "$e")" \
        --extra "proc_lag_end_other_avg=$(prom "(sum(ep_processor_consumer_lag{job=\"eventpulse-processor\"}) - max(ep_processor_consumer_lag{job=\"eventpulse-processor\"})) / clamp_min(count(ep_processor_consumer_lag{job=\"eventpulse-processor\"}) - 1, 1)" "$e")" \
        --extra "watermark_lag_max_s=$(prom "max(max_over_time(ep_processor_watermark_lag_seconds{job=\"eventpulse-processor\"}[$W]))" "$e")" \
        --extra "state_entries=$(prom "sum(ep_processor_state_entries{job=\"eventpulse-processor\"})" "$e")" \
        || log "  WARN: analyze.py failed for $testid"
      sleep "$GAP"
    done
  done
  set_salting 0
  stop_servers
}

# ---- 6. Part golden ----------------------------------------------------------------------------------------------
part_golden() {
  local rep testid t0 t1 st g o
  log "building the stream suites' packages and services (pretest:e2e)"
  ( cd "$REPO" && pnpm --filter @eventpulse/stream-tests run pretest:e2e ) >"$OUT/runs/golden-build.log" 2>&1 || die "stream build failed (see $OUT/runs/golden-build.log)"
  for rep in $(seq 1 "$REPEATS"); do
    testid="s10-golden-n$rep"; st=ok
    g="$OUT/runs/$testid.golden.json"; o="$OUT/runs/$testid.ordering.json"
    log "  $testid"
    t0=$(date +%s)
    ( cd "$REPO/tests/stream" && GOLDEN_SALTED_REPORT="$g" ORDERING_SALTED_REPORT="$o" ORDERING_SALTED_KS="1,4,8,16" \
        pnpm exec vitest run --config ./vitest.config.e2e.ts test/golden-salted.e2e-spec.ts test/ordering-salted.e2e-spec.ts ) \
      >"$OUT/runs/$testid.vitest.log" 2>&1 || st=TESTS_FAILED
    t1=$(date +%s)
    record "$testid" "golden" "$t0" "$t1" "$st"
    [ -s "$g" ] || { log "  WARN: no golden report for $testid (see $OUT/runs/$testid.vitest.log)"; continue; }
    # one row per K: the golden report's run + the ordering report's run for the same K
    jq -c --arg t "$testid" --arg st "$st" --slurpfile ord <(cat "$o" 2>/dev/null || echo '{}') '
      .runs | to_entries[] | (if .key == "unsalted" then 0 else (.key | ltrimstr("k") | tonumber) end) as $k |
      ($ord[0].runs["K=\($k)"] // {}) as $o |
      {testid: "\($t)-k\($k)", phase: "golden", k: $k,
       diffs_total: ([.value.diffs[]] | add), aggregate_records: .value.aggregate_records,
       hot_partials_mean: .value.hot_partials_per_window.mean, hot_partials_max: .value.hot_partials_per_window.max,
       hot_bucket_keys: .value.hot_bucket_keys, partitions_with_events: .value.partitions_with_events,
       state_bytes: .value.processor_state_bytes_estimate_before_flush, checkpoint_bytes: .value.processor_checkpoint_bytes,
       transitions: .value.transitions, late_partials: (.value.assembler_outcomes.late // 0),
       duplicates_skipped: .value.duplicates_skipped_by_processor,
       ord_partitions_used: $o.partitions_used, ord_max_partition_share: $o.max_partition_share, ord_descents: $o.descents,
       verdict: $st}' "$g" >"$OUT/runs/$testid.rows.jsonl"
    python3 "$ANALYZE" jsonrow --all-lines --json "$OUT/runs/$testid.rows.jsonl" --out "$OUT/summary-golden.tsv" || log "  WARN: analyze.py failed for $testid"
    sleep "$GAP"
  done
}

# ---- 7. Part partitions ------------------------------------------------------------------------------------------
part_partitions() {
  local rep testid t0 t1 st
  [ -f "$REPO/packages/kafka-config/dist/index.js" ] || ( cd "$REPO" && pnpm --filter @eventpulse/kafka-config build >/dev/null ) || die "kafka-config build failed"
  for rep in $(seq 1 "$REPEATS"); do
    testid="s10-partitions-n$rep"; st=ok
    log "  $testid"
    t0=$(date +%s)
    DURATION_S="$PART_DURATION_S" TEXTFILE="$TEXTFILE" taskset -c "$K6_CPUS" node "$HERE/partitions.mjs" --rep "$rep" --out "$OUT/runs/$testid.json" \
      2>"$OUT/runs/$testid.log" >/dev/null || st=DRIVER_FAILED
    t1=$(date +%s)
    [ -s "$OUT/runs/$testid.json" ] && st=$(jq -r .verdict "$OUT/runs/$testid.json")
    record "$testid" "partitions" "$t0" "$t1" "$st"
    [ -s "$OUT/runs/$testid.json" ] && python3 "$ANALYZE" jsonrow --json "$OUT/runs/$testid.json" --out "$OUT/summary-partitions.tsv" || log "  WARN: no result for $testid"
    sleep "$GAP"
  done
}

# ---- 8. Main -----------------------------------------------------------------------------------------------------
for c in node k6 jq python3 curl taskset pnpm docker ss; do command -v "$c" >/dev/null || die "'$c' not found"; done
for part in $PARTS; do log "part $part"; "part_$part"; done
for f in "$OUT"/summary-*.tsv; do [ -s "$f" ] && { echo; echo "== $(basename "$f")"; python3 "$ANALYZE" table --all "$f"; }; done
log "done. Zoom Grafana to the windows in $RUNS_TSV."
