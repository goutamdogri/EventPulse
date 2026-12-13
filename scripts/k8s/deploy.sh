#!/usr/bin/env bash
# Stage 7 step 7b (S7-F7, make k8s-deploy): deploy a version, smoke it, bake it against the SLOs, and roll it back on
# any failure. The CD workflow (.github/workflows/deploy.yml) only calls this script, so the same deploy, bake and
# rollback run on a laptop:   make k8s-deploy VERSION=sha-<12 hex> [PREVIOUS=sha-...] [ENV=local]
#
#   0. preflight      kube context reachable; the digests of VERSION (and PREVIOUS) resolved from the registry
#   1. previous       INSTALL_PREVIOUS=1 (CI: a fresh k3d cluster in the runner): cluster + the whole system at
#                     PREVIOUS (scripts/k8s/up.sh, which smoke-tests it). No PREVIOUS = the first deploy: VERSION is
#                     installed straight away and there is nothing to roll back to.
#   2. load           a light k6 load through the edge (LOAD_RPS, default 20 req/s; loadtests/k6/stage-7/ingest-stages.js)
#                     and BASELINE_S (default 60) seconds of the previous version's error ratio and p99 under it
#   3. upgrade        helmfile apply at VERSION, pinned by digest (EP_IMAGE_DIGESTS), Helm timeout ROLLOUT_TIMEOUT_S
#                     (default 300). A watcher records the first sign of a bad rollout: a new pod crash-looping or
#                     restarting, or not Ready after NOTREADY_S (default 60). maxUnavailable 0 + readiness keep the
#                     old pods serving meanwhile.
#   4. smoke          scripts/k8s/smoke.sh through the edge
#   5. bake           BAKE_S (default 180) seconds of Prometheus checks every BAKE_INTERVAL_S (15): no fast-burn
#                     page firing, the canary lost nothing, the 5xx ratio of every API below BAKE_MAX_ERROR_RATIO
#                     (0.01), ingest p99 below BAKE_MAX_P99_MS (250) and within BAKE_MAX_P99_INCREASE_MS (40) of the
#                     baseline, no restart in ep-app, and every pod reports the new version (ep_build_info).
#                     Two failed samples in a row, or a failed check over the whole bake window at the end, fail it.
#   6. rollback       on a failure in 3-5: `helm rollback` of every release the upgrade changed, to its previous
#                     revision, in parallel; then smoke again. The deploy fails either way (exit 1 = rolled back,
#                     exit 2 = rollback failed or nothing to roll back to).
#
# Records (one directory per run, .run/k8s/deploy/<stamp>/): deploy.json (phases, times, checks, result), bake.json
# (every Prometheus sample: the Grafana-less report), baseline.json, k6 summary and log, helm output, smoke summaries,
# pod events on failure. RECORD=1 (default outside CI) appends a line to docs/generated/deploys.json. Grafana gets
# an annotation per deploy and per rollback when it is reachable (GRAFANA_URL). The deployed version is also visible
# in Prometheus as ep_build_info{version} (every service exports it): no pushgateway needed.
#
# Knobs (environment):
#   ENV=local|ci|cloud-test    helmfile environment          VERSION     image tag (default: the working tree's)
#   PREVIOUS / PREVIOUS_DIGESTS_FILE                          DIGESTS_FILE {name: "<ref>@sha256:..." | "sha256:..."}
#   INSTALL_PREVIOUS=1         create the cluster and install PREVIOUS first (CI)
#   EP_IMAGE_REGISTRY          where the images are (default the k3d registry); RESOLVE_REGISTRY: the same registry
#                              as this host reaches it (default localhost:5005 for the k3d registry)
#   SELECTOR="-l name=x ..."   helmfile selectors of the upgrade (default: every release; unchanged ones are skipped)
#   SET_IMAGE="name=tag"       one image at another tag, no digest (the rollback drill's bad build)
#   LOAD=0  BAKE=0  RECORD=0  GRAFANA=0   skip the load / bake / record / annotations   EDGE_URL PROM_URL GRAFANA_URL
#                              (empty = a port-forward to the Service: the cloud has no host ports)
#   FORCE_FAIL=1               fail the bake on purpose (proves the rollback path without a bad build)
set -uo pipefail
cd "$(dirname "$0")/../.." || exit 1
export LOG_TAG=${LOG_TAG:-k8s-deploy}
# shellcheck source=scripts/k8s/lib.sh
. scripts/k8s/lib.sh

ENV=${ENV:-local}
VERSION=${VERSION:-$(image_tag)}
PREVIOUS=${PREVIOUS:-}
INSTALL_PREVIOUS=${INSTALL_PREVIOUS:-0}
ROLLOUT_TIMEOUT_S=${ROLLOUT_TIMEOUT_S:-300}
NOTREADY_S=${NOTREADY_S:-60}
LOAD=${LOAD:-1}; LOAD_RPS=${LOAD_RPS:-20}; BASELINE_S=${BASELINE_S:-60}
BAKE=${BAKE:-1}; BAKE_S=${BAKE_S:-180}; BAKE_INTERVAL_S=${BAKE_INTERVAL_S:-15}
BAKE_MAX_ERROR_RATIO=${BAKE_MAX_ERROR_RATIO:-0.01}
BAKE_MAX_P99_MS=${BAKE_MAX_P99_MS:-250}
BAKE_MAX_P99_INCREASE_MS=${BAKE_MAX_P99_INCREASE_MS:-40}
RECORD=${RECORD:-$([ -n "${CI:-}" ] && echo 0 || echo 1)}
EDGE_URL=${EDGE_URL-http://localhost:18080}
PROM_URL=${PROM_URL-http://localhost:19090}
GRAFANA_URL=${GRAFANA_URL-http://localhost:13000}
export EP_IMAGE_REGISTRY=${EP_IMAGE_REGISTRY:-$REGISTRY_IN_CLUSTER}
if [ "$EP_IMAGE_REGISTRY" = "$REGISTRY_IN_CLUSTER" ]; then RESOLVE_REGISTRY=${RESOLVE_REGISTRY:-$REGISTRY_HOST}; else RESOLVE_REGISTRY=${RESOLVE_REGISTRY:-$EP_IMAGE_REGISTRY}; fi
read -ra SEL <<<"${SELECTOR:-}"

STAMP=$(date -u +%Y%m%dT%H%M%SZ)
RUN=${RUN_DIR:-.run/k8s/deploy/$STAMP-$ENV}
mkdir -p "$RUN"
HF=(helmfile -f deploy/helmfile.yaml.gotmpl -e "$ENV" --kube-context "$KCTX")
T0=$(now_s)
ms() { date +%s%3N; }
up_t0=$(( T0 * 1000 ))    # the upgrade's start (ms); detection times count from it
since_up() { echo $(( ( $(ms) - up_t0 ) / 1000 )); }
declare -A PH=()          # phase -> seconds (or a word)
RESULT=failed; DETECT_REASON=; DETECT_S=; ROLLBACK_S=; FAIL_REASON=
PIDS=()
cleanup() { for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null || true; done; }
trap cleanup EXIT

# ------------------------------------------------------------------------------------------------- helpers
# one-line JSON {name: "sha256:..."} for a version: from a digests file (CI's image-digests artifact) when given,
# else resolved image by image from the registry (scripts/k8s/digests.sh). A missing image fails the preflight.
digests_for() { # version [file]
  if [ -n "${2:-}" ]; then scripts/k8s/digests.sh --file "$2"; else scripts/k8s/digests.sh "$RESOLVE_REGISTRY" "$1"; fi
}
prom() { # instant query -> the first value, or NaN
  curl -sfG "$PROM/api/v1/query" --data-urlencode "query=$1" 2>/dev/null | jq -r '.data.result[0].value[1] // "NaN"' 2>/dev/null || echo NaN
}
prom_json() { curl -sfG "$PROM/api/v1/query" --data-urlencode "query=$1" 2>/dev/null | jq -c '.data.result' 2>/dev/null || echo '[]'; }
num_or() { [[ $1 =~ ^-?[0-9.]+(e[-+]?[0-9]+)?$ ]] && echo "$1" || echo "$2"; }
gt() { awk -v a="$1" -v b="$2" 'BEGIN { exit !(a > b) }'; }
annotate() { # text tag...
  [ -n "$GRAFANA_URL" ] || return 0
  local pw; pw=$(k -n ep-observability get secret ep-grafana-admin -o jsonpath='{.data.admin-password}' 2>/dev/null | base64 -d 2>/dev/null) || return 0
  [ -n "$pw" ] || return 0
  local text=$1; shift
  curl -sf -m 5 -u "admin:$pw" -H 'content-type: application/json' -X POST "$GRAFANA_URL/api/annotations" \
    -d "$(jq -nc --arg t "$text" --argjson ts "$(ms)" '{time: $ts, tags: $ARGS.positional, text: $t}' --args "$@")" >/dev/null 2>&1 \
    && log "  grafana annotation: $text" || true
}
releases_snapshot() { # release -> revision of ep-app (the releases a version changes: services, jobs, canary, Envoy)
  local out
  out=$(helm --kube-context "$KCTX" list -n ep-app -a -o json 2>/dev/null | jq -c 'map({(.name): {rev: (.revision | tonumber), ns: .namespace, status: .status}}) | add // {}' 2>/dev/null)
  if [ -n "$out" ]; then echo "$out"; else echo "{}"; fi
}
edge_tenant_key() { # a tenant + key for the load, through the edge (admin-api)
  local admin tenant key h=(-H 'content-type: application/json' -H 'x-ep-operator: k8s-deploy')
  admin=$(k -n ep-app get secret ep-app -o jsonpath='{.data.ADMIN_API_KEY}' | base64 -d)
  tenant="deploy-load-$(date +%s)"
  curl -sf -o /dev/null -X POST "$EDGE/v1/admin/tenants" -H "authorization: Bearer $admin" "${h[@]}" -d "{\"tenant_id\":\"$tenant\",\"name\":\"deploy load\"}" || return 1
  curl -sf -o /dev/null -X PUT "$EDGE/v1/admin/tenants/$tenant/limits" -H "authorization: Bearer $admin" "${h[@]}" \
    -d '{"rate_per_s":2000,"burst":4000,"max_payload_bytes":65536,"max_inflight":1000,"action_rate_per_min":60,"action_concurrency":4,"max_rules":100}' || true
  key=$(curl -sf -X POST "$EDGE/v1/admin/tenants/$tenant/api-keys" -H "authorization: Bearer $admin" "${h[@]}" -d '{"label":"deploy load"}' | jq -r '.api_key // empty')
  [ -n "$key" ] || return 1
  # the key reaches ingest-api's cache before the load starts
  for _ in $(seq 1 60); do
    [ "$(curl -s -o /dev/null -w '%{http_code}' -X POST "$EDGE/v1/events" -H "authorization: Bearer $key" -H 'content-type: application/json' \
      -d "{\"event_id\":\"$(cat /proc/sys/kernel/random/uuid)\",\"type\":\"deploy.warmup\",\"occurred_at\":\"$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)\",\"schema_version\":1,\"payload\":{}}")" = 202 ] && break
    sleep 0.5
  done
  echo "$key"
}
port_forward() { # svc/ns local remote -> url
  k -n "$2" port-forward "svc/$1" "$3:$4" >/dev/null 2>&1 & PIDS+=($!)
  for _ in $(seq 1 50); do curl -s -o /dev/null "http://127.0.0.1:$3/" && break; sleep 0.2; done
  echo "http://127.0.0.1:$3"
}

write_record() {
  local total=$(( $(now_s) - T0 )) phases='{}' p
  for p in "${!PH[@]}"; do phases=$(jq -c --arg k "$p" --arg v "${PH[$p]}" '.[$k] = ($v | tonumber? // $v)' <<<"$phases"); done
  jq -n --arg env "$ENV" --arg version "$VERSION" --arg previous "$PREVIOUS" --arg result "$RESULT" \
    --arg reason "$FAIL_REASON" --arg detect "$DETECT_REASON" --arg detect_s "$DETECT_S" --arg rollback_s "$ROLLBACK_S" \
    --argjson total "$total" --argjson phases "$phases" --arg at "$(date -u -d "@$T0" +%Y-%m-%dT%H:%M:%SZ)" \
    --arg run "$RUN" --arg sel "${SELECTOR:-}" --arg set_image "${SET_IMAGE:-}" \
    --arg git "$(git rev-parse --short=12 HEAD 2>/dev/null)" --arg runner "${GITHUB_RUN_ID:+github:$GITHUB_RUN_ID}" \
    '{at: $at, env: $env, version: $version, previous: (if $previous == "" then null else $previous end), result: $result,
      failure: (if $reason == "" then null else $reason end),
      detected: (if $detect == "" then null else {reason: $detect, seconds_after_upgrade_start: ($detect_s | tonumber? // null)} end),
      rollback_s: ($rollback_s | tonumber? // null), total_s: $total, phases: $phases,
      selector: (if $sel == "" then null else $sel end), set_image: (if $set_image == "" then null else $set_image end),
      git: $git, runner: (if $runner == "" then "local" else $runner end), run_dir: $run}' >"$RUN/deploy.json"
  if [ "$RECORD" = 1 ]; then
    local f=docs/generated/deploys.json
    [ -f "$f" ] || echo '{"_doc":"S7 step 7b: every make k8s-deploy run on this machine (scripts/k8s/deploy.sh); CI runs are in the workflow artifacts and the GitHub deployments","deploys":[]}' >"$f"
    jq --slurpfile d "$RUN/deploy.json" '.deploys += $d' "$f" >"$f.tmp" && mv "$f.tmp" "$f"
  fi
  if [ -n "${GITHUB_OUTPUT:-}" ]; then
    { echo "result=$RESULT"; echo "deploy_s=${PH[upgrade_s]:-}"; echo "rollback_s=$ROLLBACK_S"; echo "total_s=$total"; echo "run_dir=$RUN"; } >>"$GITHUB_OUTPUT"
  fi
  if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
    {
      echo "### Deploy $VERSION to $ENV: **$RESULT**"
      echo "| | |"; echo "|---|---|"
      echo "| previous | ${PREVIOUS:-none (first deploy)} |"
      for p in $(printf '%s\n' "${!PH[@]}" | sort); do echo "| $p | ${PH[$p]} |"; done
      [ -n "$DETECT_REASON" ] && echo "| detected | $DETECT_REASON after ${DETECT_S} s |"
      [ -n "$FAIL_REASON" ] && echo "| failure | $FAIL_REASON |"
      [ -n "$ROLLBACK_S" ] && echo "| rollback | ${ROLLBACK_S} s |"
      echo "| total | ${total} s |"
    } >>"$GITHUB_STEP_SUMMARY"
  fi
  log "record: $RUN/deploy.json$([ "$RECORD" = 1 ] && echo ' (+ docs/generated/deploys.json)')"
}
finish() { # exit code
  write_record
  log "$RESULT: $VERSION on $ENV in $(( $(now_s) - T0 )) s${FAIL_REASON:+ ($FAIL_REASON)}${ROLLBACK_S:+, rolled back in ${ROLLBACK_S} s}"
  exit "$1"
}
collect_debug() {
  { k get pods -n ep-app -o wide; echo; k get events -n ep-app --sort-by=.lastTimestamp | tail -60; } >"$RUN/pods-and-events.txt" 2>&1 || true
  for p in $(k get pods -n ep-app -o json 2>/dev/null | jq -r '.items[] | select(([.status.containerStatuses[]?.ready] | all) | not) | .metadata.name'); do
    k logs -n ep-app "$p" --all-containers --tail=200 >"$RUN/logs-$p.txt" 2>&1 || true
    k logs -n ep-app "$p" --all-containers --previous --tail=200 >"$RUN/logs-$p-previous.txt" 2>&1 || true
  done
}

# ------------------------------------------------------------------------------------------- 0. preflight
log "[0/6] preflight: $VERSION -> $ENV (context $KCTX, images $EP_IMAGE_REGISTRY)${PREVIOUS:+, previous $PREVIOUS}"
for t in kubectl helm helmfile jq curl docker; do command -v "$t" >/dev/null || die "$t missing: make tools-install"; done
[ "$LOAD" = 1 ] && { command -v k6 >/dev/null || die "k6 missing: make tools-install (or LOAD=0)"; }
t=$(now_s)
NEW_DIGESTS=$(digests_for "$VERSION" "${DIGESTS_FILE:-}") || { FAIL_REASON="images of $VERSION not in $RESOLVE_REGISTRY"; RESULT=failed; finish 3; }
echo "$NEW_DIGESTS" | jq . >"$RUN/digests-new.json"
if [ -n "${SET_IMAGE:-}" ]; then # the drill: this one image at another tag, by tag (bad builds are never pinned anywhere)
  NEW_DIGESTS=$(jq -c --arg n "${SET_IMAGE%%=*}" 'del(.[$n])' <<<"$NEW_DIGESTS")
fi
PREV_DIGESTS='{}'
if [ -n "$PREVIOUS" ]; then
  PREV_DIGESTS=$(digests_for "$PREVIOUS" "${PREVIOUS_DIGESTS_FILE:-}") || { FAIL_REASON="images of the previous version $PREVIOUS not in $RESOLVE_REGISTRY"; finish 3; }
  echo "$PREV_DIGESTS" | jq . >"$RUN/digests-previous.json"
fi
PH[preflight_s]=$(( $(now_s) - t ))

# ------------------------------------------------------------------------------------- 1. previous version
if [ "$INSTALL_PREVIOUS" = 1 ]; then
  t=$(now_s)
  if [ -n "$PREVIOUS" ]; then
    log "[1/6] cluster + the whole system at the previous version $PREVIOUS"
    if ! EP_IMAGE_TAG=$PREVIOUS EP_IMAGE_DIGESTS=$PREV_DIGESTS SKIP_IMAGES=1 ENV=$ENV scripts/k8s/up.sh >"$RUN/install-previous.log" 2>&1; then
      tail -40 "$RUN/install-previous.log" >&2; collect_debug
      FAIL_REASON="the previous version $PREVIOUS did not install or smoke (not this version's fault)"; PH[install_previous_s]=$(( $(now_s) - t )); finish 3
    fi
    cp .run/k8s/smoke.json "$RUN/smoke-previous.json" 2>/dev/null || true
    PH[install_previous_s]=$(( $(now_s) - t ))
  else
    log "[1/6] no previous version: the first deploy installs $VERSION directly (nothing to roll back to)"
    if ! EP_IMAGE_TAG=$VERSION EP_IMAGE_DIGESTS=$NEW_DIGESTS SKIP_IMAGES=1 ENV=$ENV scripts/k8s/up.sh >"$RUN/install.log" 2>&1; then
      tail -40 "$RUN/install.log" >&2; collect_debug
      FAIL_REASON="first install of $VERSION failed (install or smoke)"; PH[install_s]=$(( $(now_s) - t )); finish 2
    fi
    cp .run/k8s/smoke.json "$RUN/smoke-1.json" 2>/dev/null || true
    PH[install_s]=$(( $(now_s) - t )); PH[smoke_1]=passed
  fi
else
  k get ns ep-app >/dev/null 2>&1 || die "no EventPulse in context $KCTX: make k8s-up first (or INSTALL_PREVIOUS=1)"
  log "[1/6] upgrading the running system in $KCTX"
fi

# the edge, Prometheus, Grafana: the k3d host ports, else a port-forward
EDGE=$EDGE_URL; [ -n "$EDGE" ] || EDGE=$(port_forward envoy ep-app 18480 8080)
PROM=$PROM_URL; { [ -n "$PROM" ] && curl -sf -m 3 -o /dev/null "$PROM/-/ready"; } || PROM=$(port_forward kps-prometheus ep-observability 19490 9090)
# Grafana (annotations only; GRAFANA=0 turns them off): GRAFANA_URL, else a port-forward to its Service
if [ "${GRAFANA:-1}" = 1 ]; then
  { [ -n "$GRAFANA_URL" ] && curl -sf -m 3 -o /dev/null "$GRAFANA_URL/api/health"; } || GRAFANA_URL=$(port_forward "$(k -n ep-observability get svc -l app.kubernetes.io/name=grafana -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo grafana)" ep-observability 13400 80)
else GRAFANA_URL=; fi

# --------------------------------------------------------------------------------------- 2. load + baseline
P99_Q='histogram_quantile(0.99, sum by (le) (rate(http_server_request_duration_seconds_bucket{service="ingest-api",route="/v1/events",method="POST"}[%s])))'
ERR_Q='max(sum by (service) (rate(http_server_requests_total{service=~"ingest-api|query-api|admin-api",code=~"5.."}[%s])) / sum by (service) (rate(http_server_requests_total{service=~"ingest-api|query-api|admin-api"}[%s])))'
BASE_P99_MS=
if [ "$LOAD" = 1 ]; then
  if key=$(edge_tenant_key); then
    log "[2/6] k6: $LOAD_RPS req/s through the edge for the whole deploy"
    k6 run -q -e "BASE_URL=$EDGE" -e "API_KEYS=$key" -e "STAGES=4h:$LOAD_RPS" -e "MAX_VUS=100" -e "SUMMARY=$RUN/k6-summary.json" \
      loadtests/k6/stage-7/ingest-stages.js >"$RUN/k6.log" 2>&1 &
    K6_PID=$!; PIDS+=("$K6_PID")
    if [ -n "$PREVIOUS" ] || [ "$INSTALL_PREVIOUS" != 1 ]; then
      sleep "$BASELINE_S"
      # shellcheck disable=SC2059
      BASE_P99_MS=$(awk -v s="$(num_or "$(prom "$(printf "$P99_Q" "${BASELINE_S}s")")" NaN)" 'BEGIN { if (s == "NaN") print ""; else printf "%.1f", s * 1000 }')
      # shellcheck disable=SC2059
      jq -n --arg p99 "${BASE_P99_MS:-}" --arg err "$(prom "$(printf "$ERR_Q" "${BASELINE_S}s" "${BASELINE_S}s")")" --arg ver "$(prom_json 'count by (service, version) (ep_build_info{service=~"ingest-api|query-api|admin-api"})')" \
        '{ingest_p99_ms: ($p99 | tonumber? // null), api_5xx_ratio: ($err | tonumber? // null), versions: ($ver | fromjson? // [])}' >"$RUN/baseline.json"
      log "  baseline (previous version, ${BASELINE_S} s): ingest p99 ${BASE_P99_MS:-?} ms"
    fi
  else
    log "[2/6] WARN: no tenant/key through the edge; no load (the bake still runs on the canary's traffic)"
  fi
else
  log "[2/6] LOAD=0: no load"
fi

# ------------------------------------------------------------------------------------------------ 3. upgrade
BEFORE=$(releases_snapshot); echo "$BEFORE" | jq . >"$RUN/releases-before.json"
upgrade_failed=0
if [ "$INSTALL_PREVIOUS" = 1 ] && [ -z "$PREVIOUS" ]; then
  log "[3/6] first deploy: no upgrade step"
else
  log "[3/6] upgrade to $VERSION (Helm timeout ${ROLLOUT_TIMEOUT_S} s)${SELECTOR:+, $SELECTOR}${SET_IMAGE:+, $SET_IMAGE}"
  annotate "deploy $VERSION to $ENV (from ${PREVIOUS:-the running version})" deploy "$ENV" "$VERSION"
  args=()
  [ -n "${SET_IMAGE:-}" ] && args=(--set "image.tag=${SET_IMAGE#*=}")
  up_t0=$(ms)
  (
    export EP_IMAGE_TAG=$VERSION EP_IMAGE_DIGESTS=$NEW_DIGESTS EP_HELM_TIMEOUT=$ROLLOUT_TIMEOUT_S
    if [ ${#args[@]} -gt 0 ]; then "${HF[@]}" "${SEL[@]}" apply --suppress-diff --args "${args[*]}"; else "${HF[@]}" "${SEL[@]}" apply --suppress-diff; fi
  ) >"$RUN/upgrade.log" 2>&1 &
  HPID=$!
  # the watcher: the first sign of a bad rollout (new pods = created after the upgrade began)
  since=$(date -u -d "@$(( up_t0 / 1000 ))" +%Y-%m-%dT%H:%M:%SZ)
  while kill -0 "$HPID" 2>/dev/null; do
    if [ -z "$DETECT_REASON" ]; then
      bad=$(k get pods -n ep-app -o json 2>/dev/null | jq -r --arg since "$since" --argjson nr "$NOTREADY_S" --argjson now "$(now_s)" '
        .items[] | select(.metadata.creationTimestamp >= $since) | select(.metadata.ownerReferences[0].kind != "Job") |
        (.metadata.creationTimestamp | fromdateiso8601) as $born |
        ([.status.containerStatuses[]? | select(.state.waiting.reason == "CrashLoopBackOff" or .restartCount > 0 or (.lastState.terminated.exitCode // 0) != 0)] | length) as $crash |
        ([.status.containerStatuses[]?.ready] | all) as $ready |
        if $crash > 0 then "crashloop \(.metadata.name)"
        elif ($ready | not) and ($now - $born) > $nr then "not ready after \($nr) s: \(.metadata.name)"
        else empty end' | head -1)
      if [ -n "$bad" ]; then DETECT_REASON="rollout: $bad"; DETECT_S=$(( ( $(ms) - up_t0 ) / 1000 )); log "  detected after ${DETECT_S} s: $bad (waiting for Helm to give up)"; fi
    fi
    sleep 3
  done
  wait "$HPID"; rc=$?
  PH[upgrade_s]=$(( ( $(ms) - up_t0 ) / 1000 ))
  if [ $rc != 0 ]; then
    upgrade_failed=1; FAIL_REASON="upgrade failed (helm rc $rc after ${PH[upgrade_s]} s${DETECT_REASON:+; $DETECT_REASON})"
    [ -n "$DETECT_REASON" ] || { DETECT_REASON="helm upgrade failed"; DETECT_S=${PH[upgrade_s]}; }
    tail -20 "$RUN/upgrade.log" >&2; collect_debug
  else
    log "  upgraded in ${PH[upgrade_s]} s"
    # Helm succeeded: a pod the watcher saw slow to become Ready is a note, not a detection
    [ -n "$DETECT_REASON" ] && { PH[rollout_note]="slow: $DETECT_REASON at ${DETECT_S} s"; DETECT_REASON=; DETECT_S=; }
  fi
fi
AFTER=$(releases_snapshot); echo "$AFTER" | jq . >"$RUN/releases-after.json"

# -------------------------------------------------------------------------------------------------- 4. smoke
if [ $upgrade_failed = 0 ] && [ -z "${PH[smoke_1]:-}" ]; then
  log "[4/6] smoke"
  if EDGE_URL=$EDGE scripts/k8s/smoke.sh >"$RUN/smoke-1.log" 2>&1; then PH[smoke_1]=passed; else
    PH[smoke_1]=failed; FAIL_REASON="smoke failed after the upgrade"; DETECT_REASON="smoke"; DETECT_S=$(since_up); tail -15 "$RUN/smoke-1.log" >&2; collect_debug
  fi
  cp .run/k8s/smoke.json "$RUN/smoke-1.json" 2>/dev/null || true
fi

# --------------------------------------------------------------------------------------------------- 5. bake
bake_failed=0
if [ $upgrade_failed = 0 ] && [ "${PH[smoke_1]:-}" = passed ] && [ "$BAKE" = 1 ]; then
  log "[5/6] bake: ${BAKE_S} s of SLO checks every ${BAKE_INTERVAL_S} s"
  b0=$(now_s); prev_bad=0; samples='[]'; svc_re=$(jq -r '[.images[] | select(.path | startswith("services/")) | .name] | join("|")' deploy/docker/images.json)
  while :; do
    el=$(( $(now_s) - b0 )); w=$(( el < 60 ? 60 : el ))
    # shellcheck disable=SC2059
    p99=$(num_or "$(prom "$(printf "$P99_Q" 1m)")" NaN); err=$(num_or "$(prom "$(printf "$ERR_Q" 1m 1m)")" 0)
    alerts=$(prom_json 'ALERTS{alertstate="firing", alertname=~"ErrorBudgetFastBurn|AcknowledgedEventLost|CanaryStalled"}' | jq -c '[.[].metric.alertname] | unique')
    lost=$(num_or "$(prom "sum(increase(ep_canary_lost_total[${w}s]))")" 0)
    restarts=$(num_or "$(prom "sum(increase(kube_pod_container_status_restarts_total{namespace=\"ep-app\"}[${w}s]))")" 0)
    old=$(prom_json "count by (service, version) (ep_build_info{service=~\"$svc_re\", version!=\"$VERSION\"})" | jq -c '[.[].metric | "\(.service)=\(.version)"]')
    [ -n "${SET_IMAGE:-}" ] && old='[]'   # the drill changes one image: other services stay at their version
    p99ms=$(awk -v s="$p99" 'BEGIN { if (s == "NaN") print "NaN"; else printf "%.1f", s * 1000 }')
    why=()
    [ "$alerts" != "[]" ] && why+=("firing: $alerts")
    gt "$lost" 0 && why+=("canary lost $lost")
    gt "$err" "$BAKE_MAX_ERROR_RATIO" && why+=("5xx ratio $err > $BAKE_MAX_ERROR_RATIO")
    if [ "$p99ms" != NaN ]; then
      gt "$p99ms" "$BAKE_MAX_P99_MS" && why+=("ingest p99 ${p99ms} ms > ${BAKE_MAX_P99_MS} ms")
      [ -n "$BASE_P99_MS" ] && gt "$p99ms" "$(awk -v b="$BASE_P99_MS" -v d="$BAKE_MAX_P99_INCREASE_MS" 'BEGIN { print b + d }')" && why+=("ingest p99 ${p99ms} ms > baseline ${BASE_P99_MS} + ${BAKE_MAX_P99_INCREASE_MS} ms")
    fi
    gt "$restarts" 0.5 && why+=("$restarts restart(s) in ep-app")
    [ "$el" -ge 60 ] && [ "$old" != "[]" ] && why+=("old version still reporting: $old")
    [ "${FORCE_FAIL:-0}" = 1 ] && [ "$el" -ge "$BAKE_INTERVAL_S" ] && why+=("FORCE_FAIL=1")
    reason=; [ ${#why[@]} -gt 0 ] && reason=$(printf '%s; ' "${why[@]}") && reason=${reason%; }
    samples=$(jq -c --argjson t "$el" --arg p99 "$p99ms" --arg err "$err" --argjson alerts "$alerts" --arg lost "$lost" --arg rs "$restarts" --argjson old "$old" --arg why "$reason" \
      '. + [{t: $t, ingest_p99_ms: ($p99 | tonumber? // null), api_5xx_ratio: ($err | tonumber), alerts: $alerts, canary_lost: ($lost | tonumber), restarts: ($rs | tonumber), old_versions: $old, failing: (if $why == "" then null else $why end)}]' <<<"$samples")
    log "  t=${el}s p99=${p99ms}ms 5xx=${err} alerts=${alerts} lost=${lost} restarts=${restarts}${reason:+  FAIL: $reason}"
    if [ -n "$reason" ]; then
      if [ $prev_bad = 1 ]; then bake_failed=1; FAIL_REASON="bake: $reason"; DETECT_REASON="bake: $reason"; DETECT_S=$(since_up); break; fi
      prev_bad=1
    else prev_bad=0; fi
    [ "$el" -ge "$BAKE_S" ] && break
    sleep "$BAKE_INTERVAL_S"
  done
  # the whole window at the end: a slow drift that never failed two samples in a row still counts
  if [ $bake_failed = 0 ]; then
    win=$(( $(now_s) - b0 ))
    # shellcheck disable=SC2059
    werr=$(num_or "$(prom "$(printf "$ERR_Q" "${win}s" "${win}s")")" 0)
    gt "$werr" "$BAKE_MAX_ERROR_RATIO" && { bake_failed=1; FAIL_REASON="bake window: 5xx ratio $werr > $BAKE_MAX_ERROR_RATIO"; DETECT_REASON=$FAIL_REASON; DETECT_S=$(since_up); }
  fi
  jq -n --argjson s "$samples" --arg max_err "$BAKE_MAX_ERROR_RATIO" --arg max_p99 "$BAKE_MAX_P99_MS" --arg inc "$BAKE_MAX_P99_INCREASE_MS" --arg base "${BASE_P99_MS:-}" \
    --arg heap "$(prom_json 'max by (pod) (nodejs_heap_size_used_bytes{namespace="ep-app", service="ingest-api"})')" \
    '{thresholds: {api_5xx_ratio: ($max_err | tonumber), ingest_p99_ms: ($max_p99 | tonumber), p99_increase_ms: ($inc | tonumber), baseline_p99_ms: ($base | tonumber? // null)}, samples: $s, ingest_heap_at_end: ($heap | fromjson? // [])}' >"$RUN/bake.json"
  PH[bake_s]=$(( $(now_s) - b0 )); PH[bake]=$([ $bake_failed = 0 ] && echo passed || echo failed)
  [ $bake_failed = 1 ] && collect_debug
elif [ "$BAKE" != 1 ]; then
  PH[bake]=skipped
fi

failed=0; { [ $upgrade_failed = 1 ] || [ "${PH[smoke_1]:-failed}" != passed ] || [ $bake_failed = 1 ]; } && failed=1

# ----------------------------------------------------------------------------------------------- 6. rollback
if [ $failed = 0 ]; then
  log "[6/6] smoke after the bake"
  if EDGE_URL=$EDGE scripts/k8s/smoke.sh >"$RUN/smoke-2.log" 2>&1; then PH[smoke_2]=passed; else
    PH[smoke_2]=failed; failed=1; FAIL_REASON="smoke failed after the bake"; DETECT_REASON="smoke after bake"; DETECT_S=$(since_up); collect_debug
  fi
  cp .run/k8s/smoke.json "$RUN/smoke-2.json" 2>/dev/null || true
fi
[ -n "${K6_PID:-}" ] && { kill -INT "$K6_PID" 2>/dev/null; wait "$K6_PID" 2>/dev/null; }

if [ $failed = 0 ]; then
  RESULT=success
  annotate "deployed $VERSION to $ENV: smoke and bake passed" deploy "$ENV" "$VERSION" success
  finish 0
fi

changed=$(jq -nc --argjson b "$BEFORE" --argjson a "$AFTER" '[$a | to_entries[] | select(($b[.key].rev // 0) < .value.rev and ($b[.key].rev // 0) > 0) | {name: .key, ns: .value.ns, to: $b[.key].rev}]')
if [ "$changed" = "[]" ]; then
  RESULT=failed; FAIL_REASON="${FAIL_REASON}; nothing to roll back (no release changed revision, or the first deploy)"
  annotate "deploy $VERSION to $ENV FAILED, nothing to roll back" deploy "$ENV" "$VERSION" failed
  finish 2
fi
log "[6/6] ROLLBACK: $FAIL_REASON"
annotate "rollback of $VERSION on $ENV: $FAIL_REASON" rollback "$ENV" "$VERSION"
rb0=$(ms); rpids=(); : >"$RUN/rollback.log"
for r in $(jq -r '.[] | "\(.name):\(.ns):\(.to)"' <<<"$changed"); do
  IFS=: read -r name ns to <<<"$r"
  log "  helm rollback $name -> revision $to"
  helm --kube-context "$KCTX" rollback "$name" "$to" -n "$ns" --wait --timeout 300s >>"$RUN/rollback.log" 2>&1 &
  rpids+=($!)
done
rb_failed=0; for p in "${rpids[@]}"; do wait "$p" || rb_failed=1; done
ROLLBACK_S=$(( ( $(ms) - rb0 ) / 1000 ))
if [ $rb_failed = 1 ]; then
  RESULT=rollback_failed; FAIL_REASON="$FAIL_REASON; helm rollback failed (see $RUN/rollback.log)"; tail -20 "$RUN/rollback.log" >&2; collect_debug; finish 2
fi
log "  rolled back in ${ROLLBACK_S} s; smoke again"
if EDGE_URL=$EDGE scripts/k8s/smoke.sh >"$RUN/smoke-after-rollback.log" 2>&1; then
  PH[smoke_after_rollback]=passed; RESULT=rolled_back
  cp .run/k8s/smoke.json "$RUN/smoke-after-rollback.json" 2>/dev/null || true
  annotate "rolled back $VERSION on $ENV in ${ROLLBACK_S} s, smoke passes" rollback "$ENV" "$VERSION" success
  finish 1
fi
PH[smoke_after_rollback]=failed; RESULT=rollback_failed; FAIL_REASON="$FAIL_REASON; smoke still fails after the rollback"
cp .run/k8s/smoke.json "$RUN/smoke-after-rollback.json" 2>/dev/null || true
collect_debug; finish 2
