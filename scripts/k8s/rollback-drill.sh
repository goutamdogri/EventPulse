#!/usr/bin/env bash
# Stage 7 step 7b (S7-F7, Test plan "deploy a deliberately bad version"; make rollback-drill MODE=<mode>|all):
# deploy a deliberately bad ingest-api under load through scripts/k8s/deploy.sh, and measure how long the pipeline
# takes to notice (the stalled rollout, the smoke or the bake) and to roll back. Needs the running system (make k8s-up).
#
#   crashloop   exits at start              expected: never takes traffic; the rollout stalls, rollback
#   notready    /readyz never true          expected: never takes traffic; the rollout stalls, rollback
#   slow        +80 ms per ingest request   expected: the bake's latency check fails, rollback
#   errors      5% of ingest requests 500   expected: the bake's error check fails, rollback
#   leak        2 KB kept per request       expected: ESCAPES a 3-minute bake (the deploy succeeds); the drill
#                                           then rolls it back itself. Documented, used later by experiment I7.
#
# The bad image is built from the same source (deploy/docker/Dockerfile.node, target `bad`, BAD_MODE build arg),
# tagged <current tag>-bad-<mode>, and pushed only to the k3d registry. Only the ingest-api release changes.
# "Never takes traffic" is checked with k6: no failed request through the edge during the whole drill.
# detect_s counts from the upgrade start. Results: docs/generated/rollback-drill.json (target: rollback < 120 s locally); runs: .run/k8s/rollback-drill/.
# Knobs: ROLLOUT_TIMEOUT_S (default 150: a stalled rollout fails in 2.5 min), BAKE_S (180), LOAD_RPS (20),
# SKIP_BUILD=1 (reuse a bad image already pushed), ROLLBACK_TARGET_S (120).
set -uo pipefail
cd "$(dirname "$0")/../.." || exit 1
export LOG_TAG=rollback-drill
# shellcheck source=scripts/k8s/lib.sh
. scripts/k8s/lib.sh
MODE=${MODE:-all}
ALL=(crashloop notready slow errors leak)
[ "$MODE" = all ] && MODES=("${ALL[@]}") || MODES=("$MODE")
for m in "${MODES[@]}"; do printf '%s\n' "${ALL[@]}" | grep -qx "$m" || die "MODE must be one of ${ALL[*]} or all"; done
TARGET=${ROLLBACK_TARGET_S:-120}
OUT=docs/generated/rollback-drill.json
DIR=.run/k8s/rollback-drill; mkdir -p "$DIR"
k get deploy ingest-api -n ep-app >/dev/null 2>&1 || die "ingest-api is not deployed in $KCTX: make k8s-up first"

# the version running now: every release stays on it, only ingest-api gets the bad build
image=$(k get deploy ingest-api -n ep-app -o jsonpath='{.spec.template.spec.containers[0].image}')
CURRENT=$(sed -E 's/@sha256:.*$//; s/.*://' <<<"$image")
case "$CURRENT" in *-bad-*) die "ingest-api runs a bad build ($CURRENT): roll it back first (helm rollback ingest-api -n ep-app)";; esac
log "current version: $CURRENT (from $image)"

expect() { case $1 in crashloop|notready) echo "rolled_back:rollout";; slow|errors) echo "rolled_back:bake";; leak) echo "success:escaped";; esac; }

results='{}'; fails=0
for m in "${MODES[@]}"; do
  bad=$CURRENT-bad-$m
  log "=== $m: $bad"
  if [ "${SKIP_BUILD:-0}" != 1 ]; then
    log "  build + push (ingest-api only)"
    # the tag images.sh gives is the WORKING TREE's; the drill wants the running version's name for clarity, so it
    # retags the build before the push
    BAD_MODE=$m scripts/k8s/images.sh ingest-api >"$DIR/$m-build.log" 2>&1 || { tail -20 "$DIR/$m-build.log"; die "build of the $m image failed"; }
    built=$(awk 'NR>1 {print $NF}' .run/images/last-build.tsv | tail -1)
    docker tag "$built" "$REGISTRY_HOST/eventpulse/ingest-api:$bad"
    docker push -q "$REGISTRY_HOST/eventpulse/ingest-api:$bad" >/dev/null || die "push of $bad failed"
  fi
  run=$DIR/$m
  rm -rf "$run"
  ENV=${ENV:-local} VERSION=$CURRENT SELECTOR="-l name=ingest-api" SET_IMAGE="ingest-api=$bad" RUN_DIR=$run RECORD=0 \
    ROLLOUT_TIMEOUT_S=${ROLLOUT_TIMEOUT_S:-150} NOTREADY_S=${NOTREADY_S:-45} BAKE_S=${BAKE_S:-180} \
    LOG_TAG="drill/$m" scripts/k8s/deploy.sh
  rc=$?
  d=$run/deploy.json
  [ -f "$d" ] || { log "  no $d: deploy.sh failed before it wrote a record (rc $rc)"; fails=$((fails + 1)); continue; }
  result=$(jq -r .result "$d"); detected=$(jq -r '.detected.reason // ""' "$d")
  self_rb=
  if [ "$result" = success ]; then
    # the leak escaped the bake (as expected for leak): the drill rolls ingest-api back itself, and times it
    to=$(jq -r '."ingest-api".rev' "$run/releases-before.json")
    t=$(date +%s%3N)
    helm --kube-context "$KCTX" rollback ingest-api "$to" -n ep-app --wait --timeout 300s >"$run/drill-rollback.log" 2>&1 || log "  WARN: the drill's own rollback failed"
    self_rb=$(( ($(date +%s%3N) - t) / 1000 ))
  fi
  k6_failed=$(jq -r '.failed // empty' "$run/k6-summary.json" 2>/dev/null); k6_total=$(jq -r '.requests // empty' "$run/k6-summary.json" 2>/dev/null)
  heap=$(jq -c '.ingest_heap_at_end // null' "$run/bake.json" 2>/dev/null || echo null)
  want=$(expect "$m"); want_result=${want%%:*}; want_by=${want#*:}
  case "$want_by" in
    rollout) by_ok=$([[ $detected == rollout:* || $detected == "helm upgrade failed" ]] && echo 1 || echo 0) ;;
    bake) by_ok=$([[ $detected == bake* || $detected == smoke* ]] && echo 1 || echo 0) ;;
    escaped) by_ok=1 ;;
  esac
  rb=$(jq -r '.rollback_s // empty' "$d"); [ -n "$self_rb" ] && rb=$self_rb
  pass=1
  [ "$result" = "$want_result" ] && [ "$by_ok" = 1 ] || pass=0
  [ -n "$rb" ] && [ "$rb" -le "$TARGET" ] || pass=0
  # crashloop / notready must never take traffic: no failed request through the edge
  if [ "$want_by" = rollout ] && [ -n "$k6_failed" ] && [ "$k6_failed" != 0 ]; then pass=0; fi
  [ $pass = 1 ] || fails=$((fails + 1))
  results=$(jq -c --arg m "$m" --arg bad "$bad" --arg want "$want" --arg result "$result" --arg det "$detected" \
    --arg dets "$(jq -r '.detected.seconds_after_upgrade_start // empty' "$d")" --arg rb "$rb" --arg self "${self_rb:-}" \
    --arg kf "${k6_failed:-}" --arg kt "${k6_total:-}" --argjson heap "$heap" --argjson pass "$([ $pass = 1 ] && echo true || echo false)" \
    --arg fail "$(jq -r '.failure // ""' "$d")" --arg run "$run" \
    '.[$m] = {image_tag: $bad, expected: $want, result: $result, detected_by: (if $det == "" then null else $det end),
      detect_s: ($dets | tonumber? // null), failure: (if $fail == "" then null else $fail end),
      rollback_s: ($rb | tonumber? // null), rolled_back_by: (if $self != "" then "drill (escaped the bake)" else "deploy.sh" end),
      k6_requests: ($kt | tonumber? // null), k6_failed: ($kf | tonumber? // null), ingest_heap_at_end: $heap, pass: $pass, run_dir: $run}' <<<"$results")
  log "  $m: result $result, detected by '${detected:-nothing}', rollback ${rb:-?} s, k6 failed ${k6_failed:-?}/${k6_total:-?}: $([ $pass = 1 ] && echo PASS || echo FAIL)"
done

prev='{}'; [ -f "$OUT" ] && prev=$(jq -c '.modes // {}' "$OUT")
jq -n --argjson prev "$prev" --argjson new "$results" --arg at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" --arg base "$CURRENT" --argjson target "$TARGET" \
  '{_doc: "S7 step 7b: make rollback-drill MODE=<mode>|all (scripts/k8s/rollback-drill.sh). A bad ingest-api build deployed under load through scripts/k8s/deploy.sh; detect_s = seconds from the upgrade start to the failed check (rollout watcher, smoke or bake); rollback_s = helm rollback until every pod is Ready. Local k3d on one laptop: cloud numbers differ (Appendix A).",
    target_rollback_s: $target, updated_at: $at, base_version: $base, modes: ($prev + $new)}' >"$OUT"
log "$(( ${#MODES[@]} - fails ))/${#MODES[@]} mode(s) as expected; $OUT"
[ $fails = 0 ]
