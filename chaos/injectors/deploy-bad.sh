#!/usr/bin/env bash
# chaos injector deploy-bad (Stage 7 step 10, I7): the step 7b drill's build and deploy of a BAD_MODE ingest-api,
# without the drill's own load and verdict (the chaos runner has both).
#   deploy-bad.sh build    BAD_MODE=$MODE scripts/k8s/images.sh ingest-api, retagged <CURRENT>-bad-<MODE>, pushed to
#                          the k3d registry only (SKIP_BUILD=1: reuse it)
#   deploy-bad.sh deploy   scripts/k8s/deploy.sh at CURRENT with ingest-api=<CURRENT>-bad-<MODE> (rollout watcher,
#                          smoke, bake, automatic rollback); log in .run/chaos/$RUN/deploy-bad.log
set -uo pipefail
cd "$(dirname "$0")/../.." || exit 1
export LOG_TAG=chaos-deploy-bad
# shellcheck source=scripts/k8s/lib.sh
. scripts/k8s/lib.sh
: "${MODE:?}" "${CURRENT:?}" "${RUN:?}"
bad="$CURRENT-bad-$MODE"
dir=.run/chaos/$RUN; mkdir -p "$dir"
case "${1:-}" in
  build)
    [ "${SKIP_BUILD:-0}" = 1 ] && exit 0
    BAD_MODE=$MODE scripts/k8s/images.sh ingest-api >"$dir/deploy-bad-build.log" 2>&1 || { tail -20 "$dir/deploy-bad-build.log"; die "build of the $MODE image failed"; }
    built=$(awk 'NR>1 {print $NF}' .run/images/last-build.tsv | tail -1)
    docker tag "$built" "$REGISTRY_HOST/eventpulse/ingest-api:$bad"
    docker push -q "$REGISTRY_HOST/eventpulse/ingest-api:$bad" >/dev/null || die "push of $bad failed"
    ;;
  deploy)
    ENV=${ENV:-local} VERSION=$CURRENT SELECTOR="-l name=ingest-api" SET_IMAGE="ingest-api=$bad" RUN_DIR="$dir/deploy" RECORD=0 \
      LOAD_RPS=${LOAD_RPS:-5} LOG_TAG="chaos/$MODE" scripts/k8s/deploy.sh >"$dir/deploy-bad.log" 2>&1
    ;;
  *) die "usage: deploy-bad.sh build|deploy" ;;
esac
