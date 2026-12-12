#!/usr/bin/env bash
# Stage 7 step 1a (make images): builds every image of deploy/docker/images.json from deploy/docker/Dockerfile.node
# with buildx, sharing one BuildKit cache (pnpm store and metadata as cache mounts, layers by content).
#
#   scripts/k8s/images.sh                    every image
#   scripts/k8s/images.sh ingest-api notifier   only these
#   PUSH=1 REGISTRY=ghcr.io/me scripts/k8s/images.sh   also push (CI, step 7a); without PUSH the images are --load'ed
#   NO_CACHE=1                               ignore the build cache (the cold-build measurement)
# CI (step 7a):
#   CACHE_FROM=... CACHE_TO=...              extra buildx cache (CI: type=gha,scope=<image>; ,mode=max on CACHE_TO)
#   LOCAL_TAG=0                              no :local tag (a registry gets only the immutable sha- tag)
#   PROVENANCE=1                             with PUSH=1: a SLSA provenance attestation pushed with the image
# Rollback drill (step 7b):
#   BAD_MODE=crashloop|notready|slow|errors|leak   the Dockerfile's `bad` target: the tag gets -bad-<mode>, no :local
#                                            tag, and a push goes only to the local k3d registry (never a release)
# Digests of pushed images go to .run/images/digests.json ({name: "<ref>@sha256:..."}): deploys reference digests.
#
# Tags: <prefix>eventpulse/<name>:sha-<git short sha>[-dirty-<diff hash>] (dirty = uncommitted changes in the tree) and
# <prefix>eventpulse/<name>:local (what deploy/compose/docker-compose.apps.yml runs). Prints image, compressed size,
# user and build time; the same table goes to .run/images/last-build.tsv.
set -euo pipefail
cd "$(dirname "$0")/../.."

LIST=deploy/docker/images.json
PREFIX=${REGISTRY:+$REGISTRY/}
SHA=$(git rev-parse --short=12 HEAD)
# dirty = uncommitted changes to tracked files; the tag then also carries a hash of that diff, so two builds of two
# different dirty trees never share a tag (Kubernetes would not roll pods to a rebuilt image under the same tag)
DIRTY=; if [ -n "$(git status --porcelain --untracked-files=no)" ]; then DIRTY=-dirty-$(git diff HEAD | sha256sum | cut -c1-8); fi
TAG=sha-$SHA$DIRTY
BAD_MODE=${BAD_MODE:-}
if [ -n "$BAD_MODE" ]; then
  case "$BAD_MODE" in crashloop|notready|slow|errors|leak) ;; *) echo "BAD_MODE must be crashloop|notready|slow|errors|leak"; exit 2 ;; esac
  case "${REGISTRY:-}" in ""|localhost:5005|k3d-ep-registry.localhost:5005) ;; *) echo "BAD_MODE builds go only to the local k3d registry, not $REGISTRY"; exit 2 ;; esac
  TAG=$TAG-bad-$BAD_MODE; LOCAL_TAG=0
fi
CREATED=$(date -u +%Y-%m-%dT%H:%M:%SZ)
SOURCE=$(git remote get-url origin 2>/dev/null | sed -E 's#^git@([^:]+):#https://\1/#; s#\.git$##' || echo unknown)
OUT=.run/images; mkdir -p "$OUT"

mapfile -t ALL < <(jq -r '.images[].name' "$LIST")
WANT=("$@"); [ ${#WANT[@]} -gt 0 ] || WANT=("${ALL[@]}")
for n in "${WANT[@]}"; do printf '%s\n' "${ALL[@]}" | grep -qx "$n" || { echo "unknown image \"$n\" (deploy/docker/images.json)"; exit 2; }; done

# compressed size in MB: what a registry stores, close to the sum of the gzip'd layers
size_mb() { docker save "$1" | gzip -1 | wc -c | awk '{printf "%.1f", $1 / 1048576}'; }

DIGESTS=$OUT/digests.json
[ "${PUSH:-0}" = 1 ] && { [ -f "$DIGESTS" ] || echo '{}' >"$DIGESTS"; }
printf '%-18s %-10s %-12s %-8s %s\n' image size_MB user build_s tag | tee "$OUT/last-build.tsv"
total_start=$(date +%s)
for n in "${WANT[@]}"; do
  path=$(jq -r --arg n "$n" '.images[] | select(.name == $n) | .path' "$LIST")
  entry=$(jq -r --arg n "$n" '.images[] | select(.name == $n) | .entry' "$LIST")
  ref=${PREFIX}eventpulse/$n
  start=$(date +%s)
  args=(buildx build -f deploy/docker/Dockerfile.node
        --build-arg "SERVICE=$path" --build-arg "ENTRY=$entry"
        --build-arg "VERSION=$TAG" --build-arg "REVISION=$SHA$DIRTY" --build-arg "CREATED=$CREATED" --build-arg "SOURCE=$SOURCE"
        -t "$ref:$TAG" --metadata-file "$OUT/$n.metadata.json")
  [ "${LOCAL_TAG:-1}" = 1 ] && args+=(-t "$ref:local")
  [ -n "$BAD_MODE" ] && args+=(--target bad --build-arg "BAD_MODE=$BAD_MODE")
  [ "${NO_CACHE:-0}" = 1 ] && args+=(--no-cache)
  [ -n "${CACHE_FROM:-}" ] && args+=(--cache-from "$CACHE_FROM")
  [ -n "${CACHE_TO:-}" ] && args+=(--cache-to "$CACHE_TO")
  if [ "${PUSH:-0}" = 1 ]; then
    args+=(--push)
    if [ "${PROVENANCE:-0}" = 1 ]; then args+=(--provenance=mode=max); else args+=(--provenance=false); fi
  else
    args+=(--load)
  fi
  if ! docker "${args[@]}" . >"$OUT/$n.build.log" 2>&1; then
    echo "build of $n FAILED, see $OUT/$n.build.log"; tail -20 "$OUT/$n.build.log"; exit 1
  fi
  secs=$(( $(date +%s) - start ))
  if [ "${PUSH:-0}" = 1 ]; then
    size=-; user=-
    digest=$(jq -r '."containerimage.digest" // empty' "$OUT/$n.metadata.json")
    [ -n "$digest" ] || { echo "push of $n: no digest in $OUT/$n.metadata.json"; exit 1; }
    jq --arg n "$n" --arg d "$ref@$digest" '.[$n] = $d' "$DIGESTS" >"$DIGESTS.tmp" && mv "$DIGESTS.tmp" "$DIGESTS"
  else size=$(size_mb "$ref:$TAG"); user=$(docker image inspect -f '{{.Config.User}}' "$ref:$TAG"); fi
  printf '%-18s %-10s %-12s %-8s %s\n' "$n" "$size" "$user" "$secs" "$ref:$TAG" | tee -a "$OUT/last-build.tsv"
done
echo "built ${#WANT[@]} image(s) in $(( $(date +%s) - total_start )) s (tag $TAG$([ "${LOCAL_TAG:-1}" = 1 ] && echo "; also :local"))"
