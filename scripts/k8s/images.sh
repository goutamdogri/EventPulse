#!/usr/bin/env bash
# Stage 7 step 1a (make images): builds every image of deploy/docker/images.json from deploy/docker/Dockerfile.node
# with buildx, sharing one BuildKit cache (pnpm store and metadata as cache mounts, layers by content).
#
#   scripts/k8s/images.sh                    every image
#   scripts/k8s/images.sh ingest-api notifier   only these
#   PUSH=1 REGISTRY=ghcr.io/me scripts/k8s/images.sh   also push (CI, step 7a); without PUSH the images are --load'ed
#   NO_CACHE=1                               ignore the build cache (the cold-build measurement)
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
CREATED=$(date -u +%Y-%m-%dT%H:%M:%SZ)
SOURCE=$(git remote get-url origin 2>/dev/null | sed -E 's#^git@([^:]+):#https://\1/#; s#\.git$##' || echo unknown)
OUT=.run/images; mkdir -p "$OUT"

mapfile -t ALL < <(jq -r '.images[].name' "$LIST")
WANT=("$@"); [ ${#WANT[@]} -gt 0 ] || WANT=("${ALL[@]}")
for n in "${WANT[@]}"; do printf '%s\n' "${ALL[@]}" | grep -qx "$n" || { echo "unknown image \"$n\" (deploy/docker/images.json)"; exit 2; }; done

# compressed size in MB: what a registry stores, close to the sum of the gzip'd layers
size_mb() { docker save "$1" | gzip -1 | wc -c | awk '{printf "%.1f", $1 / 1048576}'; }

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
        -t "$ref:$TAG" -t "$ref:local")
  [ "${NO_CACHE:-0}" = 1 ] && args+=(--no-cache)
  if [ "${PUSH:-0}" = 1 ]; then args+=(--push); else args+=(--load); fi
  if ! docker "${args[@]}" . >"$OUT/$n.build.log" 2>&1; then
    echo "build of $n FAILED, see $OUT/$n.build.log"; tail -20 "$OUT/$n.build.log"; exit 1
  fi
  secs=$(( $(date +%s) - start ))
  if [ "${PUSH:-0}" = 1 ]; then size=-; user=-; else size=$(size_mb "$ref:$TAG"); user=$(docker image inspect -f '{{.Config.User}}' "$ref:$TAG"); fi
  printf '%-18s %-10s %-12s %-8s %s\n' "$n" "$size" "$user" "$secs" "$ref:$TAG" | tee -a "$OUT/last-build.tsv"
done
echo "built ${#WANT[@]} image(s) in $(( $(date +%s) - total_start )) s (tag $TAG; also :local)"
