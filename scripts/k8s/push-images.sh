#!/usr/bin/env bash
# Stage 7 step 3b: push the images make images built (tag $TAG, default the working tree's sha-<sha>[-dirty]) to the
# k3d registry: localhost:5005 from the host, which the nodes reach as k3d-ep-registry.localhost:5005.
set -euo pipefail
cd "$(dirname "$0")/../.."
export LOG_TAG=push-images
# shellcheck source=scripts/k8s/lib.sh
. scripts/k8s/lib.sh
TAG=${TAG:-$(image_tag)}
mapfile -t NAMES < <(jq -r '.images[].name' deploy/docker/images.json)
[ $# -gt 0 ] && NAMES=("$@")
for n in "${NAMES[@]}"; do
  docker image inspect "eventpulse/$n:$TAG" >/dev/null 2>&1 || die "eventpulse/$n:$TAG not built: make images"
  docker tag "eventpulse/$n:$TAG" "$REGISTRY_HOST/eventpulse/$n:$TAG"
  docker push -q "$REGISTRY_HOST/eventpulse/$n:$TAG" >/dev/null
done
log "pushed ${#NAMES[@]} image(s) :$TAG to $REGISTRY_HOST (pods pull $REGISTRY_IN_CLUSTER)"
