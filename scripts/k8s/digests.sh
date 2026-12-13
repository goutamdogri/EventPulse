#!/usr/bin/env bash
# Stage 7 step 7b: the digest of every image of deploy/docker/images.json at one tag, as one-line JSON
# {name: "sha256:..."} on stdout (deploys pin digests: scripts/k8s/deploy.sh, the CD workflow).
#
#   scripts/k8s/digests.sh <registry> <tag>        e.g. ghcr.io/owner sha-0123456789ab | localhost:5005 sha-...
#   scripts/k8s/digests.sh --file <digests.json>   normalise a digests file ({name: "<ref>@sha256:..."}, CI's
#                                                  image-digests artifact) to {name: "sha256:..."}
# A digest is the sha256 of the raw manifest (or index, when pushed with provenance) the registry serves, read with
# `docker buildx imagetools inspect --raw` (registry credentials: docker login). Exit 1 when an image is missing.
set -euo pipefail
cd "$(dirname "$0")/../.."
if [ "${1:-}" = --file ]; then
  f=${2:?digests file}; [ -f "$f" ] || { echo "digests file $f not found" >&2; exit 1; }
  jq -ce 'with_entries(.value |= (capture("(?<d>sha256:[0-9a-f]{64})$").d))' "$f"
  exit
fi
reg=${1:?registry}; tag=${2:?tag}
out='{}'
for n in $(jq -r '.images[].name' deploy/docker/images.json); do
  raw=$(docker buildx imagetools inspect --raw "$reg/eventpulse/$n:$tag" 2>/dev/null) && [ -n "$raw" ] \
    || { echo "$reg/eventpulse/$n:$tag not found" >&2; exit 1; }
  out=$(jq -c --arg n "$n" --arg d "sha256:$(printf '%s' "$raw" | sha256sum | cut -d' ' -f1)" '.[$n] = $d' <<<"$out")
done
echo "$out"
