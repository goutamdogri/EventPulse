#!/usr/bin/env bash
# Stage 7 step 7a (make images-sbom): an SPDX SBOM of every image of deploy/docker/images.json (its :local tag, or
# TAG=sha-...) with syft (pinned in mise.toml): .run/images/<name>.sbom.spdx.json. CI attaches them to the run as an
# artifact; the vulnerability gate itself is trivy (make images-scan).
set -euo pipefail
cd "$(dirname "$0")/../.."
LIST=deploy/docker/images.json
TAG=${TAG:-local}
PREFIX=${REGISTRY:+$REGISTRY/}
OUT=.run/images; mkdir -p "$OUT"
mapfile -t ALL < <(jq -r '.images[].name' "$LIST")
WANT=("$@"); [ ${#WANT[@]} -gt 0 ] || WANT=("${ALL[@]}")
for n in "${WANT[@]}"; do
  ref=${PREFIX}eventpulse/$n:$TAG
  docker image inspect "$ref" >/dev/null 2>&1 || { echo "  $n: MISSING ($ref: make images)"; exit 1; }
  syft scan --quiet "docker:$ref" -o "spdx-json=$OUT/$n.sbom.spdx.json"
  echo "  $n: $(jq '.packages | length' "$OUT/$n.sbom.spdx.json") packages -> $OUT/$n.sbom.spdx.json"
done
