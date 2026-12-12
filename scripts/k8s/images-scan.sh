#!/usr/bin/env bash
# Stage 7 step 1a (make images-scan): trivy on every image of deploy/docker/images.json (its :local tag, or
# TAG=sha-...): vulnerabilities (CRITICAL with a fixed version available) and secrets baked into a layer. Exit 1 on
# any finding that has no accepted exception.
#
# Exceptions: .trivyignore.yaml at the repo root. Each entry names the finding, says why it is accepted and has an
# expired_at date; trivy ignores an expired entry, so an exception cannot outlive its review date silently.
# Reports: .run/images/<name>.trivy.txt. SEVERITY=HIGH,CRITICAL widens the gate for a look around (not the gate).
set -uo pipefail
cd "$(dirname "$0")/../.." || exit 1

LIST=deploy/docker/images.json
TAG=${TAG:-local}
PREFIX=${REGISTRY:+$REGISTRY/}
SEVERITY=${SEVERITY:-CRITICAL}
OUT=.run/images; mkdir -p "$OUT"
mapfile -t ALL < <(jq -r '.images[].name' "$LIST")
WANT=("$@"); [ ${#WANT[@]} -gt 0 ] || WANT=("${ALL[@]}")
fail=0

# One database download for the whole run (the scans below skip the update).
trivy image --download-db-only --quiet || { echo "trivy: vulnerability database download failed"; exit 1; }
for n in "${WANT[@]}"; do
  ref=${PREFIX}eventpulse/$n:$TAG
  if ! docker image inspect "$ref" >/dev/null 2>&1; then echo "  $n: MISSING ($ref: make images)"; fail=1; continue; fi
  if trivy image --quiet --skip-db-update --scanners vuln,secret --severity "$SEVERITY" --ignore-unfixed \
       --ignorefile .trivyignore.yaml --exit-code 1 --format table "$ref" >"$OUT/$n.trivy.txt" 2>&1; then
    echo "  $n: ok"
  else
    echo "  $n: FINDINGS (see $OUT/$n.trivy.txt)"; fail=1
    grep -E '│ (CRITICAL|HIGH) |^Total|Secrets|CVE-' "$OUT/$n.trivy.txt" | head -15 | sed 's/^/      /'
  fi
done
if [ "$fail" = 0 ]; then echo "no $SEVERITY findings without an exception"; else echo "scan FAILED"; fi
exit "$fail"
