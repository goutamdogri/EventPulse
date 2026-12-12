#!/usr/bin/env bash
# Stage 7 step 1a (make images-check): every image of deploy/docker/images.json (its :local tag, or TAG=sha-...)
#   1. within its compressed size budget (budgetMB)
#   2. runs as a non-root user (Config.User set, not root / 0)
#   3. starts with a read-only root filesystem, a /tmp tmpfs, all capabilities dropped and no new privileges (the
#      pod securityContext of step 3b), with smoke.args, and prints smoke.expect (its config validation or usage
#      message) and no permission error (EACCES / EROFS / EPERM / permission denied / read-only file system), and
#      exits with smoke.exit when given (78: a service with an empty environment, step 1b)
# Exit 1 on any failure. Only the named images with arguments: scripts/k8s/images-check.sh ingest-api
set -uo pipefail
cd "$(dirname "$0")/../.." || exit 1

LIST=deploy/docker/images.json
TAG=${TAG:-local}
PREFIX=${REGISTRY:+$REGISTRY/}
mapfile -t ALL < <(jq -r '.images[].name' "$LIST")
WANT=("$@"); [ ${#WANT[@]} -gt 0 ] || WANT=("${ALL[@]}")
fail=0

printf '%-18s %-14s %-12s %-10s %s\n' image size/budget user readonly result
for n in "${WANT[@]}"; do
  ref=${PREFIX}eventpulse/$n:$TAG
  spec=$(jq -c --arg n "$n" '.images[] | select(.name == $n)' "$LIST")
  [ -n "$spec" ] || { echo "unknown image $n"; fail=1; continue; }
  if ! docker image inspect "$ref" >/dev/null 2>&1; then
    printf '%-18s %s\n' "$n" "MISSING ($ref: make images)"; fail=1; continue
  fi
  budget=$(jq -r '.budgetMB' <<<"$spec")
  expect=$(jq -r '.smoke.expect' <<<"$spec")
  mapfile -t sargs < <(jq -r '.smoke.args[]' <<<"$spec")
  problems=()

  size=$(docker save "$ref" | gzip -1 | wc -c | awk '{printf "%.1f", $1 / 1048576}')
  awk -v s="$size" -v b="$budget" 'BEGIN { exit !(s <= b) }' || problems+=("over budget")

  user=$(docker image inspect -f '{{.Config.User}}' "$ref")
  case "${user%%:*}" in ''|root|0) problems+=("runs as root"); ;; esac

  # A server keeps running when its config is valid enough (webhook-sim): stop it after 8 s, its output decides.
  want_exit=$(jq -r '.smoke.exit // empty' <<<"$spec")
  out=$(timeout -k 2 8 docker run --rm --read-only --tmpfs /tmp:rw,noexec,nosuid,size=16m \
          --cap-drop ALL --security-opt no-new-privileges --network none "$ref" "${sargs[@]}" 2>&1)
  rc=$?
  ro=ok
  if [ -n "$want_exit" ] && [ "$rc" != "$want_exit" ]; then problems+=("exit code $rc, want $want_exit"); fi
  if grep -qiE 'EACCES|EROFS|EPERM|permission denied|read-only file system' <<<"$out"; then ro=FAIL; problems+=("needs a writable path or a privilege"); fi
  if ! grep -qE "$expect" <<<"$out"; then ro=FAIL; problems+=("start output does not match /$expect/: $(head -c 300 <<<"$out" | tr '\n' ' ')"); fi

  if [ ${#problems[@]} -eq 0 ]; then result=ok; else result="FAIL: $(IFS=';'; echo "${problems[*]}")"; fail=1; fi
  printf '%-18s %-14s %-12s %-10s %s\n' "$n" "$size/$budget" "$user" "$ro" "$result"
done
if [ "$fail" = 0 ]; then echo "all images ok"; else echo "image checks FAILED"; fi
exit "$fail"
