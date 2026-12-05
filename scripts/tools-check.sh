#!/usr/bin/env bash
# Stage 7 step 0 (make tools-check): the repo toolchain is in place. Exit 1 when anything is missing
# (make tools-install fixes it).
#   - every pin in mise.toml is installed (mise ls --current --missing is empty)
#   - what mise does not manage: docker and the buildx plugin (minimum versions below), and the Prometheus image
#     that promtool / amtool run in (make prom-rules-check)
#   - the Helm plugins used from step 3b: reported, not required yet
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1

MIN_DOCKER=27.0.0
MIN_BUILDX=0.20.0
fail=0
ver_ge() { [ "$(printf '%s\n%s\n' "$2" "$1" | sort -V | head -1)" = "$2" ]; }   # A >= B
semver() { grep -oE '[0-9]+\.[0-9]+(\.[0-9]+)?' | head -1; }
row() { printf '  %-26s %-10s %s\n' "$@"; }

echo "Pinned in mise.toml (checksums in mise.lock)"
if ! command -v mise >/dev/null 2>&1; then
  row mise MISSING "run make tools-install"; fail=1
else
  missing=$(mise ls --current --missing --no-header 2>/dev/null | awk '{print $1"@"$2}')
  while read -r tool ver _; do
    if grep -qx "$tool@$ver" <<<"$missing"; then row "$tool" "$ver" MISSING; fail=1; else row "$tool" "$ver" ok; fi
  done < <(mise ls --current --no-header 2>/dev/null)
fi

echo "Not managed by mise"
check_min() { # name min "version command"
  local out v
  out=$(eval "$3" 2>/dev/null) || out=
  v=$(printf '%s' "$out" | semver)
  if [ -z "$v" ]; then row "$1" MISSING "(need >= $2)"; fail=1
  elif ver_ge "$v" "$2"; then row "$1" "$v" "ok (>= $2)"
  else row "$1" "$v" "TOO OLD (need >= $2)"; fail=1; fi
}
check_min docker "$MIN_DOCKER" "docker version --format '{{.Client.Version}}'"
check_min buildx "$MIN_BUILDX" "docker buildx version"
prom_image=$(grep -oE 'prom/prometheus:v[0-9.]+' infra/compose/docker-compose.monitoring.yml | head -1)
if docker image inspect "$prom_image" >/dev/null 2>&1; then row promtool - "ok (in $prom_image)"
else row promtool MISSING "(docker pull $prom_image)"; fail=1; fi
for p in diff unittest; do
  if mise exec -- helm plugin list 2>/dev/null | awk 'NR>1{print $1}' | grep -qx "$p"; then row "helm-$p" - ok
  else row "helm-$p" "not yet" "(step 3b: make tools-install PLUGINS=1)"; fi
done

if [ "$fail" = 0 ]; then echo "all tools ok"; else echo "missing or too old: run make tools-install"; fi
exit "$fail"
