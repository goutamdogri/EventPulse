#!/usr/bin/env bash
# Stage 7 step 0 (make tools-install): installs the repo toolchain for the current user, without sudo.
# The pins live in mise.toml (checksums in mise.lock); this script only covers what `mise install` cannot do alone:
#   1. mise itself, when missing: the pinned release binary into ~/.local/bin, checked against its SHASUMS256.txt
#   2. `mise install --locked`: every tool in mise.toml, downloaded from the URL and checked against the SHA-256 in mise.lock
#   3. chart-testing's default config (chart_schema.yaml, lintconf.yaml) into ~/.ct, where ct looks for it
#   4. the docker buildx CLI plugin (a Docker plugin, not a tool on PATH), when `docker buildx` is missing
#   5. PLUGINS=1: the Helm plugins helm-diff and helm-unittest (used from step 3b)
set -euo pipefail
cd "$(dirname "$0")/.."

MISE_VERSION=2026.11.14    # bump: pick a release >= ~2 weeks old
BUILDX_VERSION=0.29.1
BIN_DIR=${BIN_DIR:-$HOME/.local/bin}
PLUGIN_DIR=${DOCKER_CONFIG:-$HOME/.docker}/cli-plugins
GH=https://github.com
TMP=$(mktemp -d); trap 'rm -rf "$TMP"' EXIT
[ "$(uname -s)-$(uname -m)" = "Linux-x86_64" ] || { echo "only Linux x86_64 is supported"; exit 1; }

# fetch URL FILE SUMS_URL: download FILE; its SHA-256 must be the one SUMS_URL lists for that exact file name.
fetch() {
  local url=$1 out=$2 sums=$3 name=${1##*/} want got
  curl -fsSL --retry 3 -o "$out" "$url"
  want=$(curl -fsSL --retry 3 "$sums" | awk -v n="$name" '{f=$2; sub(/^[*.]?\/?/, "", f)} f==n {print $1; exit}')
  got=$(sha256sum "$out" | awk '{print $1}')
  [ -n "$want" ] || { echo "  no checksum for $name in $sums"; exit 1; }
  [ "$want" = "$got" ] || { echo "  CHECKSUM MISMATCH for $name: want $want got $got"; exit 1; }
}

if ! command -v mise >/dev/null 2>&1; then
  echo "  mise: installing $MISE_VERSION into $BIN_DIR"
  mkdir -p "$BIN_DIR"
  f=mise-v$MISE_VERSION-linux-x64
  fetch "$GH/jdx/mise/releases/download/v$MISE_VERSION/$f" "$TMP/$f" "$GH/jdx/mise/releases/download/v$MISE_VERSION/SHASUMS256.txt"
  install -m 0755 "$TMP/$f" "$BIN_DIR/mise"
  export PATH="$BIN_DIR:$PATH"
  echo "  add to ~/.bashrc: eval \"\$(mise activate bash)\""
else
  echo "  mise: $(mise --version | awk '{print $1}') already installed"
fi

mise trust --quiet "$PWD/mise.toml"
mise install --locked

ct_etc="$(mise where aqua:helm/chart-testing)/etc"
if [ -d "$ct_etc" ]; then mkdir -p "$HOME/.ct"; cp -n "$ct_etc"/* "$HOME/.ct/" 2>/dev/null || true; fi

if docker buildx version >/dev/null 2>&1; then
  echo "  buildx: already installed"
else
  echo "  buildx: installing $BUILDX_VERSION into $PLUGIN_DIR"
  mkdir -p "$PLUGIN_DIR"
  f=buildx-v$BUILDX_VERSION.linux-amd64
  fetch "$GH/docker/buildx/releases/download/v$BUILDX_VERSION/$f" "$TMP/$f" "$GH/docker/buildx/releases/download/v$BUILDX_VERSION/checksums.txt"
  install -m 0755 "$TMP/$f" "$PLUGIN_DIR/docker-buildx"
fi

if [ "${PLUGINS:-0}" = 1 ]; then
  for p in https://github.com/databus23/helm-diff https://github.com/helm-unittest/helm-unittest; do
    name=${p##*/}; name=${name#helm-}
    if mise exec -- helm plugin list 2>/dev/null | awk 'NR>1{print $1}' | grep -qx "$name"; then echo "  helm-$name: already installed"; continue; fi
    echo "  helm-$name: installing"
    # Helm 4 verifies plugin signatures by default; these two publish none yet.
    mise exec -- helm plugin install "$p" --verify=false
  done
fi

echo "done. Check with: make tools-check"
