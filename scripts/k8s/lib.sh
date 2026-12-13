#!/usr/bin/env bash
# Shared by the Stage 7 cluster scripts (scripts/k8s/*.sh): the pinned tools on PATH, the cluster's kube context,
# small helpers. Every kubectl / helm call names the context explicitly, so a script never touches another cluster.
# shellcheck disable=SC2034
export PATH="${MISE_DATA_DIR:-$HOME/.local/share/mise}/shims:$PATH"
CLUSTER=${EP_CLUSTER:-eventpulse}
KCTX=${EP_KUBE_CONTEXT:-k3d-$CLUSTER}
REGISTRY_HOST=localhost:5005                     # the k3d registry as the host sees it (push)
REGISTRY_IN_CLUSTER=k3d-ep-registry.localhost:5005  # the same registry as the nodes see it (pull)
k() { kubectl --context "$KCTX" "$@"; }
log() { printf '[%s] %s\n' "${LOG_TAG:-k8s}" "$*" >&2; }
die() { log "ERROR: $*"; exit 1; }
now_s() { date +%s; }
cluster_exists() { k3d cluster list -o json 2>/dev/null | jq -e --arg n "$CLUSTER" 'any(.[]; .name == $n)' >/dev/null; }
image_tag() { # the tag make images gives the working tree (scripts/k8s/images.sh)
  local dirty=; [ -n "$(git status --porcelain --untracked-files=no)" ] && dirty=-dirty-$(git diff HEAD | sha256sum | cut -c1-8)
  echo "sha-$(git rev-parse --short=12 HEAD)$dirty"
}
