#!/usr/bin/env bash
# Stage 7 step 3a (make k8s-cluster-up): the local k3d cluster from deploy/k3d/cluster.yaml (1 server + 2 agents,
# zones z1-z3, registry k3d-ep-registry.localhost:5005). Idempotent: an existing cluster is started if stopped, else
# left alone. Refuses while the compose stack runs (the laptop cannot hold both: docs/design/deployment.md); FORCE=1
# overrides. Prints the time it took.
set -euo pipefail
cd "$(dirname "$0")/../.."
export LOG_TAG=cluster-up
# shellcheck source=scripts/k8s/lib.sh
. scripts/k8s/lib.sh
t0=$(now_s)
for t in docker k3d kubectl jq; do command -v "$t" >/dev/null || die "$t missing: make tools-install"; done
# Three k3s nodes share the host's inotify limits (per user: root in every node). At the default 128 instances a node's
# containerd fails to start its CRI plugin ("failed to create fsnotify watcher: too many open files") once enough pods
# run, and the node stays NotReady. Found on 2026-12-06 after a reboot. Raise them once on the host:
#   sudo sysctl -w fs.inotify.max_user_instances=1024 fs.inotify.max_user_watches=524288
#   printf 'fs.inotify.max_user_instances=1024\nfs.inotify.max_user_watches=524288\n' | sudo tee /etc/sysctl.d/99-k3d.conf
inst=$(sysctl -n fs.inotify.max_user_instances 2>/dev/null || echo 0); watches=$(sysctl -n fs.inotify.max_user_watches 2>/dev/null || echo 0)
if [ "$inst" -lt 512 ] || [ "$watches" -lt 262144 ]; then
  die "inotify limits too low for 3 k3s nodes (max_user_instances=$inst, max_user_watches=$watches; need >= 512 / 262144): sudo sysctl -w fs.inotify.max_user_instances=1024 fs.inotify.max_user_watches=524288 (persist: /etc/sysctl.d/99-k3d.conf)"
fi

if cluster_exists; then
  stopped=$(k3d cluster list -o json | jq -r --arg n "$CLUSTER" '.[] | select(.name == $n) | (.serversCount - .serversRunning) + (.agentsCount - .agentsRunning)')
  if [ "$stopped" != 0 ]; then log "cluster $CLUSTER exists, $stopped node(s) stopped: starting"; k3d cluster start "$CLUSTER" >/dev/null
  else log "cluster $CLUSTER is running: nothing to do"; fi
else
  if [ "${FORCE:-0}" != 1 ] && docker ps --format '{{.Names}}' | grep -qE '^ep-'; then
    die "compose containers (ep-*) are running: make down && make infra-down first (RAM budget), or FORCE=1"
  fi
  log "creating cluster $CLUSTER (deploy/k3d/cluster.yaml)"
  # K3D_ARGS: extra flags, e.g. CD's --registry-config with GHCR credentials for the nodes (step 7b)
  read -ra extra <<<"${K3D_ARGS:-}"
  k3d cluster create --config deploy/k3d/cluster.yaml "${extra[@]}"
fi
k wait --for=condition=Ready nodes --all --timeout=180s >/dev/null
log "nodes: $(k get nodes -L topology.kubernetes.io/zone --no-headers | awk '{printf "%s(%s) ", $1, $NF}')"
log "cluster ready in $(( $(now_s) - t0 )) s (context $KCTX, registry $REGISTRY_IN_CLUSTER)"
