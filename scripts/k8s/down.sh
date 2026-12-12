#!/usr/bin/env bash
# Stage 7 step 3b (make k8s-down): delete the local cluster, its volumes and the registry container. Afterwards no
# k3d cluster or registry container is left (checked).
set -euo pipefail
cd "$(dirname "$0")/../.."
export LOG_TAG=k8s-down
# shellcheck source=scripts/k8s/lib.sh
. scripts/k8s/lib.sh
if cluster_exists; then k3d cluster delete "$CLUSTER"; else log "no cluster $CLUSTER"; fi
rm -f ".run/k8s/seeded-$CLUSTER"
if docker ps -a --format '{{.Names}}' | grep -qx k3d-ep-registry.localhost; then docker rm -f k3d-ep-registry.localhost >/dev/null; fi
left=$(docker ps -a --format '{{.Names}}' | grep -E "^k3d-($CLUSTER|ep-registry)" || true)
[ -z "$left" ] || die "still there: $left"
log "cluster $CLUSTER and registry deleted"
