#!/usr/bin/env bash
# Stage 7 step 3b (make k8s-up): the whole system on the local k3d cluster, from nothing, with one command.
#   tools -> cluster (3a) -> images (make images, cached) -> push to the k3d registry -> namespaces -> secrets ->
#   helmfile apply (operators, observability, data plane, setup Jobs, services; each waits for the previous) ->
#   smoke test. Prints the URLs and the time. Idempotent: run it again to upgrade in place (only changes apply).
#   SKIP_IMAGES=1 reuses the images already pushed for this tag; ENV=ci for the CI sizing. EP_IMAGE_REGISTRY /
#   EP_IMAGE_TAG / EP_IMAGE_DIGESTS: another registry, tag and digests (CD, step 7b: GHCR, pinned by digest).
set -euo pipefail
cd "$(dirname "$0")/../.."
export LOG_TAG=k8s-up
# shellcheck source=scripts/k8s/lib.sh
. scripts/k8s/lib.sh
ENV=${ENV:-local}
HF=(helmfile -f deploy/helmfile.yaml.gotmpl -e "$ENV" --kube-context "$KCTX")
t0=$(now_s)
step() { log "[$1] $2 (+$(( $(now_s) - t0 )) s)"; }

step 1/7 "tools"
for t in docker k3d kubectl helm helmfile jq openssl; do command -v "$t" >/dev/null || die "$t missing: make tools-install"; done
helm plugin list 2>/dev/null | awk 'NR>1{print $1}' | grep -qx diff || die "helm-diff missing: make tools-install PLUGINS=1"

step 2/7 "cluster"
scripts/k8s/cluster-up.sh
# Upstream images (data plane, operators, observability): pulled ONCE on the host and copied into every node, instead of
# each node downloading each one (3x the bytes, one at a time per node: a first install on a slow link otherwise runs
# past the Deployments' 10-minute progress deadline). The list is what the rendered manifests use (not our own images).
if [ ! -f ".run/k8s/seeded-$CLUSTER" ]; then
  # + deploy/k3d/seed-images.txt: images no manifest names in an `image:` field (Strimzi's Kafka image is in its
  # operator's environment)
  mapfile -t seed < <({ "${HF[@]}" template 2>/dev/null | grep -oE '^\s*image: *"?[^" ]+' | sed -E 's/^\s*image: *"?//'; \
    grep -vE '^\s*(#|$)' deploy/k3d/seed-images.txt; } | grep -v "^$REGISTRY_IN_CLUSTER/" | grep -v '/eventpulse/' | sort -u)
  log "seeding ${#seed[@]} upstream image(s): pull once on the host, copy into the nodes"
  for i in "${seed[@]}"; do docker image inspect "$i" >/dev/null 2>&1 || docker pull -q "$i" >/dev/null 2>&1 || log "  pull failed: $i (the nodes will pull it)"; done
  mapfile -t have < <(for i in "${seed[@]}"; do docker image inspect "$i" >/dev/null 2>&1 && echo "$i"; done)
  # k3d's default import mode (a helper container writes the archive and imports it on every node). Not a pipe into
  # `ctr images import -`, and not `-m direct`: both left nodes without the images on 2026-12-06 (silently).
  k3d image import -c "$CLUSTER" "${have[@]}" >/dev/null 2>&1 || log "  image import failed: the nodes will pull them"
  mkdir -p .run/k8s && touch ".run/k8s/seeded-$CLUSTER"
fi

export EP_IMAGE_TAG=${EP_IMAGE_TAG:-$(image_tag)}
step 3/7 "images :$EP_IMAGE_TAG"
if [ "${SKIP_IMAGES:-0}" != 1 ]; then
  scripts/k8s/images.sh >/dev/null
  TAG=$EP_IMAGE_TAG scripts/k8s/push-images.sh
fi

step 4/7 "namespaces, quotas"
"${HF[@]}" -l name=ep-cluster apply --suppress-diff >/dev/null

step 5/7 "secrets"
scripts/k8s/secrets.sh

step 6/7 "helmfile apply ($ENV)"
"${HF[@]}" apply --suppress-diff --skip-diff-on-install

step 7/7 "smoke"
smoke=0; scripts/k8s/smoke.sh || smoke=$?

cat >&2 <<MSG
[k8s-up] done in $(( $(now_s) - t0 )) s, images :$EP_IMAGE_TAG, smoke $([ $smoke = 0 ] && echo passed || echo FAILED)
  Grafana       http://localhost:13000   (admin; password: kubectl --context $KCTX -n ep-observability get secret ep-grafana-admin -o jsonpath='{.data.admin-password}' | base64 -d)
  Prometheus    http://localhost:19090
  Alertmanager  http://localhost:19093
  Envoy (edge)  http://localhost:18080   (POST /v1/events, GET /v1/events, /v1/aggregates, /v1/freshness, /v1/admin)
  status        make k8s-status          stop: make k8s-down
MSG
exit $smoke
