#!/usr/bin/env bash
# Stage 7 step 3b (make k8s-up): the whole system on the local k3d cluster, from nothing, with one command.
#   tools -> cluster (3a) -> images (make images, cached) -> push to the k3d registry -> namespaces -> secrets ->
#   helmfile apply (operators, observability, data plane, setup Jobs, services; each waits for the previous) ->
#   smoke test. Prints the URLs and the time. Idempotent: run it again to upgrade in place (only changes apply).
#   SKIP_IMAGES=1 reuses the images already pushed for this tag; ENV=ci for the CI sizing.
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
# the data plane images compose already pulled: copy them into the nodes once (much faster than 3 downloads each)
if [ ! -f ".run/k8s/seeded-$CLUSTER" ]; then
  mapfile -t seed < <(grep -vE '^\s*(#|$)' deploy/k3d/seed-images.txt | while read -r i; do docker image inspect "$i" >/dev/null 2>&1 && echo "$i"; done)
  # into every node's containerd directly (k3d image import left some nodes without the images on 2026-12-06)
  if [ ${#seed[@]} -gt 0 ]; then
    log "seeding ${#seed[@]} local image(s) into the nodes"
    for node in $(k3d node list -o json | jq -r --arg c "$CLUSTER" '.[] | select(.runtimeLabels["k3d.cluster"] == $c and (.role == "server" or .role == "agent")) | .name'); do
      docker save "${seed[@]}" | docker exec -i "$node" ctr -n k8s.io images import - >/dev/null 2>&1 || log "  import into $node failed: it will pull them"
    done
  fi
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
  Envoy (edge)  http://localhost:18080   (step 5; until then: kubectl --context $KCTX -n ep-app port-forward svc/ingest-api 8000)
  status        make k8s-status          stop: make k8s-down
MSG
exit $smoke
