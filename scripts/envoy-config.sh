#!/usr/bin/env bash
# Stage 7 step 5: render compose's Envoy config from the ONE template (deploy/envoy/envoy.yaml) through the envoy chart
# with deploy/envoy/values-compose.yaml, into .run/envoy/envoy.yaml (mounted by infra/compose/docker-compose.edge.yml).
# VALIDATE=1 also renders the Kubernetes config and runs `envoy --mode validate` on both in the pinned image (CI:
# make envoy-validate).
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH="${MISE_DATA_DIR:-$HOME/.local/share/mise}/shims:$PATH"
OUT=.run/envoy; mkdir -p "$OUT"
IMAGE=$(awk '/^image:/ {print $2}' deploy/helm/envoy/values.yaml)
helm template envoy deploy/helm/envoy -f deploy/envoy/values-compose.yaml --show-only templates/configmap.yaml 2>/dev/null \
  | python3 -c 'import sys, yaml; sys.stdout.write(yaml.safe_load(sys.stdin)["data"]["envoy.yaml"])' > "$OUT/envoy.yaml.new"
mv "$OUT/envoy.yaml.new" "$OUT/envoy.yaml"
echo "rendered $OUT/envoy.yaml"
if [ "${VALIDATE:-0}" = 1 ]; then
  # the Kubernetes rendering too (the chart's own values: headless Services, no test routes)
  helm template envoy deploy/helm/envoy --show-only templates/configmap.yaml 2>/dev/null \
    | python3 -c 'import sys, yaml; sys.stdout.write(yaml.safe_load(sys.stdin)["data"]["envoy.yaml"])' > "$OUT/envoy-k8s.yaml"
  for f in "$OUT/envoy.yaml" "$OUT/envoy-k8s.yaml"; do
    docker run --rm -v "$PWD/$f:/cfg.yaml:ro" "$IMAGE" --mode validate -c /cfg.yaml --log-level warn >/dev/null
    echo "envoy --mode validate: $f OK"
  done
fi
