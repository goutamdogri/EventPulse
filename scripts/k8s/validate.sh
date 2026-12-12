#!/usr/bin/env bash
# Stage 7 steps 3a / 3b (make k8s-validate): every chart and every environment, without a cluster.
#   1. helm lint (values.schema.json: a typo in values fails) and helm unittest (guardrails) of every local chart
#   2. helmfile template of local, ci, cloud-test, demo -> kubeconform, strict, with the JSON schemas of every CRD the
#      manifests use (Strimzi, Prometheus Operator, KEDA: extracted from the pinned charts into .run/k8s/schemas)
#   3. trivy config on the rendered manifests of our own charts: no CRITICAL misconfiguration
#   4. no secret in the repo's deploy/ tree (trivy secret scan)
#   5. the settings a zero-downtime rollout needs, on every rendered environment (step 9: tools/rollout-audit
#      config check: maxUnavailable 0, preStop vs DNS propagation, grace, readiness, PDB, keep-alive, retries, quota)
# Writes .run/k8s/validate/<env>.yaml (the rendered environments).
set -euo pipefail
cd "$(dirname "$0")/../.."
export LOG_TAG=validate
# shellcheck source=scripts/k8s/lib.sh
. scripts/k8s/lib.sh
OUT=.run/k8s/validate; SCHEMAS=.run/k8s/schemas; mkdir -p "$OUT" "$SCHEMAS"
K8S_VERSION=1.37.2
fail=0
charts=(deploy/helm/ep-cluster deploy/helm/ep-data deploy/helm/ep-observability deploy/helm/ep-jobs)
for d in deploy/helm/*/; do [ -f "$d/Chart.yaml" ] && grep -q 'name: ep-service$' "$d/Chart.yaml" 2>/dev/null && charts+=("${d%/}"); done

log "1/5 helm lint + unittest (${#charts[@]} charts)"
for c in "${charts[@]}"; do
  grep -q '^dependencies:' "$c/Chart.yaml" && { helm dependency build "$c" >/dev/null 2>&1 || { log "FAIL dependency build $c"; fail=1; continue; }; }
  helm lint "$c" --quiet >/dev/null 2>"$OUT/lint.err" || { log "FAIL lint $c"; grep -v 'symbolic link' "$OUT/lint.err" >&2; fail=1; }
  if [ -d "$c/tests" ]; then
    out=$(helm unittest "$c" 2>&1 | grep -v 'symbolic link') || { log "FAIL unittest $c"; echo "$out" | grep -E 'FAIL|Error|- ' >&2; fail=1; }
    printf '  %-34s %s\n' "$c" "$(grep -oE 'Tests: +[0-9]+ passed[^\n]*' <<<"$out" | head -1)"
  fi
done

log "2/5 CRD schemas (pinned charts) + helmfile template x 4 environments -> kubeconform"
if [ ! -f "$SCHEMAS/.done" ]; then
  tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
  helm template s strimzi/strimzi-kafka-operator --version 1.3.1 --include-crds >"$tmp/crds.yaml" 2>/dev/null
  helm template k kedacore/keda --version 2.21.1 --include-crds >>"$tmp/crds.yaml" 2>/dev/null
  helm template p prometheus-community/kube-prometheus-stack --version 93.6.1 --include-crds >>"$tmp/crds.yaml" 2>/dev/null
  python3 - "$tmp/crds.yaml" "$SCHEMAS" <<'PY'
import json, os, sys, yaml
yaml.SafeLoader.add_constructor('tag:yaml.org,2002:value', lambda l, n: l.construct_scalar(n))  # a bare '=' in a CRD
src, out = sys.argv[1], sys.argv[2]
n = 0
for doc in yaml.safe_load_all(open(src)):
    if not doc or doc.get("kind") != "CustomResourceDefinition": continue
    g, kind = doc["spec"]["group"], doc["spec"]["names"]["kind"].lower()
    for v in doc["spec"]["versions"]:
        s = v.get("schema", {}).get("openAPIV3Schema")
        if not s: continue
        os.makedirs(f"{out}/{g}", exist_ok=True)
        json.dump(s, open(f"{out}/{g}/{kind}_{v['name']}.json", "w"))
        n += 1
print(f"  {n} CRD schemas", file=sys.stderr)
PY
  touch "$SCHEMAS/.done"
fi
for env in local ci cloud-test demo; do
  if ! EP_IMAGE_TAG=sha-validate helmfile -f deploy/helmfile.yaml.gotmpl -e "$env" template --skip-deps >"$OUT/$env.yaml" 2>"$OUT/$env.err"; then
    log "FAIL helmfile template $env"; grep -v 'symbolic link' "$OUT/$env.err" | tail -20 >&2; fail=1; continue
  fi
  res=$(kubeconform -strict -summary -kubernetes-version "$K8S_VERSION" -skip CustomResourceDefinition -schema-location default \
        -schema-location "$SCHEMAS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json" "$OUT/$env.yaml" 2>&1) || { fail=1; echo "$res" | grep -v '^Summary' | head -20 >&2; }
  printf '  %-11s %s\n' "$env" "$(grep '^Summary' <<<"$res")"
done

log "3/5 trivy config (our charts, rendered for local and cloud-test): no CRITICAL"
mkdir -p "$OUT/ours"
for env in local cloud-test; do
  python3 - "$OUT/$env.yaml" "$OUT/ours/$env" <<'PY'
import os, sys, yaml
yaml.SafeLoader.add_constructor('tag:yaml.org,2002:value', lambda l, n: l.construct_scalar(n))
src, out = sys.argv[1], sys.argv[2]
os.makedirs(out, exist_ok=True)
ours = ("ep-", "ingest-api", "query-api", "admin-api", "outbox-relay", "sink-clickhouse", "processor", "rule-engine", "notifier", "partition-maint", "tenant-migrator", "webhook-sim")
i = 0
for doc in yaml.safe_load_all(open(src)):
    if not doc: continue
    chart = (doc.get("metadata", {}).get("labels") or {}).get("helm.sh/chart", "")
    part = (doc.get("metadata", {}).get("labels") or {}).get("app.kubernetes.io/part-of", "")
    if part == "eventpulse" or chart.startswith(ours):
        i += 1
        yaml.safe_dump(doc, open(f"{out}/{i:03d}-{doc['kind']}.yaml", "w"))
PY
done
if ! trivy config --quiet --severity CRITICAL --exit-code 1 "$OUT/ours" >"$OUT/trivy-config.txt" 2>&1; then log "FAIL trivy config"; cat "$OUT/trivy-config.txt" >&2; fail=1
else log "  no CRITICAL misconfiguration ($(find "$OUT/ours" -name '*.yaml' | wc -l) manifests)"; fi

log "4/5 no secrets in deploy/"
if ! trivy fs --quiet --scanners secret --exit-code 1 deploy/ >"$OUT/trivy-secrets.txt" 2>&1; then log "FAIL secret found"; cat "$OUT/trivy-secrets.txt" >&2; fail=1
else log "  none"; fi

log "5/5 rollout settings (tools/rollout-audit config check) x 4 environments"
node tools/rollout-audit/src/config-check-cli.ts local ci cloud-test demo || { log "FAIL rollout settings"; fail=1; }

[ $fail = 0 ] && log "PASSED" || log "FAILED"
exit $fail
