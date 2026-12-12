#!/usr/bin/env bash
# Stage 7 step 7a (CI job `terraform`, make terraform-check): every Terraform root and module under deploy/terraform,
# without cloud credentials:
#   1. terraform fmt -check (recursive)
#   2. terraform init -backend=false + validate in every directory that holds *.tf
#   3. tflint (--recursive, its own .tflint.hcl when present)
#   4. terraform test where a tests/ directory exists (mock AWS provider: no credentials, nothing created)
#   5. trivy config on deploy/terraform: no CRITICAL misconfiguration
#   6. policy: no NAT gateway, no EKS cluster (ADR 0033: cost), no k3s API open to the internet in a tfvars file
#   7. cost controls (step 8b): the budget cap Lambda's unit tests, the lifecycle scripts' bats tests (fake AWS CLI)
# `terraform plan` against the real backend is
# a separate CI step that runs only when cloud credentials exist (see .github/workflows/ci.yml).
set -uo pipefail
cd "$(dirname "$0")/../.." || exit 1
TF=deploy/terraform
log() { printf '[terraform-check] %s\n' "$*"; }
if [ ! -d "$TF" ] || [ -z "$(find "$TF" -name '*.tf' -print -quit)" ]; then
  log "no Terraform under $TF yet (step 8a): nothing to check"; exit 0
fi
fail=0
export TF_IN_AUTOMATION=1 TF_INPUT=0
# one download of each provider for every directory (the AWS provider is hundreds of MB)
export TF_PLUGIN_CACHE_DIR=${TF_PLUGIN_CACHE_DIR:-$HOME/.terraform.d/plugin-cache}
mkdir -p "$TF_PLUGIN_CACHE_DIR"

log "1/7 fmt"
terraform fmt -check -recursive -diff "$TF" || { log "FAIL fmt (run: terraform fmt -recursive $TF)"; fail=1; }

log "2/7 init -backend=false + validate"
mapfile -t dirs < <(find "$TF" -name '*.tf' -not -path '*/.terraform/*' -printf '%h\n' | sort -u)
for d in "${dirs[@]}"; do
  if ! out=$(terraform -chdir="$d" init -backend=false -input=false -no-color 2>&1); then log "FAIL init $d"; echo "$out" | tail -20; fail=1; continue; fi
  if out=$(terraform -chdir="$d" validate -no-color 2>&1); then log "  ok  $d"; else log "FAIL validate $d"; echo "$out"; fail=1; fi
done

log "3/7 tflint"
cfg=(); [ -f "$TF/.tflint.hcl" ] && cfg=(--config "$PWD/$TF/.tflint.hcl")
tflint --chdir="$TF" --init "${cfg[@]}" >/dev/null || { log "FAIL tflint --init"; fail=1; }
tflint --chdir="$TF" --recursive "${cfg[@]}" --format compact || { log "FAIL tflint"; fail=1; }

log "4/7 terraform test (mock providers)"
mapfile -t tdirs < <(find "$TF" -type d -name tests -not -path '*/.terraform/*' -printf '%h\n' | sort -u)
[ ${#tdirs[@]} -gt 0 ] || log "  no tests/ directory"
for d in "${tdirs[@]}"; do
  if terraform -chdir="$d" test -no-color; then log "  ok  $d"; else log "FAIL test $d"; fail=1; fi
done

log "5/7 trivy config: no CRITICAL"
trivy config --quiet --severity CRITICAL --exit-code 1 "$TF" || { log "FAIL trivy config"; fail=1; }

log "6/7 policy (ADR 0033)"
if hits=$(grep -rnE 'resource\s+"(aws_nat_gateway|aws_eks_cluster)"' "$TF" --include='*.tf'); then
  log "FAIL policy: a NAT gateway or EKS cluster (ADR 0033 chose neither):"; echo "$hits"; fail=1
fi
if hits=$(grep -rnE 'operator_cidrs\s*=.*0\.0\.0\.0/0' "$TF" --include='*.tfvars'); then
  log "FAIL policy: the Kubernetes API opened to the internet:"; echo "$hits"; fail=1
fi

log "7/7 cost controls: budget Lambda unit tests, scripts/cloud bats tests"
(cd "$TF/modules/budget/lambda" && python3 -B -m unittest -q test_stop_tagged) || { log "FAIL budget Lambda unit tests"; fail=1; }
bats scripts/cloud/tests || { log "FAIL scripts/cloud bats tests"; fail=1; }

[ $fail = 0 ] && log "PASSED" || log "FAILED"
exit $fail
