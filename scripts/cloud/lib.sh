#!/usr/bin/env bash
# Shared by scripts/cloud/*.sh (Stage 7 step 8b, S7-F3): the cloud environments' lifecycle. Every AWS call names the
# region; every Terraform call names the environment's directory; every kubectl / helmfile call names the context.
#
#   CLOUD_ENV=cloud-test|demo  (default cloud-test)    AWS_REGION (default ap-south-1)
#   TF_STATE_BUCKET            backend bucket when envs/<env>/backend.hcl is absent (CI)
#   BUDGET_NAME                the account budget create.sh requires (default eventpulse-monthly)
# shellcheck disable=SC2034
export PATH="${MISE_DATA_DIR:-$HOME/.local/share/mise}/shims:$PATH"
# the script tests (scripts/cloud/tests) put fake aws / terraform / kubectl / helmfile in front of everything
[ -z "${CLOUD_FAKE_BIN:-}" ] || export PATH="$CLOUD_FAKE_BIN:$PATH"
CLOUD_ENV=${CLOUD_ENV:-cloud-test}
case $CLOUD_ENV in cloud-test | demo) ;; *) echo "CLOUD_ENV must be cloud-test or demo, not '$CLOUD_ENV'" >&2; exit 2 ;; esac
REGION=${AWS_REGION:-ap-south-1}
TF_ROOT=${TF_ROOT:-deploy/terraform}
TF_DIR=$TF_ROOT/envs/$CLOUD_ENV
RUN=${CLOUD_RUN_DIR:-.run/cloud/$CLOUD_ENV}
COST_DIR=${COST_DIR:-docs/generated/cost}
KUBE_CONTEXT=eventpulse-$CLOUD_ENV
KUBECONFIG_FILE=${CLOUD_KUBECONFIG:-$HOME/.kube/eventpulse-$CLOUD_ENV.yaml}
mkdir -p "$RUN"

log() { printf '[%s] %s\n' "${LOG_TAG:-cloud}" "$*" >&2; }
die() { log "ERROR: $*"; exit 1; }
need() { for t in "$@"; do command -v "$t" >/dev/null || die "$t missing (make tools-install; the AWS CLI v2 for aws)"; done; }
awsr() { aws --region "$REGION" "$@"; }
tf() { terraform -chdir="$TF_DIR" "$@"; }
k() { KUBECONFIG=$KUBECONFIG_FILE kubectl --context "$KUBE_CONTEXT" "$@"; }
now_s() { date +%s; }
iso_now() { date -u +%Y-%m-%dT%H:%M:%SZ; }
# a committed report never carries the account id: ARNs are masked
mask_account() { sed -E 's/(arn:aws[a-z-]*:[a-z0-9-]+:[a-z0-9-]*:)[0-9]{12}:/\1<account>:/g; s/\b[0-9]{12}\b/<account>/g'; }

account_id() { aws sts get-caller-identity --query Account --output text 2>/dev/null || die "no AWS credentials (aws sts get-caller-identity failed): aws sso login / aws configure"; }

tf_init() {
  local args=(init -input=false -no-color)
  if [ -f "$TF_DIR/backend.hcl" ]; then args+=(-backend-config=backend.hcl)
  elif [ -n "${TF_STATE_BUCKET:-}" ]; then args+=(-backend-config="bucket=$TF_STATE_BUCKET" -backend-config="region=$REGION")
  else die "no backend: copy $TF_DIR/backend.hcl.example to backend.hcl (deploy/terraform/bootstrap/README.md) or set TF_STATE_BUCKET"; fi
  tf "${args[@]}" >"$RUN/init.log" 2>&1 || { tail -20 "$RUN/init.log" >&2; die "terraform init failed ($RUN/init.log)"; }
}

# resources in the environment's state (0 = nothing exists)
tf_resource_count() { tf state list 2>/dev/null | grep -vc '^data\.' || true; }
tf_out() { tf output -json 2>/dev/null | jq -r --arg k "$1" '.[$k].value // empty | if type == "string" then . else tojson end'; }

# the Terraform variables a session needs; owner comes from *.auto.tfvars or OWNER
session_vars() { # session expires_at operator_cidrs_json
  local v=()
  if [ "$CLOUD_ENV" = cloud-test ]; then v+=(-var "session=$1" -var "expires_at=$2"); fi
  v+=(-var "operator_cidrs=$3" -var "region=$REGION")
  [ -n "${OWNER:-}" ] && v+=(-var "owner=$OWNER")
  printf '%s\n' "${v[@]}"
}

operator_cidrs() {
  if [ -n "${OPERATOR_CIDRS:-}" ]; then jq -cn --arg c "$OPERATOR_CIDRS" '$c | split(",")'; return; fi
  local ip; ip=$(curl -fsS --max-time 10 https://checkip.amazonaws.com | tr -d '[:space:]') || die "cannot find this machine's public address: set OPERATOR_CIDRS=a.b.c.d/32"
  [[ $ip =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "unexpected public address '$ip': set OPERATOR_CIDRS"
  jq -cn --arg c "$ip/32" '[$c]'
}

# the kubeconfig the server wrote to SSM ("pending" until k3s is up)
fetch_kubeconfig() { # timeout_s
  local param deadline v; param=$(tf_out kubeconfig_parameter); [ -n "$param" ] || die "no kubeconfig_parameter output: is $CLOUD_ENV applied?"
  deadline=$(( $(now_s) + ${1:-900} ))
  while :; do
    v=$(awsr ssm get-parameter --with-decryption --name "$param" --query Parameter.Value --output text 2>/dev/null || true)
    if [ -n "$v" ] && [ "$v" != pending ]; then
      mkdir -p "$(dirname "$KUBECONFIG_FILE")"; (umask 077; printf '%s\n' "$v" >"$KUBECONFIG_FILE"); return 0
    fi
    [ "$(now_s)" -lt "$deadline" ] || return 1
    sleep 15
  done
}
