#!/usr/bin/env bash
# Stage 7 step 8b.2 (make cloud-up, S7-F3): ONE command creates a cloud environment and deploys EventPulse on it.
#
#   1. guards: AWS credentials, the account budget exists (deploy/terraform/envs/account), nothing already up
#   2. terraform apply: a new session id, expires_at = now + HOURS (default 8), the API open to this machine only
#   3. the kubeconfig from SSM (the server writes it when k3s is ready), then every node Ready
#   4. helmfile: ep-cluster, the Secrets (scripts/k8s/secrets.sh, generated in the cluster), everything else
#   5. smoke through the edge (scripts/k8s/smoke.sh, EDGE_URL = Envoy's NodePort)
#   6. the hourly estimate (AWS Price List + current spot prices) and the auto-destroy deadline
#
#   CLOUD_ENV=cloud-test|demo   HOURS=8   SESSION=<id>   OPERATOR_CIDRS=a.b.c.d/32[,...]   OWNER=<handle>
#   EP_IMAGE_TAG=sha-<12 hex> (default: HEAD's, which CI pushed to GHCR)   SKIP_DEPLOY=1 (infrastructure only)
#   AUTO_APPROVE=1 (no confirmation prompt: CI)   RUNNER_ACCESS=1 (CI: open the API and the edge to this runner after
#   the apply, scripts/cloud/runner-access.sh; the workflow closes it)
# Writes $RUN/session.json (read by destroy.sh and cost-report.sh). Destroy: make cloud-down.
set -euo pipefail
cd "$(dirname "$0")/../.."
export LOG_TAG=cloud-up
# shellcheck source=scripts/cloud/lib.sh
. scripts/cloud/lib.sh
need terraform aws jq curl
[ "${SKIP_DEPLOY:-0}" = 1 ] || need kubectl helmfile helm

# 1. guards ---------------------------------------------------------------------------------------------------------
acct=$(account_id)
budget=${BUDGET_NAME:-eventpulse-monthly}
aws budgets describe-budget --account-id "$acct" --budget-name "$budget" >/dev/null 2>&1 ||
  die "the account budget '$budget' does not exist: apply deploy/terraform/envs/account first (its README). No cloud environment without the budget alarms."
log "budget '$budget' exists"
tf_init
if [ "$(tf_resource_count)" -gt 0 ]; then
  die "$CLOUD_ENV already exists (session $(tf_out session), expires $(tf_out expires_at)): make cloud-down first, or use it"
fi

hours=${HOURS:-8}
[[ $hours =~ ^[0-9]+$ ]] && [ "$hours" -ge 1 ] && [ "$hours" -le 24 ] || die "HOURS must be 1..24"
session=${SESSION:-s$(date -u +%Y%m%d-%H%M)}
expires_at=; [ "$CLOUD_ENV" = demo ] || expires_at=$(date -u -d "+${hours} hours" +%Y-%m-%dT%H:%M:%SZ)  # demo: always on
cidrs=$(operator_cidrs)
mapfile -t vars < <(session_vars "$session" "$expires_at" "$cidrs")
log "env=$CLOUD_ENV session=$session expires_at=$expires_at api from $cidrs region=$REGION"
if [ "${AUTO_APPROVE:-0}" != 1 ]; then
  [ -t 0 ] || die "not a terminal: set AUTO_APPROVE=1 to create without the prompt"
  read -r -p "Create $CLOUD_ENV in $REGION (billed until make cloud-down)? [y/N] " a; [ "$a" = y ] || [ "$a" = Y ] || die "cancelled"
fi

# 2. infrastructure -------------------------------------------------------------------------------------------------
t0=$(now_s)
jq -n --arg env "$CLOUD_ENV" --arg s "$session" --arg e "$expires_at" --arg c "$(iso_now)" --arg r "$REGION" \
  '{env: $env, session: $s, expires_at: $e, created_at: $c, region: $r, status: "creating"}' >"$RUN/session.json"
tf apply -input=false -no-color -auto-approve "${vars[@]}" >"$RUN/apply.log" 2>&1 || {
  tail -30 "$RUN/apply.log" >&2
  die "terraform apply failed ($RUN/apply.log). Partially created resources are billed: run make cloud-down"
}
log "applied in $(( $(now_s) - t0 )) s"
[ "${RUNNER_ACCESS:-0}" != 1 ] || scripts/cloud/runner-access.sh open

# 3. cluster --------------------------------------------------------------------------------------------------------
fetch_kubeconfig "${KUBECONFIG_TIMEOUT_S:-900}" || die "the server did not publish a kubeconfig within ${KUBECONFIG_TIMEOUT_S:-900} s (Session Manager: /var/log/eventpulse-k3s.log). make cloud-down to stop paying"
log "kubeconfig: $KUBECONFIG_FILE (context $KUBE_CONTEXT)"
want=$(tf_out expected_nodes); deadline=$(( $(now_s) + ${NODES_TIMEOUT_S:-900} ))
until [ "$(k get nodes --no-headers 2>/dev/null | awk '$2 == "Ready"' | wc -l)" -ge "$want" ]; do
  [ "$(now_s)" -lt "$deadline" ] || { k get nodes -o wide >&2 || true; die "fewer than $want nodes Ready after ${NODES_TIMEOUT_S:-900} s"; }
  sleep 15
done
k get nodes -L eventpulse.io/capacity,topology.kubernetes.io/zone,node.kubernetes.io/instance-type >&2
log "$want nodes Ready, $(( $(now_s) - t0 )) s after start"

# 4 + 5. the system and the smoke -----------------------------------------------------------------------------------
edge=$(tf_out envoy_endpoint)
smoke=skipped
if [ "${SKIP_DEPLOY:-0}" != 1 ]; then
  tag=${EP_IMAGE_TAG:-sha-$(git rev-parse --short=12 HEAD)}
  reg=${EP_IMAGE_REGISTRY:-ghcr.io/goutamdogri}
  # an anonymous pull token answers only for public packages: private ones need a pull secret (not created here)
  if [[ $reg == ghcr.io/* ]] && ! curl -fsS --max-time 10 "https://ghcr.io/token?scope=repository:${reg#ghcr.io/}/ingest-api:pull" >/dev/null 2>&1; then
    log "WARN: $reg/ingest-api is not anonymously pullable: make the GHCR packages public, or pods stay ImagePullBackOff"
  fi
  export EP_IMAGE_TAG=$tag EP_IMAGE_REGISTRY=$reg KUBECONFIG=$KUBECONFIG_FILE EP_KUBE_CONTEXT=$KUBE_CONTEXT
  HF=(helmfile -f deploy/helmfile.yaml.gotmpl -e "$CLOUD_ENV" --kube-context "$KUBE_CONTEXT")
  log "helmfile -e $CLOUD_ENV: ep-cluster, Secrets, the rest (images $reg:$tag)"
  "${HF[@]}" -l name=ep-cluster apply --suppress-diff >"$RUN/helmfile.log" 2>&1 || { tail -30 "$RUN/helmfile.log" >&2; die "helmfile (ep-cluster) failed"; }
  scripts/k8s/secrets.sh >>"$RUN/helmfile.log" 2>&1 || die "secrets failed ($RUN/helmfile.log)"
  "${HF[@]}" apply --suppress-diff --skip-diff-on-install >>"$RUN/helmfile.log" 2>&1 || { tail -40 "$RUN/helmfile.log" >&2; die "helmfile apply failed ($RUN/helmfile.log); the environment is up and billed: fix and rerun helmfile, or make cloud-down"; }
  if EDGE_URL=$edge scripts/k8s/smoke.sh >"$RUN/smoke.log" 2>&1; then smoke=passed; else smoke=failed; fi
  log "smoke $smoke ($RUN/smoke.log)"
fi

# 6. estimate + session record --------------------------------------------------------------------------------------
est=$(scripts/cloud/cost-estimate.sh 2>"$RUN/estimate.log" || echo null)
jq --argjson est "$est" --arg smoke "$smoke" --arg edge "$edge" --arg k "$KUBECONFIG_FILE" --arg up "$(iso_now)" \
  '. + {status: "up", up_at: $up, smoke: $smoke, edge: $edge, kubeconfig: $k, estimate: $est}' "$RUN/session.json" >"$RUN/session.json.tmp" &&
  mv "$RUN/session.json.tmp" "$RUN/session.json"
hourly=$(jq -r '.estimate.hourly_usd // "unknown"' "$RUN/session.json")
cat >&2 <<MSG

  $CLOUD_ENV is up                session $session ($(( ($(now_s) - t0) / 60 )) min)
  edge                            $edge
  kubectl                         KUBECONFIG=$KUBECONFIG_FILE kubectl --context $KUBE_CONTEXT get pods -A
  estimated cost                  \$$hourly per hour (instances, volumes, public IPv4; Cost Explorer has the truth)
  auto-destroy after              ${expires_at:-never (demo)}  (.github/workflows/cloud-env.yml, hourly)
  destroy now                     make cloud-down CLOUD_ENV=$CLOUD_ENV

MSG
[ "$smoke" != failed ] || die "the smoke failed: the environment is up and billed (make cloud-down when done)"
