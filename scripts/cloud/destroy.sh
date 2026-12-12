#!/usr/bin/env bash
# Stage 7 step 8b.2 (make cloud-down, S7-F3): ONE command destroys a cloud environment and proves nothing is left.
#
#   1. pre-destroy cleanup of what the CLUSTER created (Terraform never saw it): helmfile destroy, Services of type
#      LoadBalancer deleted and waited for, every PVC and the app namespaces deleted and the EBS CSI volumes waited
#      for (otherwise they outlive the cluster and bill on)
#   2. terraform destroy (retried once: AWS dependency errors are often transient)
#   3. volumes the CSI driver left behind anyway (cluster unreachable, timeout): deleted when "available" AND tagged
#      project=eventpulse, env=<env> (and session=<id> when known) - never anything else
#   4. scripts/cloud/leak-check.sh: the exit code is the leak check's. Never "done" with leaks.
#
#   CLOUD_ENV=cloud-test|demo   AUTO_APPROVE=1 (no prompt: CI, auto-destroy)   SKIP_CLUSTER_CLEANUP=1 (cluster gone)
#   VOLUME_TIMEOUT_S=600   RUNNER_ACCESS=1 (CI: open the API to this runner for the cleanup; the workflow closes it)
set -euo pipefail
cd "$(dirname "$0")/../.."
export LOG_TAG=cloud-down
# shellcheck source=scripts/cloud/lib.sh
. scripts/cloud/lib.sh
need terraform aws jq
account_id >/dev/null
tf_init

resources=$(tf_resource_count)
session=$(tf_out session); expires_at=$(tf_out expires_at)
[ -n "$session" ] || session=$( [ -f "$RUN/session.json" ] && jq -r '.session // empty' "$RUN/session.json" || true)
log "env=$CLOUD_ENV session=${session:-?} resources in state: $resources"
if [ "${AUTO_APPROVE:-0}" != 1 ] && [ "$resources" -gt 0 ]; then
  [ -t 0 ] || die "not a terminal: set AUTO_APPROVE=1"
  read -r -p "DESTROY $CLOUD_ENV (session ${session:-?}) and every volume of it? [y/N] " a; [ "$a" = y ] || [ "$a" = Y ] || die "cancelled"
fi
t0=$(now_s)

# 1. what the cluster created ---------------------------------------------------------------------------------------
cleaned=skipped
if [ "$resources" -gt 0 ] && [ "${SKIP_CLUSTER_CLEANUP:-0}" != 1 ]; then
  need kubectl helmfile helm
  [ "${RUNNER_ACCESS:-0}" != 1 ] || scripts/cloud/runner-access.sh open || log "WARN: could not open the API to this runner"
  { [ -s "$KUBECONFIG_FILE" ] && k get --raw /readyz >/dev/null 2>&1; } || fetch_kubeconfig 60 || true
  if k get --raw /readyz >/dev/null 2>&1; then
    export KUBECONFIG=$KUBECONFIG_FILE EP_KUBE_CONTEXT=$KUBE_CONTEXT
    log "helmfile destroy"
    helmfile -f deploy/helmfile.yaml.gotmpl -e "$CLOUD_ENV" --kube-context "$KUBE_CONTEXT" destroy >"$RUN/helmfile-destroy.log" 2>&1 ||
      log "WARN: helmfile destroy failed ($RUN/helmfile-destroy.log); deleting what is left directly"
    k get svc -A -o json | jq -r '.items[] | select(.spec.type == "LoadBalancer") | "\(.metadata.namespace) \(.metadata.name)"' |
      while read -r ns n; do log "delete Service $ns/$n (type LoadBalancer)"; k -n "$ns" delete svc "$n" --wait=true --timeout=300s || true; done
    log "delete every PVC and the app namespaces; wait for the EBS CSI driver to delete the volumes"
    k delete pvc --all -A --wait=false >/dev/null 2>&1 || true
    for ns in ep-app ep-data ep-observability ep-system; do k delete namespace "$ns" --wait=false --ignore-not-found >/dev/null 2>&1 || true; done
    deadline=$(( $(now_s) + ${VOLUME_TIMEOUT_S:-600} ))
    while :; do
      left=$(k get pv -o json 2>/dev/null | jq '[.items[] | select(.spec.csi.driver == "ebs.csi.aws.com")] | length' || echo 0)
      lbs=$(k get svc -A -o json 2>/dev/null | jq '[.items[] | select(.spec.type == "LoadBalancer")] | length' || echo 0)
      [ "$left" -eq 0 ] && [ "$lbs" -eq 0 ] && { cleaned="done"; break; }
      [ "$(now_s)" -lt "$deadline" ] || { log "WARN: $left EBS volume(s), $lbs load balancer(s) still there after ${VOLUME_TIMEOUT_S:-600} s: step 3 and the leak check handle them"; cleaned=timeout; break; }
      sleep 10
    done
    log "cluster cleanup: $cleaned"
  else
    log "WARN: the cluster is not reachable: no in-cluster cleanup (step 3 and the leak check cover the volumes)"; cleaned=unreachable
  fi
fi

# 2. terraform destroy ----------------------------------------------------------------------------------------------
if [ "$resources" -gt 0 ]; then
  mapfile -t vars < <(session_vars "${session:-destroy}" "${expires_at:-$(iso_now)}" '["203.0.113.0/32"]')
  ok=0
  for try in 1 2; do
    if tf destroy -input=false -no-color -auto-approve "${vars[@]}" >"$RUN/destroy-$try.log" 2>&1; then ok=1; break; fi
    log "WARN: terraform destroy attempt $try failed ($RUN/destroy-$try.log)"; tail -15 "$RUN/destroy-$try.log" >&2; sleep 30
  done
  [ "$ok" = 1 ] || log "ERROR: terraform destroy failed twice: resources remain (the leak check lists them)"
  log "terraform destroy: $([ "$ok" = 1 ] && echo "done" || echo FAILED) in $(( $(now_s) - t0 )) s"
fi

# 3. volumes the CSI driver left ------------------------------------------------------------------------------------
filters=("Name=status,Values=available" "Name=tag:project,Values=eventpulse" "Name=tag:env,Values=$CLOUD_ENV")
[ -z "$session" ] || [ "$CLOUD_ENV" = demo ] || filters+=("Name=tag:session,Values=$session")
awsr ec2 describe-volumes --filters "${filters[@]}" --query 'Volumes[].VolumeId' --output json 2>/dev/null | jq -r '.[]?' |
  while read -r v; do log "delete leftover volume $v (available, tagged $CLOUD_ENV${session:+ session $session})"; awsr ec2 delete-volume --volume-id "$v" || true; done

# 4. leak check -----------------------------------------------------------------------------------------------------
rc=0; SESSION=$session scripts/cloud/leak-check.sh || rc=$?
if [ -f "$RUN/session.json" ]; then
  jq --arg at "$(iso_now)" --arg c "$cleaned" --argjson rc "$rc" \
    '. + {status: (if $rc == 0 then "destroyed" else "leaks" end), destroyed_at: $at, cluster_cleanup: $c, leak_check: (if $rc == 0 then "clean" else "leaks" end)}' \
    "$RUN/session.json" >"$RUN/session.json.tmp" && mv "$RUN/session.json.tmp" "$RUN/session.json"
fi
[ "${ok:-1}" = 1 ] || exit 1
case $rc in
  0) log "DONE: $CLOUD_ENV destroyed, leak check clean ($(( ($(now_s) - t0) / 60 )) min). Cost report tomorrow: make cloud-cost-report SESSION=${session:-?}" ;;
  1) die "$CLOUD_ENV destroyed but resources LEAKED (listed above): delete them, then make cloud-leak-check" ;;
  *) die "the leak check could not run: $CLOUD_ENV is NOT proven clean" ;;
esac
