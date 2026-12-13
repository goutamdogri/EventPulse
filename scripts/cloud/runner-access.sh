#!/usr/bin/env bash
# Stage 7 step 8b: let THIS machine (a GitHub runner) reach a cloud environment for one job, then take it back.
# The k3s API (6443) and the edge (30080) are open only to operator_cidrs / edge_cidrs; a hosted runner has a new
# address every run. `open` adds two ingress rules for <runner ip>/32 to the nodes' security group
# (eventpulse-<env>-nodes), tagged eventpulse:runner=<RUN_ID>; `close` (run it with if: always()) removes every rule
# with that tag. Terraform manages its own rules one by one, so these neither count as drift nor block a destroy.
#
#   scripts/cloud/runner-access.sh open|close     CLOUD_ENV  AWS_REGION  RUN_ID (default GITHUB_RUN_ID)
set -euo pipefail
cd "$(dirname "$0")/../.."
export LOG_TAG=runner-access
# shellcheck source=scripts/cloud/lib.sh
. scripts/cloud/lib.sh
need aws jq curl
RUN_ID=${RUN_ID:-${GITHUB_RUN_ID:-manual-$(date -u +%Y%m%d%H%M%S)}}
sg=$(awsr ec2 describe-security-groups --output json --filters "Name=group-name,Values=eventpulse-$CLOUD_ENV-nodes" \
  Name=tag:project,Values=eventpulse --query 'SecurityGroups[0].GroupId' | jq -r '. // empty')

case ${1:-} in
  open)
    [ -n "$sg" ] || die "no security group eventpulse-$CLOUD_ENV-nodes in $REGION: is $CLOUD_ENV up?"
    ip=$(curl -fsS --max-time 10 https://checkip.amazonaws.com | tr -d '[:space:]')
    [[ $ip =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "cannot find this machine's public address"
    perms=$(jq -cn --arg c "$ip/32" --arg d "CI runner $RUN_ID" \
      '[6443, 30080] | map({IpProtocol: "tcp", FromPort: ., ToPort: ., IpRanges: [{CidrIp: $c, Description: $d}]})')
    awsr ec2 authorize-security-group-ingress --group-id "$sg" --ip-permissions "$perms" \
      --tag-specifications "ResourceType=security-group-rule,Tags=[{Key=eventpulse:runner,Value=$RUN_ID},{Key=project,Value=eventpulse},{Key=env,Value=$CLOUD_ENV}]" >/dev/null
    log "opened 6443 and 30080 of $sg to $ip/32 (run $RUN_ID)"
    ;;
  close)
    [ -n "$sg" ] || { log "no security group: nothing to close"; exit 0; }
    mapfile -t ids < <(awsr ec2 describe-security-group-rules --output json --filters "Name=group-id,Values=$sg" \
      "Name=tag:eventpulse:runner,Values=$RUN_ID" --query 'SecurityGroupRules[].SecurityGroupRuleId' | jq -r '.[]?')
    [ ${#ids[@]} -gt 0 ] || { log "no rule of run $RUN_ID"; exit 0; }
    awsr ec2 revoke-security-group-ingress --group-id "$sg" --security-group-rule-ids "${ids[@]}" >/dev/null
    log "closed ${#ids[@]} rule(s) of run $RUN_ID on $sg"
    ;;
  *) die "usage: $0 open|close" ;;
esac
