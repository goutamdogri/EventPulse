#!/usr/bin/env bash
# Stage 7 step 8b.2 (make cloud-leak-check, S7-F3): after a destroy, is anything of the environment still billed?
# Exit 0 = clean, 1 = leaks (listed on stderr and in the report), 2 = the check itself could not run.
#
#   tagged   every resource the Resource Groups Tagging API still knows with project=eventpulse, env=<env> (any
#            session: an older leak counts too), each confirmed to still exist (the API lags behind deletions)
#   by name  IAM roles / instance profiles eventpulse-<env>-*, SSM parameters /eventpulse/<env>/*, log groups
#   sweeps   the usual leakers Terraform never knew about, when they look like ours (project tag, Kubernetes / CSI
#            tags) or carry no tag at all: EBS volumes "available", snapshots, unattached ENIs, unassociated Elastic
#            IPs, load balancers (a Service type LoadBalancer), k8s-* security groups
# Findings may be eventual-consistency noise right after a destroy: a dirty result is re-checked RETRIES times
# (default 3) WAIT_S apart (default 30) before it counts.
#
# Report: docs/generated/cost/leak-check-<session|env-date>.json (account id masked). CLOUD_ENV, SESSION, AWS_REGION.
set -euo pipefail
cd "$(dirname "$0")/../.."
export LOG_TAG=leak-check
# shellcheck source=scripts/cloud/lib.sh
. scripts/cloud/lib.sh
need aws jq
SESSION=${SESSION:-$( [ -f "$RUN/session.json" ] && jq -r '.session // empty' "$RUN/session.json" || true)}
RETRIES=${RETRIES:-3}
WAIT_S=${WAIT_S:-30}
PREFIX=eventpulse-$CLOUD_ENV
F=$RUN/leaks.ndjson

aws sts get-caller-identity >/dev/null 2>&1 || { log "ERROR: no AWS credentials"; exit 2; }

found() { # type id reason
  jq -cn --arg t "$1" --arg i "$2" --arg r "$3" '{type: $t, id: $i, reason: $r}' >>"$F"
}
# AWS JSON or an empty object when the call fails (a missing permission is logged, not fatal: the rest still runs)
q() { local out; if out=$(awsr "$@" --output json 2>"$RUN/aws.err"); then [ -n "$out" ] || out='{}'; printf '%s' "$out"; else log "WARN: aws $1 $2: $(head -c 300 "$RUN/aws.err")"; echo '{}'; fi; }
ours='(.Tags // []) as $t | ($t | length == 0) or any($t[]; (.Key == "project" and .Value == "eventpulse") or (.Key | test("^(kubernetes\\.io/|ebs\\.csi\\.aws\\.com/|CSIVolume|KubernetesCluster)")))'

# a describe call for one resource: its JSON; "gone" (exit 3) only when AWS says it does not exist. Any other error
# (a missing permission, throttling) counts as "still there": the check never turns an error into a clean result
d() {
  local out
  if out=$(awsr "$@" --output json 2>"$RUN/aws.err"); then [ -n "$out" ] || out='{}'; printf '%s' "$out"; return 0; fi
  grep -qiE 'NotFound|does not exist|InvalidGroup\.NotFound|ValidationError' "$RUN/aws.err" && return 3
  log "WARN: aws $1 $2 failed, counted as still existing: $(head -c 200 "$RUN/aws.err")"; return 4
}
# does a tagged ARN still exist? (the tagging API keeps deleted resources for a while)
exists() { # arn
  local arn=$1 svc rest id out rc=0 check
  svc=$(cut -d: -f3 <<<"$arn"); rest=$(cut -d: -f6- <<<"$arn"); id=${rest#*/}
  case "$svc:${rest%%/*}" in
    ec2:instance) out=$(d ec2 describe-instances --instance-ids "$id") || rc=$?; check='[.Reservations[]?.Instances[]? | select(.State.Name != "terminated")] | length > 0' ;;
    ec2:volume) out=$(d ec2 describe-volumes --volume-ids "$id") || rc=$?; check='(.Volumes // []) | length > 0' ;;
    ec2:snapshot) out=$(d ec2 describe-snapshots --snapshot-ids "$id") || rc=$?; check='(.Snapshots // []) | length > 0' ;;
    ec2:security-group) out=$(d ec2 describe-security-groups --group-ids "$id") || rc=$?; check='(.SecurityGroups // []) | length > 0' ;;
    ec2:subnet) out=$(d ec2 describe-subnets --subnet-ids "$id") || rc=$?; check='(.Subnets // []) | length > 0' ;;
    ec2:vpc) out=$(d ec2 describe-vpcs --vpc-ids "$id") || rc=$?; check='(.Vpcs // []) | length > 0' ;;
    ec2:internet-gateway) out=$(d ec2 describe-internet-gateways --internet-gateway-ids "$id") || rc=$?; check='(.InternetGateways // []) | length > 0' ;;
    ec2:route-table) out=$(d ec2 describe-route-tables --route-table-ids "$id") || rc=$?; check='(.RouteTables // []) | length > 0' ;;
    ec2:network-interface) out=$(d ec2 describe-network-interfaces --network-interface-ids "$id") || rc=$?; check='(.NetworkInterfaces // []) | length > 0' ;;
    ec2:launch-template) out=$(d ec2 describe-launch-templates --launch-template-ids "$id") || rc=$?; check='(.LaunchTemplates // []) | length > 0' ;;
    ec2:elastic-ip) out=$(d ec2 describe-addresses --allocation-ids "$id") || rc=$?; check='(.Addresses // []) | length > 0' ;;
    autoscaling:*) out=$(d autoscaling describe-auto-scaling-groups --auto-scaling-group-names "${arn##*autoScalingGroupName/}") || rc=$?; check='[.AutoScalingGroups[]? | select(.Status != "Delete in progress")] | length > 0' ;;
    *) return 0 ;;   # no cheap existence check: trust the tagging API
  esac
  case $rc in 0) jq -e "$check" <<<"$out" >/dev/null ;; 3) return 1 ;; *) return 0 ;; esac
}
check_once() {
  : >"$F"
  # tagged (regional, then IAM-ish global resources through us-east-1)
  q resourcegroupstaggingapi get-resources --tag-filters Key=project,Values=eventpulse "Key=env,Values=$CLOUD_ENV" |
    jq -r '.ResourceTagMappingList[]?.ResourceARN' | while read -r arn; do
      exists "$arn" && found tagged "$arn" "tagged project=eventpulse env=$CLOUD_ENV"
    done
  # by name
  q iam list-roles | jq -r --arg p "$PREFIX-" '.Roles[]? | select(.RoleName | startswith($p)) | .Arn' |
    while read -r a; do found iam-role "$a" "named $PREFIX-*"; done
  q iam list-instance-profiles | jq -r --arg p "$PREFIX-" '.InstanceProfiles[]? | select(.InstanceProfileName | startswith($p)) | .Arn' |
    while read -r a; do found iam-instance-profile "$a" "named $PREFIX-*"; done
  q ssm describe-parameters --parameter-filters "Key=Name,Option=BeginsWith,Values=/eventpulse/$CLOUD_ENV/" |
    jq -r '.Parameters[]?.Name' | while read -r a; do found ssm-parameter "$a" "under /eventpulse/$CLOUD_ENV/"; done
  for p in "/aws/lambda/$PREFIX" "/eventpulse/$CLOUD_ENV"; do
    q logs describe-log-groups --log-group-name-prefix "$p" | jq -r '.logGroups[]?.logGroupName' |
      while read -r a; do found log-group "$a" "prefix $p"; done
  done
  # sweeps
  q ec2 describe-volumes --filters Name=status,Values=available | jq -r ".Volumes[]? | select($ours) | \"\(.VolumeId) \(.Size)\"" |
    while read -r v s; do found ebs-volume "$v" "available (unattached), ${s} GiB, ours or untagged"; done
  q ec2 describe-snapshots --owner-ids self | jq -r ".Snapshots[]? | select((.Tags // []) | length > 0) | select($ours) | .SnapshotId" |
    while read -r a; do found ebs-snapshot "$a" "a snapshot tagged by us or by the CSI driver"; done
  q ec2 describe-network-interfaces --filters Name=status,Values=available | jq -r ".NetworkInterfaces[]? | select(($ours) or ((.Description // \"\") | test(\"ELB|k8s\"))) | .NetworkInterfaceId" |
    while read -r a; do found eni "$a" "unattached network interface"; done
  q ec2 describe-addresses | jq -r ".Addresses[]? | select(.AssociationId == null) | select($ours) | .AllocationId" |
    while read -r a; do found elastic-ip "$a" "unassociated Elastic IP (billed hourly)"; done
  q ec2 describe-security-groups --filters "Name=group-name,Values=k8s-*,$PREFIX*" | jq -r '.SecurityGroups[]?.GroupId' |
    while read -r a; do found security-group "$a" "k8s-* or $PREFIX* group"; done
  local lbs; lbs=$(q elbv2 describe-load-balancers | jq -r '[.LoadBalancers[]?.LoadBalancerArn] | .[:20] | join(" ")')
  if [ -n "$lbs" ]; then
    # shellcheck disable=SC2086
    q elbv2 describe-tags --resource-arns $lbs | jq -r ".TagDescriptions[]? | select($ours) | .ResourceArn" |
      while read -r a; do found load-balancer "$a" "a load balancer of ours (or untagged)"; done
  fi
  q elb describe-load-balancers | jq -r '.LoadBalancerDescriptions[]?.LoadBalancerName' | while read -r n; do
    q elb describe-tags --load-balancer-names "$n" | jq -e ".TagDescriptions[]? | select($ours)" >/dev/null && found classic-load-balancer "$n" "a classic load balancer of ours (or untagged)"
  done
  sort -u "$F" -o "$F"
}

attempt=1
while :; do
  check_once
  n=$(wc -l <"$F")
  [ "$n" -eq 0 ] || [ "$attempt" -gt "$RETRIES" ] && break
  log "$n finding(s), re-checking in ${WAIT_S}s (attempt $attempt/$RETRIES: deletions take a while to show)"
  sleep "$WAIT_S"; attempt=$((attempt + 1))
done

mkdir -p "$COST_DIR"
report=$COST_DIR/leak-check-${SESSION:-$CLOUD_ENV-$(date -u +%Y%m%d-%H%M)}.json
jq -s --arg env "$CLOUD_ENV" --arg s "${SESSION:-}" --arg r "$REGION" --arg at "$(iso_now)" \
  '{env: $env, session: (if $s == "" then null else $s end), region: $r, checked_at: $at, clean: (length == 0), findings: .}' "$F" |
  mask_account >"$report"
if [ "$n" -eq 0 ]; then
  log "CLEAN: nothing of $CLOUD_ENV remains in $REGION ($report)"
else
  log "LEAKS: $n resource(s) of $CLOUD_ENV still exist ($report):"
  jq -r '"  \(.type)\t\(.id)\t\(.reason)"' "$F" | mask_account >&2
  exit 1
fi
