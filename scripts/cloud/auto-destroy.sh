#!/usr/bin/env bash
# Stage 7 step 8b.2: the safety net (.github/workflows/cloud-env.yml, hourly). A forgotten cloud-test is destroyed
# once it is past its expires_at; the leak check runs after.
#
#   expired when   the state's expires_at output has passed, OR any running instance tagged project=eventpulse,
#                  env=<env> carries an expires_at that has passed (the tags are the truth if the state is off), OR
#                  resources exist but no valid expires_at can be read (a burst env without an expiry is a bug)
#   then           scripts/cloud/destroy.sh (AUTO_APPROVE=1); with an empty state but expired instances (orphans
#                  Terraform no longer knows) the leak check lists them and the run fails: a person must look
#   else           prints the time left and exits 0
# The demo has no expiry and is never auto-destroyed. NOW=<RFC 3339> overrides the clock (tests).
set -euo pipefail
cd "$(dirname "$0")/../.."
export LOG_TAG=auto-destroy
# shellcheck source=scripts/cloud/lib.sh
. scripts/cloud/lib.sh
need terraform aws jq
[ "$CLOUD_ENV" != demo ] || { log "demo is always on: never auto-destroyed"; exit 0; }
now=$(date -u -d "${NOW:-now}" +%s)
epoch() { date -u -d "$1" +%s 2>/dev/null; }

tf_init
resources=$(tf_resource_count)
state_exp=$(tf_out expires_at)
mapfile -t tagged < <(awsr ec2 describe-instances --output json --filters Name=tag:project,Values=eventpulse \
  "Name=tag:env,Values=$CLOUD_ENV" Name=instance-state-name,Values=pending,running,stopping,stopped |
  jq -r '.Reservations[]?.Instances[]? | "\(.InstanceId) \((.Tags // []) | map(select(.Key == "expires_at"))[0].Value // "none")"')

reason=
if [ "$resources" -gt 0 ]; then
  if [ -z "$state_exp" ] || ! e=$(epoch "$state_exp"); then reason="resources exist but no valid expires_at ('$state_exp')"
  elif [ "$now" -ge "$e" ]; then reason="expires_at $state_exp has passed"
  else log "$CLOUD_ENV (session $(tf_out session)) expires at $state_exp: $(( (e - now) / 60 )) min left"; fi
fi
for line in "${tagged[@]}"; do
  id=${line%% *}; exp=${line#* }
  if [ "$exp" = none ] || ! e=$(epoch "$exp"); then reason=${reason:-"instance $id has no valid expires_at tag"}
  elif [ "$now" -ge "$e" ]; then reason=${reason:-"instance $id expired at $exp"}; fi
done

if [ -z "$reason" ]; then
  [ "$resources" -gt 0 ] || [ ${#tagged[@]} -gt 0 ] || log "no $CLOUD_ENV running: nothing to do"
  exit 0
fi
log "DESTROYING $CLOUD_ENV: $reason (state: $resources resources, ${#tagged[@]} tagged instance(s))"
[ "$resources" -gt 0 ] || log "WARN: Terraform's state is empty: these are orphans; the leak check will list them and fail"
AUTO_APPROVE=1 exec scripts/cloud/destroy.sh
