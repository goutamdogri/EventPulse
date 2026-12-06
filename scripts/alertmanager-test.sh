#!/usr/bin/env bash
# Stage 7 step 4b (make alertmanager-test): the Alertmanager config is valid and routes each kind of alert where
# docs/alerts.md says. amtool runs inside the pinned Alertmanager image (no running stack needed). The inhibition
# (data-plane pages hold the SLO pages back) is checked live by tests/observability (alerting.int-spec.ts).
set -euo pipefail
cd "$(dirname "$0")/.."
IMAGE=prom/alertmanager:v0.35.0
CONFIG=deploy/observability/alertmanager/config.yml

# labels -> expected receiver
CASES=(
  'alertname=ErrorBudgetFastBurn severity=page slo=ingest-availability|pager'
  'alertname=AcknowledgedEventLost severity=page|pager'
  'alertname=KafkaBrokersDown severity=page cause=data-plane|pager'
  'alertname=ErrorBudgetBurnTicket severity=ticket slo=freshness|tickets'
  'alertname=ReplicaLagHigh severity=ticket|tickets'
  'alertname=HotTenantDetected severity=info|blackhole'
  'alertname=InfoInhibitor severity=none|blackhole'
  'alertname=Watchdog severity=heartbeat|deadman'
  'alertname=Watchdog severity=none|deadman'
  'alertname=KubePodCrashLooping severity=warning|tickets'
)

script='set -e
amtool check-config /cfg.yml >/dev/null
fail=0
while IFS="|" read -r labels want; do
  [ -z "$labels" ] && continue
  got=$(amtool config routes test --config.file=/cfg.yml $labels | tr -d "\r")
  if [ "$got" = "$want" ]; then echo "  ok    $labels -> $got"; else echo "  FAIL  $labels -> $got (want $want)"; fail=1; fi
done
exit $fail'
printf '%s\n' "${CASES[@]}" | docker run --rm -i -v "$PWD/$CONFIG:/cfg.yml:ro" --entrypoint sh "$IMAGE" -c "$script"
echo "alertmanager config valid; ${#CASES[@]} routes as expected"
