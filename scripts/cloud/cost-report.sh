#!/usr/bin/env bash
# Stage 7 step 8b.2 (make cloud-cost-report, Artifact 7): what one test session really cost, from Cost Explorer.
# Run it a day after the session (billing data lags ~24 h). Needs the `session` cost allocation tag active
# (deploy/terraform/envs/account: activate_cost_allocation_tags = true).
#
#   SESSION=<id> (default: the last session of CLOUD_ENV in .run/cloud/<env>/session.json)
#   START / END  (YYYY-MM-DD) when there is no session record (default: from created_at / destroyed_at)
# Writes docs/generated/cost/session-<id>.json and a row of docs/reports/stage-7-cost.md (replaced when rerun).
set -euo pipefail
cd "$(dirname "$0")/../.."
export LOG_TAG=cost-report
# shellcheck source=scripts/cloud/lib.sh
. scripts/cloud/lib.sh
need aws jq
REC=$RUN/session.json
SESSION=${SESSION:-$( [ -f "$REC" ] && jq -r '.session // empty' "$REC" || true)}
[ -n "$SESSION" ] || die "SESSION=<id> (no session record in $REC)"
rec='{}'
if [ -f "$REC" ] && [ "$(jq -r .session "$REC")" = "$SESSION" ]; then rec=$(cat "$REC"); fi
created=$(jq -r '.created_at // empty' <<<"$rec"); destroyed=$(jq -r '.destroyed_at // empty' <<<"$rec")
START=${START:-${created:0:10}}; [ -n "$START" ] || die "START=YYYY-MM-DD (no record of when $SESSION began)"
# Cost Explorer's End is exclusive: the day after the session ended
END=${END:-$(date -u -d "${destroyed:-$(iso_now)} + 1 day" +%Y-%m-%d)}

filter=$(jq -cn --arg s "$SESSION" '{Tags: {Key: "session", Values: [$s]}}')
out=$(aws ce get-cost-and-usage --region us-east-1 --output json --time-period "Start=$START,End=$END" --granularity DAILY \
  --metrics UnblendedCost --filter "$filter" --group-by Type=DIMENSION,Key=SERVICE) || die "Cost Explorer query failed (ce:GetCostAndUsage)"
by_service=$(jq -c '[.ResultsByTime[].Groups[] | {service: .Keys[0], usd: (.Metrics.UnblendedCost.Amount | tonumber)}]
  | group_by(.service) | map({service: .[0].service, usd: (map(.usd) | add * 100 | round / 100)}) | sort_by(-.usd)' <<<"$out")
total=$(jq '[.[].usd] | add // 0 | . * 100 | round / 100' <<<"$by_service")
hours=null
if [ -n "$created" ] && [ -n "$destroyed" ]; then
  hours=$(jq -n --arg a "$created" --arg b "$destroyed" '(($b | fromdateiso8601) - ($a | fromdateiso8601)) / 3600 | . * 100 | round / 100')
fi
per_h=$(jq -n --argjson t "$total" --argjson h "$hours" 'if $h == null or $h == 0 then null else ($t / $h * 1000 | round / 1000) end')
leak=$(jq -r '.leak_check // "not run"' <<<"$rec")
est=$(jq -r '.estimate.hourly_usd // "n/a"' <<<"$rec")
[ "$(jq -n --argjson t "$total" '$t > 0')" = true ] ||
  log "WARN: \$0 for session $SESSION between $START and $END: billing lags ~24 h, or the session tag is not an active cost allocation tag"

mkdir -p "$COST_DIR"
jq -n --arg s "$SESSION" --arg env "$CLOUD_ENV" --arg st "$START" --arg en "$END" --argjson total "$total" --argjson h "$hours" \
  --argjson ph "$per_h" --argjson by "$by_service" --arg leak "$leak" --arg est "$est" --arg at "$(iso_now)" \
  --arg c "$created" --arg d "$destroyed" \
  '{session: $s, env: $env, created_at: $c, destroyed_at: $d, hours: $h, cost_usd: $total, usd_per_hour: $ph,
    estimate_usd_per_hour: $est, by_service: $by, leak_check: $leak, period: {start: $st, end_exclusive: $en}, reported_at: $at,
    note: "UnblendedCost filtered by the session tag; untaggable charges (some data transfer) are not in it"}' |
  mask_account >"$COST_DIR/session-$SESSION.json"

R=${COST_REPORT_MD:-docs/reports/stage-7-cost.md}
if [ ! -f "$R" ]; then
  mkdir -p "$(dirname "$R")"
  cat >"$R" <<'MD'
# Stage 7 cloud cost (Artifact 7)

One row per test session, written by `make cloud-cost-report` (scripts/cloud/cost-report.sh) a day after the session:
the billed cost from Cost Explorer filtered by the `session` tag, divided by the hours the environment existed, next
to the estimate `make cloud-up` printed and the leak check's result. Details per session:
`docs/generated/cost/session-<id>.json`. The budget alerts are at $10 / $25 / $50 per month, the hard cap at $60
(deploy/terraform/envs/account).

| Session | Env | Created (UTC) | Hours | Cost (USD) | USD / hour | Estimate USD / hour | Leak check |
| --- | --- | --- | --- | --- | --- | --- | --- |
MD
fi
h_txt=$hours; [ "$h_txt" != null ] || h_txt="?"
ph_txt=$per_h; [ "$ph_txt" != null ] || ph_txt="?"
row="| $SESSION | $CLOUD_ENV | ${created:-$START} | $h_txt | $total | $ph_txt | $est | $leak |"
# rewrite the report without this session's old row, then append the new one
{ grep -v "^| $SESSION |" "$R" || true; printf '%s\n' "$row"; } >"$R.new"
mv "$R.new" "$R"
log "session $SESSION: \$$total over $h_txt h (\$$ph_txt/h, estimate \$$est/h), leak check $leak -> $R"
