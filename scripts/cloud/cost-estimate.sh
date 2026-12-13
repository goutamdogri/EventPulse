#!/usr/bin/env bash
# Stage 7 step 8b.2: what the applied environment costs per hour, from AWS's own prices (no hard-coded table):
#   on-demand instances  AWS Price List API (pricing, us-east-1 endpoint), Linux, shared tenancy
#   spot instances       the current spot price of each allowed type (mean over types of the cheapest zone)
#   root volumes         gp3 per GB-month from the Price List, / 730 h
#   public IPv4          $0.005 per address-hour (one per node)
# Reads the `sizing` output of the environment; prints JSON on stdout. Leaves out data transfer, the EBS volumes the
# workloads create (PVCs), S3 and requests: scripts/cloud/cost-report.sh reads the billed truth from Cost Explorer.
set -euo pipefail
cd "$(dirname "$0")/../.."
export LOG_TAG=cost-estimate
# shellcheck source=scripts/cloud/lib.sh
. scripts/cloud/lib.sh
need aws jq
SIZING=${SIZING_JSON:-$(tf_out sizing)}
[ -n "$SIZING" ] || die "no sizing output: is $CLOUD_ENV applied?"
IPV4_USD_H=${IPV4_USD_H:-0.005}

price_api() { aws pricing get-products --region us-east-1 --service-code AmazonEC2 --output json "$@"; }
on_demand() { # instance type -> USD/h
  price_api --max-items 1 --filters \
    "Type=TERM_MATCH,Field=instanceType,Value=$1" "Type=TERM_MATCH,Field=regionCode,Value=$REGION" \
    Type=TERM_MATCH,Field=operatingSystem,Value=Linux Type=TERM_MATCH,Field=tenancy,Value=Shared \
    Type=TERM_MATCH,Field=preInstalledSw,Value=NA Type=TERM_MATCH,Field=capacitystatus,Value=Used |
    jq -r '.PriceList[0] | fromjson | [.terms.OnDemand[].priceDimensions[].pricePerUnit.USD][0]'
}
spot() { # instance types... -> mean of each type's cheapest current zone price
  awsr ec2 describe-spot-price-history --instance-types "$@" --product-descriptions Linux/UNIX \
    --start-time "$(date -u +%Y-%m-%dT%H:%M:%SZ)" --output json |
    jq -r '[.SpotPriceHistory | group_by(.InstanceType)[] | map(.SpotPrice | tonumber) | min] | if length > 0 then add / length else empty end'
}
gp3_gb_month() {
  price_api --max-items 1 --filters Type=TERM_MATCH,Field=productFamily,Value=Storage \
    Type=TERM_MATCH,Field=volumeApiName,Value=gp3 "Type=TERM_MATCH,Field=regionCode,Value=$REGION" |
    jq -r '.PriceList[0] | fromjson | [.terms.OnDemand[].priceDimensions[].pricePerUnit.USD][0]'
}

gb=$(gp3_gb_month) || die "price list (gp3) unavailable"
items='[]'
while read -r g; do
  name=$(jq -r .name <<<"$g"); cap=$(jq -r .capacity <<<"$g"); count=$(jq -r .count <<<"$g"); vol=$(jq -r .root_volume_gb <<<"$g")
  mapfile -t types < <(jq -r '.instance_types[]' <<<"$g")
  if [ "$cap" = spot ]; then unit=$(spot "${types[@]}"); else unit=$(on_demand "${types[0]}"); fi
  [ -n "$unit" ] && [ "$unit" != null ] || die "no $cap price for ${types[*]} in $REGION"
  items=$(jq -c --arg n "$name" --arg c "$cap" --arg t "${types[*]}" --argjson k "$count" --argjson u "$unit" --argjson v "$vol" \
    --argjson gb "$gb" --argjson ip "$IPV4_USD_H" \
    '. + [{group: $n, capacity: $c, instance_types: $t, count: $k, instance_usd_h: $u,
           hourly_usd: ($k * ($u + $v * $gb / 730 + $ip))}]' <<<"$items")
  log "$name: $count x $cap ${types[*]} at \$$unit/h + ${vol} GB gp3 + IPv4"
done < <(jq -c '.groups[]' <<<"$SIZING")
jq -n --argjson items "$items" --arg r "$REGION" --argjson gb "$gb" --arg at "$(iso_now)" \
  '{region: $r, at: $at, gp3_usd_gb_month: $gb, items: $items,
    hourly_usd: ([$items[].hourly_usd] | add * 1000 | round / 1000),
    excludes: "data transfer, PVC volumes, S3, requests (Cost Explorer: cost-report.sh)"}'
