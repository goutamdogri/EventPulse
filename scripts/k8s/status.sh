#!/usr/bin/env bash
# Stage 7 step 3b (make k8s-status): releases, pods that are not ready, consumer lag, node memory.
set -euo pipefail
cd "$(dirname "$0")/../.."
export LOG_TAG=k8s-status
# shellcheck source=scripts/k8s/lib.sh
. scripts/k8s/lib.sh
cluster_exists || die "no cluster $CLUSTER (make k8s-up)"
echo "== releases"; helm --kube-context "$KCTX" list -A | awk 'NR==1 || /eventpulse|ep-|strimzi|keda|kube-prometheus|otel|tempo|loki|alloy|ingest|query|admin|outbox|sink|processor|rule|notifier|partition|tenant|webhook/'
echo "== pods not ready"
k get pods -A --no-headers | awk '$1 ~ /^ep-/ { split($3, r, "/"); if (r[1] != r[2] && $4 != "Completed") print }' | sed 's/^/  /' || true
echo "== restarts > 0"; k get pods -A --no-headers | awk '$1 ~ /^ep-/ && $5 > 0' | sed 's/^/  /' || true
echo "== consumer lag (kafka-exporter)"
k -n ep-data get pods -l strimzi.io/name=eventpulse-kafka-exporter -o name 2>/dev/null | head -1 | while read -r p; do
  k -n ep-data exec "${p#pod/}" -- sh -c 'wget -qO- localhost:9404/metrics 2>/dev/null || curl -s localhost:9404/metrics' 2>/dev/null \
    | awk '/^kafka_consumergroup_lag\{/ { match($0, /consumergroup="[^"]+"/); g=substr($0, RSTART+15, RLENGTH-16); lag[g]+=$NF } END { for (g in lag) printf "  %-28s %d\n", g, lag[g] }' | sort
done
echo "== nodes"; k top nodes 2>/dev/null || echo "  (metrics-server not ready yet)"
echo "== memory by namespace (working set, MiB)"
k top pods -A --no-headers 2>/dev/null | awk '{ m=$4; sub(/Mi/, "", m); ns[$1]+=m } END { for (n in ns) printf "  %-18s %6d\n", n, ns[n] }' | sort || true
