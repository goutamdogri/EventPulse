#!/usr/bin/env bash
# Samples one realtime gateway every INTERVAL seconds (10) into a CSV (Stage 9 step 9.4): RSS, heap used, event-loop
# delay p99, CPU %, open FDs, connections, subscriptions, frames and bytes out (totals), cells in the state. With a
# second pid (k6), its CPU too: on one laptop the load generator competes with the gateway for the same cores.
#
#   scripts/gw-sample.sh <gateway pid> <gateway port> <out.csv> [k6 pid]
#
# Runs until the gateway exits or it is killed. `node tools/agg-flood/src/cli.ts report <out.csv>` fits the trend.
set -uo pipefail
pid=$1 port=$2 out=$3 k6pid=${4:-}
interval=${INTERVAL:-10}
hz=$(getconf CLK_TCK)
cpu_ticks() { awk '{print $14+$15}' "/proc/$1/stat" 2>/dev/null || echo 0; }
metric() { # name [label filter] -> sum of matching samples
  awk -v n="$1" -v f="${2:-}" '$1 ~ "^"n"({|$)" && (f == "" || index($1, f)) { s += $2 } END { printf "%.6g", s+0 }' <<<"$M"
}
echo "ts,elapsed_s,rss_mb,heap_mb,loop_p99_ms,cpu_pct,fds,connections,subscriptions,frames_out,bytes_out,cells,k6_cpu_pct" >"$out"
start=$(date +%s.%N)
prev=$(cpu_ticks "$pid"); prevk=$([ -n "$k6pid" ] && cpu_ticks "$k6pid" || echo 0); prevt=$start
while kill -0 "$pid" 2>/dev/null; do
  sleep "$interval"
  now=$(date +%s.%N)
  M=$(curl -s -m 3 "localhost:$port/metrics")
  cur=$(cpu_ticks "$pid"); curk=$([ -n "$k6pid" ] && cpu_ticks "$k6pid" || echo 0)
  rss=$(awk '/^VmRSS:/ {printf "%.1f", $2/1024}' "/proc/$pid/status" 2>/dev/null)
  [ -z "$rss" ] && break
  fds=$(ls "/proc/$pid/fd" 2>/dev/null | wc -l)
  read -r cpu k6cpu < <(awk -v a="$prev" -v b="$cur" -v ka="$prevk" -v kb="$curk" -v t0="$prevt" -v t1="$now" -v hz="$hz" \
    'BEGIN { dt = t1 - t0; printf "%.1f %.1f\n", (b-a)/hz/dt*100, (kb-ka)/hz/dt*100 }')
  printf '%s,%.0f,%s,%.1f,%.2f,%s,%s,%s,%s,%s,%s,%s,%s\n' "$(date +%s)" "$(awk -v a="$start" -v b="$now" 'BEGIN{print b-a}')" "$rss" \
    "$(awk -v v="$(metric nodejs_heap_size_used_bytes)" 'BEGIN{print v/1048576}')" \
    "$(awk -v v="$(metric ep_gw_event_loop_delay_seconds 'quantile="0.99"')" 'BEGIN{print v*1000}')" \
    "$cpu" "$fds" "$(metric ep_gw_connections)" "$(metric ep_gw_subscriptions)" "$(metric ep_gw_frames_out_total)" \
    "$(metric ep_gw_bytes_out_total)" "$(metric ep_gw_state_cells)" "$([ -n "$k6pid" ] && echo "$k6cpu" || echo)" >>"$out"
  prev=$cur; prevk=$curk; prevt=$now
done
