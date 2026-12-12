#!/usr/bin/env bash
# The "ep-main" Redis group (Stage 5, step 0): primary + replica watched by 3 Sentinels. The PRIMARY can move, so
# every command here asks Sentinel which container is the primary instead of trusting the names.
#
# Usage: scripts/redis.sh info              primary, replicas (lag, link), sentinels' agreement
#        scripts/redis.sh primary           the primary's container name (ep-redis or ep-redis-replica)
#        scripts/redis.sh cli [args...]     redis-cli on the CURRENT primary (interactive without args)
#        scripts/redis.sh failover          SENTINEL FAILOVER ep-main, wait until the other node is primary
#        scripts/redis.sh failback          make "redis" (ep-redis, :6379) the primary again if it is not
#        scripts/redis.sh bench [args...]   redis-benchmark against the primary (default: -q -n 100000 -t set,get,evalsha)
#
# failback matters for services with REDIS_MODE=standalone on :6379: after a failover :6379 is a READ-ONLY replica.
set -euo pipefail
GROUP="${REDIS_SENTINEL_NAME:-ep-main}"
SENTINEL=ep-redis-sentinel-1

sentinel() { docker exec "$SENTINEL" redis-cli -p 26379 "$@"; }
primary_host() { sentinel sentinel get-master-addr-by-name "$GROUP" | head -1; }
container_of() { case "$1" in redis) echo ep-redis ;; redis-replica) echo ep-redis-replica ;; *) echo "unknown node $1" >&2; exit 1 ;; esac; }

wait_primary_is() { # host, timeout s
  local want="$1" deadline=$((SECONDS + ${2:-30}))
  while [ "$SECONDS" -lt "$deadline" ]; do
    local now role
    now="$(primary_host)"
    if [ "$now" = "$want" ]; then
      role="$(docker exec "$(container_of "$want")" redis-cli role | head -1)"
      [ "$role" = master ] && return 0
    fi
    sleep 0.2
  done
  echo "primary is still $(primary_host) after ${2:-30} s (wanted $want)" >&2
  return 1
}

case "${1:-info}" in
  primary) container_of "$(primary_host)" ;;
  info)
    p="$(primary_host)"
    echo "group $GROUP: primary $p ($(container_of "$p"))"
    sentinel sentinel replicas "$GROUP" | paste - - | awk '$1 ~ /^(name|flags|master-link-status|slave-repl-offset)$/ {printf "  %s=%s", $1, $2} $1 == "slave-repl-offset" {print ""}'
    for i in 1 2 3; do
      printf '  sentinel-%s sees primary %s\n' "$i" "$(docker exec ep-redis-sentinel-$i redis-cli -p 26379 sentinel get-master-addr-by-name "$GROUP" | head -1)"
    done
    docker exec "$(container_of "$p")" redis-cli info replication | grep -E '^(role|connected_slaves|slave0|master_repl_offset)' | sed 's/^/  /'
    ;;
  cli) shift; c="$(container_of "$(primary_host)")"; if [ $# -eq 0 ]; then docker exec -it "$c" redis-cli; else docker exec "$c" redis-cli "$@"; fi ;;
  failover)
    from="$(primary_host)"; to=$([ "$from" = redis ] && echo redis-replica || echo redis)
    start=$(date +%s%N)
    # redis-cli exits 0 on an error reply: read it. NOGOODSLAVE = the replica is still resyncing after the previous
    # role change (the demoted node is reconfigured ~10 s after a switch, then full-resyncs); INPROG = one running.
    deadline=$((SECONDS + 60))
    until reply="$(sentinel sentinel failover "$GROUP" 2>&1)" && [ "$reply" = OK ]; do
      [ "$SECONDS" -ge "$deadline" ] && { echo "Sentinel refused the failover for 60 s: $reply" >&2; exit 1; }
      sleep 0.5
    done
    wait_primary_is "$to" 30
    echo "failover $from -> $to in $(( ($(date +%s%N) - start) / 1000000 )) ms"
    ;;
  failback)
    if [ "$(primary_host)" = redis ]; then echo "redis (ep-redis, :6379) is already the primary"; exit 0; fi
    "$0" failover   # retries while ep-redis is still resyncing as a replica
    ;;
  bench) shift
    # shellcheck disable=SC2046 # the default arguments are meant to split into words
    docker exec "$(container_of "$(primary_host)")" redis-benchmark "${@:--q}" $([ $# -eq 0 ] && echo "-n 100000 -t set,get,evalsha") ;;
  -h|--help) sed -n '2,12p' "$0" ;;
  *) echo "unknown command $1 (see --help)" >&2; exit 2 ;;
esac
