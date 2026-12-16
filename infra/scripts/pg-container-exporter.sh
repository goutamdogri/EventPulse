#!/usr/bin/env bash
# pg-container-exporter.sh - Postgres container CPU / memory / disk for Prometheus
#
# Why: B1 asks for "Postgres CPU" and "disk utilization". node_exporter only sees
# the whole machine, not one container. Docker puts every container in its own
# cgroup (a kernel group that counts CPU, memory and IO for its processes), so
# I read the numbers straight from the cgroup files and write them in the
# node_exporter textfile format, the same way listen-queue-exporter.sh does.
#
# Usage:  PG_CONTAINER=postgres ./infra/scripts/pg-container-exporter.sh &
# Env:    PG_CONTAINER   container name (required)
#         INTERVAL       seconds between samples (default 1)
#         TEXTFILE_DIR   default <repo>/infra/compose/textfile
#         OUT_NAME       file name in TEXTFILE_DIR (default ep_pg_container.prom). Added by S1, so two copies
#                        (Postgres and PgBouncer) can run at the same time without overwriting each other.
#         LABEL_CONTAINER=1   add container="<PG_CONTAINER>" to every series (S1; default off, so B1's series and
#                        panels stay exactly as they were)
#         CTX_SWITCHES=1 also sum the voluntary / involuntary context switches of every process in the container
#                        (S1). Read from /proc/<pid>/status of each pid in cgroup.procs, so it costs one small file
#                        read per process per sample (1000 backends = 1000 reads per second; cheap, but not free).
#                        It is a SUM over the processes alive right now: when backends exit their switches leave the
#                        sum and the "counter" goes down (Prometheus treats that as a reset). Use it only while the
#                        set of processes is stable (S1 holds its connections for the whole run).
#         MEMORY_ANON=1  also write ep_pg_container_memory_anon_bytes (memory.stat "anon": private memory of the
#                        processes, without the page cache that memory.current also counts). S1: backend memory.
#
# Needs cgroup v2 (check with `stat -fc %T /sys/fs/cgroup`,
# it should print cgroup2fs). Does not work on Docker Desktop / WSL if the cgroup
# files are not visible from the host; it then exits with a message.
set -u
PG_CONTAINER="${PG_CONTAINER:?set PG_CONTAINER to the postgres container name}"
INTERVAL="${INTERVAL:-1}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TEXTFILE_DIR="${TEXTFILE_DIR:-$HERE/../compose/textfile}"
OUT="$TEXTFILE_DIR/${OUT_NAME:-ep_pg_container.prom}"
CTX_SWITCHES="${CTX_SWITCHES:-0}"
MEMORY_ANON="${MEMORY_ANON:-0}"
# L = the label added to every series ("" by default). lb 'a="b"' prints {a="b"} or {a="b",container="..."}.
L=""; [ "${LABEL_CONTAINER:-0}" = 1 ] && L="container=\"$PG_CONTAINER\""
lb() {
  if [ -n "$1" ] && [ -n "$L" ]; then printf '{%s,%s}' "$1" "$L"
  elif [ -n "$1" ]; then printf '{%s}' "$1"
  elif [ -n "$L" ]; then printf '{%s}' "$L"; fi
}

cid=$(docker inspect -f '{{.Id}}' "$PG_CONTAINER") || { echo "container $PG_CONTAINER not found" >&2; exit 1; }
# systemd cgroup driver: .../system.slice/docker-<id>.scope ; cgroupfs driver: .../docker/<id>
cg=$(find /sys/fs/cgroup -maxdepth 4 -type d \( -name "docker-$cid.scope" -o -name "$cid" \) 2>/dev/null | head -1)
[ -n "$cg" ] && [ -f "$cg/cpu.stat" ] || { echo "cgroup v2 files for $PG_CONTAINER not found (cgroup v1 or Docker Desktop?)" >&2; exit 1; }
mkdir -p "$TEXTFILE_DIR"
trap 'rm -f "$OUT" "$OUT.tmp"; exit 0' INT TERM EXIT
echo "pg-container-exporter: $PG_CONTAINER -> $cg -> $OUT every ${INTERVAL}s" >&2

while :; do
  # cpu.stat lines: usage_usec / user_usec / system_usec / nr_throttled / throttled_usec ...
  # throttled_usec is the time the container was PAUSED because it hit its CPU limit (cpus: 2).
  cpu=$(awk '$1=="user_usec"{u=$2} $1=="system_usec"{s=$2} $1=="throttled_usec"{t=$2} END{printf "%.6f %.6f %.6f", u/1e6, s/1e6, t/1e6}' "$cg/cpu.stat")
  mem=$(cat "$cg/memory.current" 2>/dev/null || echo 0)
  # io.stat: one line per device, e.g. "259:0 rbytes=.. wbytes=.. rios=.. wios=.." -> add all devices up
  io=$(awk '{for(i=2;i<=NF;i++){split($i,kv,"="); if(kv[1]=="rbytes")r+=kv[2]; if(kv[1]=="wbytes")w+=kv[2]}} END{printf "%d %d", r, w}' "$cg/io.stat" 2>/dev/null)
  set -- $cpu; user=$1; sys=$2; thr=$3
  set -- $io;  rb=${1:-0}; wb=${2:-0}
  if [ "$CTX_SWITCHES" = 1 ]; then
    # cgroup.procs = host pids of every process in the container. /proc/<pid>/status is world-readable, so no sudo.
    # A process can exit between the two reads: its status file is gone, cat complains, and we drop the error.
    ctx=$(sed 's|.*|/proc/&/status|' "$cg/cgroup.procs" | xargs -r cat 2>/dev/null \
      | awk '$1=="voluntary_ctxt_switches:"{v+=$2} $1=="nonvoluntary_ctxt_switches:"{n+=$2; p++} END{printf "%d %d %d", v, n, p}')
    set -- $ctx; vol=${1:-0}; invol=${2:-0}; procs=${3:-0}
  fi
  {
    echo '# TYPE ep_pg_container_cpu_seconds_total counter'
    echo "ep_pg_container_cpu_seconds_total$(lb 'mode="user"') $user"
    echo "ep_pg_container_cpu_seconds_total$(lb 'mode="system"') $sys"
    echo '# TYPE ep_pg_container_cpu_throttled_seconds_total counter'
    echo "ep_pg_container_cpu_throttled_seconds_total$(lb '') $thr"
    echo '# TYPE ep_pg_container_memory_bytes gauge'
    echo "ep_pg_container_memory_bytes$(lb '') $mem"
    echo '# TYPE ep_pg_container_disk_bytes_total counter'
    echo "ep_pg_container_disk_bytes_total$(lb 'direction="read"') $rb"
    echo "ep_pg_container_disk_bytes_total$(lb 'direction="write"') $wb"
    if [ "$MEMORY_ANON" = 1 ]; then
      echo '# TYPE ep_pg_container_memory_anon_bytes gauge'
      echo "ep_pg_container_memory_anon_bytes$(lb '') $(awk '$1=="anon"{print $2}' "$cg/memory.stat" 2>/dev/null || echo 0)"
    fi
    if [ "$CTX_SWITCHES" = 1 ]; then
      # voluntary = the process blocked and gave the CPU away (waiting for disk, a lock, the client);
      # involuntary = the scheduler took the CPU away (its time slice ran out while others were waiting to run).
      echo '# TYPE ep_pg_container_ctx_switches_total counter'
      echo "ep_pg_container_ctx_switches_total$(lb 'kind="voluntary"') $vol"
      echo "ep_pg_container_ctx_switches_total$(lb 'kind="involuntary"') $invol"
      echo '# TYPE ep_pg_container_processes gauge'
      echo "ep_pg_container_processes$(lb '') $procs"
    fi
  } > "$OUT.tmp" && mv "$OUT.tmp" "$OUT"     # write then rename, so node_exporter never reads half a file
  sleep "$INTERVAL"
done
