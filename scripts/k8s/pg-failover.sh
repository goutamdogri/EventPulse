#!/usr/bin/env bash
# Stage 7 step 3a (S7-F2): the Stage 6 failover of the core Postgres pair (scripts/pg-failover.sh, S6-F2) on
# Kubernetes. Same procedure, same marker (pg-directory core_primary), same node entrypoint and fencing; only the
# mechanics differ:
#   docker exec <container>     -> kubectl exec <statefulset>-0
#   docker stop / start         -> scale the node's StatefulSet to 0 / 1 (a stopped pod would otherwise be restarted)
#   pg_rewind in a helper container on the volume  -> pg_rewind INSIDE the fenced pod: node-entrypoint keeps a fenced
#                                  node alive (sleep), with its data volume mounted and Postgres not running
#   /state/core-hosts + RELOAD  -> the ConfigMap pgbouncer-core-hosts (what a restarted pod reads) and, for an
#                                  immediate RELOAD, the same lines in /tmp/pgbouncer/core-hosts of every PgBouncer pod
# docs/runbooks/failover.md explains when and why.
#
#   status | promote [--force] | rebuild-replica | drill        (make k8s-pg-failover ARGS=..., make k8s-pg-failover-drill)
set -euo pipefail
cd "$(dirname "$0")/../.."
export LOG_TAG=pg-failover
# shellcheck source=scripts/k8s/lib.sh
. scripts/k8s/lib.sh
NS=${DATA_NS:-ep-data}
MAX_LAG_BYTES="${MAX_LAG_BYTES:-16777216}"
OPERATOR="${OPERATOR:-$(id -un)@$(hostname -s)}"
now_ms() { local t=${EPOCHREALTIME/[.,]/}; echo $(( t / 1000 )); }

other_of() { [ "$1" = postgres ] && echo postgres-replica || echo postgres; }
slot_of() { echo "ep_${1//-/_}"; }
pod_of() { echo "$1-0"; }
kx() { k -n "$NS" exec "$(pod_of "$1")" -c postgres -- "${@:2}"; }
# psql inside a node (local socket, trust): empty output and status 1 when Postgres does not answer
nq() { kx "$1" sh -c "psql -U \"\$POSTGRES_USER\" -d '${3:-postgres}' -Atqc \"$2\"" 2>/dev/null; }
dq() { k -n "$NS" exec pg-directory-0 -c postgres -- sh -c "psql -U \"\$POSTGRES_USER\" -d directory -v ON_ERROR_STOP=1 -Atqc \"$1\""; }
bouncers() { k -n "$NS" get pods -l app.kubernetes.io/name=pgbouncer -o jsonpath='{.items[*].metadata.name}'; }
bq_in() { k -n "$NS" exec "$1" -c pgbouncer -- sh -c "PGPASSWORD=\"\$POSTGRES_PASSWORD\" psql -h 127.0.0.1 -p 6432 -U \"\$POSTGRES_USER\" -d '$2' -Atqc \"$3\""; }
bq() { local b; b=$(bouncers | awk '{print $1}'); bq_in "$b" "$1" "$2"; }

marker() { dq "SELECT node FROM core_primary WHERE cluster = 'core'"; }
replicas_of() { k -n "$NS" get sts "$1" -o jsonpath='{.spec.replicas}'; }
role_of() { # primary | standby | fenced | down | starting
  local n=$1 r
  [ "$(replicas_of "$n")" = 0 ] && { echo down; return; }
  k -n "$NS" get pod "$(pod_of "$n")" >/dev/null 2>&1 || { echo down; return; }
  if r=$(nq "$n" 'SELECT pg_is_in_recovery()') && [ -n "$r" ]; then
    [ "$r" = t ] && echo standby || echo primary
  elif k -n "$NS" logs --tail 20 "$(pod_of "$n")" -c postgres 2>&1 | grep -q FENCED; then echo fenced
  else echo starting; fi
}
wait_for() { # seconds, description, command...
  local s=$1 what=$2; shift 2
  local end=$(( $(date +%s) + s ))
  until "$@" >/dev/null 2>&1; do
    [ "$(date +%s)" -ge "$end" ] && die "timeout (${s}s) waiting for $what"
    sleep 0.5
  done
}
stop_node() { k -n "$NS" scale sts "$1" --replicas=0 >/dev/null; k -n "$NS" wait --for=delete "pod/$(pod_of "$1")" --timeout=90s >/dev/null 2>&1 || true; }
start_node() { k -n "$NS" scale sts "$1" --replicas=1 >/dev/null; wait_for 120 "pod $(pod_of "$1") running" bash -c "[ \"\$(kubectl --context $KCTX -n $NS get pod $(pod_of "$1") -o jsonpath='{.status.phase}')\" = Running ]"; }

CORE_TXN_DBS="eventpulse eventpulse_test"
CORE_SESSION_DBS="eventpulse_session eventpulse_test_session"
pgbouncer_hold() {
  local b db
  for b in $(bouncers); do
    for db in $CORE_TXN_DBS; do
      timeout 15 kubectl --context "$KCTX" -n "$NS" exec "$b" -c pgbouncer -- sh -c "PGPASSWORD=\"\$POSTGRES_PASSWORD\" psql -h 127.0.0.1 -p 6432 -U \"\$POSTGRES_USER\" -d pgbouncer -Atqc 'PAUSE $db'" >/dev/null 2>&1 \
        || { log "  $b: PAUSE $db did not finish in 15 s: KILL"; bq_in "$b" pgbouncer "KILL $db" >/dev/null 2>&1 || true; }
    done
    for db in $CORE_SESSION_DBS; do bq_in "$b" pgbouncer "KILL $db" >/dev/null 2>&1 || true; done
  done
  log "  PgBouncer ($(bouncers | wc -w) pods) holds new core clients"
}
pgbouncer_release() {
  local b db
  for b in $(bouncers); do for db in $CORE_TXN_DBS $CORE_SESSION_DBS; do bq_in "$b" pgbouncer "RESUME $db" >/dev/null 2>&1 || true; done; done
  log "  PgBouncer released the held clients (RESUME)"
}
pgbouncer_point() { # primary replica
  local b hosts="CORE_PRIMARY=$1"$'\n'"CORE_REPLICA=$2"$'\n'
  k -n "$NS" create configmap pgbouncer-core-hosts --from-literal=core-hosts="$hosts" --dry-run=client -o yaml \
    | k -n "$NS" annotate --local -f - helm.sh/resource-policy=keep -o yaml | k -n "$NS" apply -f - >/dev/null
  for b in $(bouncers); do
    k -n "$NS" exec "$b" -c pgbouncer -- sh -c "printf 'CORE_PRIMARY=%s\nCORE_REPLICA=%s\n' '$1' '$2' > /tmp/pgbouncer/core-hosts && sh /etc/pgbouncer-template/render.sh 2>/dev/null"
    bq_in "$b" pgbouncer RELOAD >/dev/null
  done
  log "PgBouncer: core primary=$1 replica=$2 (ConfigMap + RELOAD in $(bouncers | wc -w) pods)"
}

status() {
  local m; m=$(marker)
  echo "marker (pg-directory core_primary): $(dq "SELECT node || ' epoch ' || epoch || ' timeline ' || timeline || ' since ' || promoted_at || ' by ' || promoted_by FROM core_primary")"
  for n in postgres postgres-replica; do
    local r; r=$(role_of "$n")
    printf '  %-17s %-9s' "$n" "$r"
    if [ "$r" = standby ]; then
      printf ' received %s replayed %s, replay delay %ss' "$(nq "$n" 'SELECT pg_last_wal_receive_lsn()')" "$(nq "$n" 'SELECT pg_last_wal_replay_lsn()')" \
        "$(nq "$n" "SELECT coalesce(round(extract(epoch FROM now() - pg_last_xact_replay_timestamp())::numeric, 1)::text, '-')")"
    elif [ "$r" = primary ]; then
      printf ' standbys: %s' "$(nq "$n" "SELECT coalesce(string_agg(application_name || ' ' || state || ' ' || pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn) || 'B behind', ', '), 'none') FROM pg_stat_replication")"
    fi
    [ "$n" = "$m" ] && printf '  <- marked primary'
    echo
  done
  echo "PgBouncer core hosts (ConfigMap): $(k -n "$NS" get configmap pgbouncer-core-hosts -o jsonpath='{.data.core-hosts}' | tr '\n' ' ')"
}

promote() {
  local force=${1:-} P S t_fence t_stop t_replayed t_promoted t_marked t_bouncer lag tl
  P=$(marker); S=$(other_of "$P")
  [ "$(role_of "$S")" = standby ] || die "$S is not a running standby ($(role_of "$S")): nothing to promote"
  if [ "$(role_of "$P")" = primary ]; then
    lag=$(nq "$P" "SELECT coalesce(max(pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)), -1) FROM pg_stat_replication WHERE application_name = '$S'")
    log "$S is ${lag} bytes behind $P"
    if [ "$lag" = -1 ] || [ "$lag" -gt "$MAX_LAG_BYTES" ]; then
      [ "$force" = --force ] || die "$S is not streaming or is more than $MAX_LAG_BYTES bytes behind: rerun with --force to accept losing that WAL"
    fi
  else
    log "$P is $(role_of "$P"): unplanned failover, commits it did not send to $S are lost"
  fi
  log "1/5 fencing $P: PgBouncer holds the core clients, then its StatefulSet is scaled to 0"
  t_fence=$(now_ms)
  pgbouncer_hold
  stop_node "$P"
  t_stop=$(now_ms)
  log "2/5 waiting for $S to replay everything it received"
  wait_for 60 "$S to replay its received WAL" bash -c "[ \"\$(kubectl --context $KCTX -n $NS exec $(pod_of "$S") -c postgres -- sh -c 'psql -U \"\$POSTGRES_USER\" -d postgres -Atqc \"SELECT pg_last_wal_receive_lsn() = pg_last_wal_replay_lsn() OR pg_last_wal_receive_lsn() IS NULL\"')\" = t ]"
  t_replayed=$(now_ms)
  log "3/5 promoting $S"
  [ "$(nq "$S" 'SELECT pg_promote(true, 60)')" = t ] || die "pg_promote on $S failed"
  wait_for 30 "$S out of recovery" bash -c "[ \"\$(kubectl --context $KCTX -n $NS exec $(pod_of "$S") -c postgres -- sh -c 'psql -U \"\$POSTGRES_USER\" -d postgres -Atqc \"SELECT pg_is_in_recovery()\"')\" = f ]"
  # a checkpoint on the new timeline now: until one completes, pg_control still names the old timeline, and a pg_rewind
  # against this node copies that (the rewound standby then refuses to start: "requested timeline N does not contain
  # minimum recovery point ... on timeline 1"; found in the Kubernetes drill, Stage 7 step 3a)
  nq "$S" 'CHECKPOINT' >/dev/null
  tl=$(( 16#$(nq "$S" 'SELECT substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8)') ))
  nq "$S" "SELECT pg_drop_replication_slot('$(slot_of "$P")') FROM pg_replication_slots WHERE slot_name = '$(slot_of "$P")'" >/dev/null || true
  nq "$S" "SELECT pg_create_physical_replication_slot('$(slot_of "$P")', true)" >/dev/null
  t_promoted=$(now_ms)
  log "4/5 recording $S as the primary in pg-directory (timeline $tl)"
  dq "BEGIN;
      UPDATE core_primary SET node = '$S', timeline = $tl, epoch = epoch + 1, promoted_at = now(), promoted_by = '$OPERATOR' WHERE cluster = 'core';
      INSERT INTO core_primary_history (epoch, node, previous, timeline, promoted_by, detail)
        SELECT epoch, node, '$P', timeline, promoted_by, jsonb_build_object('forced', '$force' = '--force') FROM core_primary WHERE cluster = 'core';
      COMMIT;" >/dev/null
  t_marked=$(now_ms)
  log "5/5 repointing PgBouncer"
  pgbouncer_point "$S" "$S"
  pgbouncer_release
  t_bouncer=$(now_ms)
  log "promoted $S. write outage: $(( t_bouncer - t_fence )) ms; phases: stop $(( t_stop - t_fence )) ms, replay $(( t_replayed - t_stop )) ms, promote $(( t_promoted - t_replayed )) ms, marker $(( t_marked - t_promoted )) ms, pgbouncer $(( t_bouncer - t_marked )) ms"
  log "$P stays scaled to 0; it will refuse to start as a primary (FENCED). Rejoin it with: scripts/k8s/pg-failover.sh rebuild-replica"
}

rebuild_replica() {
  local P F out rewind
  P=$(marker); F=$(other_of "$P")
  [ "$(role_of "$P")" = primary ] || die "the marked primary $P is not running as a primary"
  if [ "$(role_of "$F")" = standby ]; then log "$F is already a standby"; return 0; fi
  log "1/4 starting $F: node-entrypoint fences it (Postgres not running, data volume mounted)"
  start_node "$F"
  wait_for 90 "$F to report FENCED" bash -c "kubectl --context $KCTX -n $NS logs --tail 30 $(pod_of "$F") -c postgres 2>&1 | grep -q FENCED"
  log "2/4 pg_rewind $F against $P (inside the fenced pod)"
  nq "$P" 'CHECKPOINT' >/dev/null   # pg_control of the source must name its current timeline (see promote)
  rewind="PGPASSWORD=\"\$POSTGRES_PASSWORD\" gosu postgres pg_rewind -D \"\$PGDATA\" --source-server=\"host=$P port=5432 user=\$POSTGRES_USER dbname=postgres\" --write-recovery-conf --progress"
  if ! out=$(kx "$F" bash -c "$rewind" 2>&1); then
    if grep -q 'shut down cleanly' <<<"$out"; then
      log "  $F was not shut down cleanly: crash recovery in single-user mode first"
      kx "$F" bash -c 'gosu postgres postgres --single -D "$PGDATA" postgres </dev/null >/dev/null 2>&1' || true
      out=$(kx "$F" bash -c "$rewind" 2>&1) || { echo "$out" >&2; die "pg_rewind failed after recovery: rebuild $F from a fresh base backup (docs/runbooks/failover.md)"; }
    else
      echo "$out" >&2; die "pg_rewind failed: rebuild $F from a fresh base backup (docs/runbooks/failover.md)"
    fi
  fi
  grep -E 'rewind|Done|servers diverged' <<<"$out" | sed 's/^/  /' >&2 || true
  kx "$F" bash -c 'gosu postgres touch "$PGDATA/standby.signal"'
  log "3/4 restarting $F (node-entrypoint: standby of $P)"
  k -n "$NS" delete pod "$(pod_of "$F")" --wait=true >/dev/null
  wait_for 180 "$F streaming from $P" bash -c "[ \"\$(kubectl --context $KCTX -n $NS exec $(pod_of "$P") -c postgres -- sh -c 'psql -U \"\$POSTGRES_USER\" -d postgres -Atqc \"SELECT count(*) FROM pg_stat_replication WHERE application_name = '\\''$F'\\'' AND state = '\\''streaming'\\''\"')\" = 1 ]"
  log "4/4 PgBouncer <db>_ro -> $F"
  pgbouncer_point "$P" "$F"
  log "$F is a streaming standby of $P"
}

drill() {
  local P0 S0 tag ts
  P0=$(marker); S0=$(other_of "$P0"); tag="drill-$(date +%s)"
  log "=== drill: $P0 primary, $S0 standby"
  status >&2
  [ "$(role_of "$P0")" = primary ] && [ "$(role_of "$S0")" = standby ] || die "start from a healthy pair (primary + streaming standby)"
  replicated() { [ "$(nq "$1" "SELECT ts >= '$2' FROM replication_heartbeat" eventpulse)" = t ]; }
  ts=$(bq eventpulse "UPDATE replication_heartbeat SET writer = '$tag-before', ts = clock_timestamp() WHERE id = 1 RETURNING ts")
  wait_for 10 "the write replicated to $S0" replicated "$S0" "$ts"
  log "  ok: $S0 has the write of $ts"
  log "--- promote $S0"; promote
  [ "$(bq eventpulse 'SELECT pg_is_in_recovery()')" = f ] || die "PgBouncer eventpulse does not reach a primary"
  ts=$(bq eventpulse "UPDATE replication_heartbeat SET writer = '$tag-after', ts = clock_timestamp() WHERE id = 1 RETURNING ts")
  [ "$(nq "$S0" "SELECT ts >= '$ts' FROM replication_heartbeat" eventpulse)" = t ] || die "the write through PgBouncer is not on $S0"
  log "  ok: writes through PgBouncer land on $S0"
  log "--- the old primary $P0 must refuse to start"
  start_node "$P0"
  wait_for 90 "$P0 to log FENCED" bash -c "kubectl --context $KCTX -n $NS logs --tail 30 $(pod_of "$P0") -c postgres 2>&1 | grep -q FENCED"
  if nq "$P0" 'SELECT 1' >/dev/null; then die "$P0 answers queries: fencing failed"; fi
  log "  ok: $P0 is FENCED (no Postgres running in it)"
  log "--- rebuild $P0 as a standby"; rebuild_replica
  log "--- failback: promote $P0"; promote
  log "--- rebuild $S0 as a standby"; rebuild_replica
  ts=$(bq eventpulse "UPDATE replication_heartbeat SET writer = '$tag-end', ts = clock_timestamp() WHERE id = 1 RETURNING ts")
  wait_for 10 "the final write replicated to $S0" replicated "$S0" "$ts"
  status >&2
  log "=== drill PASSED: $P0 primary again, $S0 streaming, epoch $(dq "SELECT epoch FROM core_primary")"
}

case "${1:-status}" in
  status) status ;;
  promote) promote "${2:-}" ;;
  rebuild-replica) rebuild_replica ;;
  drill) drill ;;
  *) echo "usage: $0 status | promote [--force] | rebuild-replica | drill" >&2; exit 2 ;;
esac
