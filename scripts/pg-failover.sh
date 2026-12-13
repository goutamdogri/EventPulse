#!/usr/bin/env bash
# Stage 6 (step 2a, S6-F2): failover of the core Postgres pair ("postgres" / "postgres-replica").
# docs/runbooks/failover.md explains when and why; this script is the mechanics.
#
#   status            marker in pg-directory, each node's role and lag, PgBouncer's core hosts
#   promote [--force] FENCE the marked primary (docker stop: a clean shutdown also sends its last WAL to the standby),
#                     let the standby replay all it received, promote it, record it in pg-directory core_primary
#                     (epoch + 1, history row), repoint PgBouncer (/state/core-hosts + RELOAD). The old primary's
#                     node-entrypoint refuses to start it again as a primary (FENCED) until rebuild-replica.
#                     Refuses when the standby is more than MAX_LAG_BYTES behind (default 16 MiB) unless --force.
#   rebuild-replica   rejoin the fenced old primary as a standby of the marked primary: pg_rewind (wal_log_hints=on)
#                     with --write-recovery-conf, start it, wait until it streams, point PgBouncer's <db>_ro at it.
#   drill             the whole cycle and back, with checks (make pg-failover-drill)
#
# Fencing order: the old primary is STOPPED before the standby is promoted, so there is never a moment with two
# primaries; the price is a write outage from the stop until PgBouncer points at the new primary (printed). PgBouncer
# holds the clients meanwhile (PAUSE / RESUME), so a short outage is latency rather than errors.
set -euo pipefail
cd "$(dirname "$0")/.."

set -a
# shellcheck disable=SC1091
. infra/compose/.env
set +a
U="${POSTGRES_USER:?}"
NET="${EP_DOCKER_NETWORK:-eventpulse_default}"
MAX_LAG_BYTES="${MAX_LAG_BYTES:-16777216}"
OPERATOR="${OPERATOR:-$(id -un)@$(hostname -s)}"
IMAGE=postgres:15

log() { printf '[pg-failover] %s\n' "$*" >&2; }
die() { log "ERROR: $*"; exit 1; }
now_ms() { local t=${EPOCHREALTIME/[.,]/}; echo $(( t / 1000 )); }  # bash 5 builtin clock, no subprocess

container_of() { case "$1" in postgres) echo ep-postgres ;; postgres-replica) echo ep-postgres-replica ;; *) die "unknown node $1" ;; esac; }
volume_of() { case "$1" in postgres) echo eventpulse-postgres-data ;; postgres-replica) echo eventpulse-postgres-replica-data ;; esac; }
other_of() { [ "$1" = postgres ] && echo postgres-replica || echo postgres; }
slot_of() { echo "ep_${1//-/_}"; }

running() { [ "$(docker inspect -f '{{.State.Running}}' "$(container_of "$1")" 2>/dev/null)" = true ]; }
# psql inside a node's container (local socket, trust): empty output and status 1 when Postgres does not answer
nq() { docker exec "$(container_of "$1")" psql -U "$U" -d "${3:-postgres}" -Atqc "$2" 2>/dev/null; }
dq() { docker exec ep-pg-directory psql -U "$U" -d directory -v ON_ERROR_STOP=1 -Atqc "$1"; }
bq() { docker exec ep-pgbouncer sh -c "PGPASSWORD=\"\$POSTGRES_PASSWORD\" psql -h 127.0.0.1 -p 6432 -U \"\$POSTGRES_USER\" -d '$1' -Atqc \"$2\""; }

marker() { dq "SELECT node FROM core_primary WHERE cluster = 'core'"; }
role_of() { # primary | standby | fenced | down
  local n=$1 r
  if ! running "$n"; then echo down; return; fi
  if r=$(nq "$n" 'SELECT pg_is_in_recovery()') && [ -n "$r" ]; then
    [ "$r" = t ] && echo standby || echo primary
  elif docker logs --tail 20 "$(container_of "$n")" 2>&1 | grep -q FENCED; then echo fenced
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

# S6-F2: during a promotion PgBouncer HOLDS the core clients instead of failing them: PAUSE waits for the running
# transactions, then queues new ones (they wait up to query_wait_timeout = 10 s); the session pools are KILLed (their
# advisory locks and LISTENs live on the old primary anyway: the relay and the rule engine re-elect). RESUME after the
# repoint lets the queued clients run on the new primary: the outage shows up as latency, not errors.
CORE_TXN_DBS="eventpulse eventpulse_test"
CORE_SESSION_DBS="eventpulse_session eventpulse_test_session"
pgbouncer_hold() {
  local db
  for db in $CORE_TXN_DBS; do
    timeout 15 docker exec ep-pgbouncer sh -c "PGPASSWORD=\"\$POSTGRES_PASSWORD\" psql -h 127.0.0.1 -p 6432 -U \"\$POSTGRES_USER\" -d pgbouncer -Atqc 'PAUSE $db'" >/dev/null 2>&1 \
      || { log "  PAUSE $db did not finish in 15 s (long transaction?): KILL"; bq pgbouncer "KILL $db" >/dev/null 2>&1 || true; }
  done
  for db in $CORE_SESSION_DBS; do bq pgbouncer "KILL $db" >/dev/null 2>&1 || true; done
  log "  PgBouncer holds new core clients ($CORE_TXN_DBS paused; $CORE_SESSION_DBS killed)"
}
pgbouncer_release() {
  local db
  for db in $CORE_TXN_DBS $CORE_SESSION_DBS; do bq pgbouncer "RESUME $db" >/dev/null 2>&1 || true; done
  log "  PgBouncer released the held clients (RESUME)"
}

pgbouncer_point() { # primary replica
  docker exec -u root ep-pgbouncer sh -c "printf 'CORE_PRIMARY=%s\nCORE_REPLICA=%s\n' '$1' '$2' > /state/core-hosts && chmod 644 /state/core-hosts"
  docker exec ep-pgbouncer sh /etc/pgbouncer-template/render.sh 2>/dev/null
  bq pgbouncer 'RELOAD' >/dev/null
  log "PgBouncer: core primary=$1 replica=$2 (RELOAD)"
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
  echo "PgBouncer core hosts: $(docker exec ep-pgbouncer sh -c 'cat /state/core-hosts 2>/dev/null || echo "default (postgres / postgres-replica)"' | tr '\n' ' ')"
}

promote() {
  local force=${1:-}
  local P S t_fence t_stop t_replayed t_promoted t_marked t_bouncer lag tl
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

  log "1/5 fencing $P: PgBouncer holds the core clients, then docker stop"
  t_fence=$(now_ms) # writes wait from here
  pgbouncer_hold
  docker stop -t 30 "$(container_of "$P")" >/dev/null 2>&1 || true
  t_stop=$(now_ms)

  log "2/5 waiting for $S to replay everything it received"
  wait_for 60 "$S to replay its received WAL" bash -c "[ \"\$(docker exec $(container_of "$S") psql -U $U -d postgres -Atqc 'SELECT pg_last_wal_receive_lsn() = pg_last_wal_replay_lsn() OR pg_last_wal_receive_lsn() IS NULL')\" = t ]"
  t_replayed=$(now_ms)

  log "3/5 promoting $S"
  [ "$(nq "$S" 'SELECT pg_promote(true, 60)')" = t ] || die "pg_promote on $S failed"
  wait_for 30 "$S out of recovery" bash -c "[ \"\$(docker exec $(container_of "$S") psql -U $U -d postgres -Atqc 'SELECT pg_is_in_recovery()')\" = f ]"
  # a checkpoint on the new timeline now: until one completes, pg_control still names the old timeline, and a pg_rewind
  # against this node copies that (the rewound standby then refuses to start: "requested timeline N does not contain
  # minimum recovery point ... on timeline 1"; found in the Kubernetes drill, Stage 7 step 3a)
  nq "$S" 'CHECKPOINT' >/dev/null
  tl=$(( 16#$(nq "$S" 'SELECT substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8)') ))
  # a fresh slot for the old primary, reserving WAL from now (older WAL it needs after pg_rewind: wal_keep_size)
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
  log "promoted $S. write outage (clients held -> released on the new primary): $(( t_bouncer - t_fence )) ms; phases: stop $(( t_stop - t_fence )) ms, replay $(( t_replayed - t_stop )) ms, promote $(( t_promoted - t_replayed )) ms, marker $(( t_marked - t_promoted )) ms, pgbouncer $(( t_bouncer - t_marked )) ms"
  log "$P is fenced: it will refuse to start as a primary. Rejoin it with: scripts/pg-failover.sh rebuild-replica"
}

rebuild_replica() {
  local P F c out
  P=$(marker); F=$(other_of "$P")
  [ "$(role_of "$P")" = primary ] || die "the marked primary $P is not running as a primary"
  if [ "$(role_of "$F")" = standby ]; then log "$F is already a standby"; return 0; fi
  c=$(container_of "$F")
  log "1/4 stopping $F"
  docker stop -t 30 "$c" >/dev/null 2>&1 || true
  log "2/4 pg_rewind $F against $P"
  nq "$P" 'CHECKPOINT' >/dev/null   # pg_control of the source must name its current timeline (see promote)
  local rewind=(docker run --rm --network "$NET" -v "$(volume_of "$F"):/var/lib/postgresql/data" -e PGPASSWORD="$POSTGRES_PASSWORD" "$IMAGE")
  if ! out=$("${rewind[@]}" gosu postgres pg_rewind -D /var/lib/postgresql/data --source-server="host=$P port=5432 user=$U dbname=postgres" --write-recovery-conf --progress 2>&1); then
    if grep -q 'shut down cleanly' <<<"$out"; then
      log "  $F was not shut down cleanly (killed?): crash recovery in single-user mode first"
      "${rewind[@]}" gosu postgres postgres --single -D /var/lib/postgresql/data postgres </dev/null >/dev/null 2>&1 || true
      out=$("${rewind[@]}" gosu postgres pg_rewind -D /var/lib/postgresql/data --source-server="host=$P port=5432 user=$U dbname=postgres" --write-recovery-conf --progress 2>&1) \
        || { echo "$out" >&2; die "pg_rewind failed after recovery: rebuild $F from a fresh base backup (docs/runbooks/failover.md)"; }
    else
      echo "$out" >&2; die "pg_rewind failed: rebuild $F from a fresh base backup (docs/runbooks/failover.md)"
    fi
  fi
  grep -E 'rewind|Done|servers diverged' <<<"$out" | sed 's/^/  /' >&2 || true
  # "no rewind required" may skip the recovery config: the node must come back as a standby in any case
  "${rewind[@]}" gosu postgres touch /var/lib/postgresql/data/standby.signal
  log "3/4 starting $F (node-entrypoint: standby of $P)"
  docker start "$c" >/dev/null
  wait_for 120 "$F streaming from $P" bash -c "[ \"\$(docker exec $(container_of "$P") psql -U $U -d postgres -Atqc \"SELECT count(*) FROM pg_stat_replication WHERE application_name = '$F' AND state = 'streaming'\")\" = 1 ]"
  log "4/4 PgBouncer <db>_ro -> $F"
  pgbouncer_point "$P" "$F"
  log "$F is a streaming standby of $P"
}

drill() {
  local P0 S0 tag
  P0=$(marker); S0=$(other_of "$P0")
  tag="drill-$(date +%s)"
  log "=== drill: $P0 primary, $S0 standby"
  status >&2
  [ "$(role_of "$P0")" = primary ] && [ "$(role_of "$S0")" = standby ] || die "start from a healthy pair (primary + streaming standby)"

  log "--- a write through PgBouncer before the failover ($tag)"
  local ts; ts=$(bq eventpulse "UPDATE replication_heartbeat SET writer = '$tag-before', ts = clock_timestamp() WHERE id = 1 RETURNING ts")
  replicated() { [ "$(nq "$1" "SELECT ts >= '$2' FROM replication_heartbeat" eventpulse)" = t ]; }
  wait_for 10 "the write replicated to $S0" replicated "$S0" "$ts"
  log "  ok: $S0 has the write of $ts"

  log "--- promote $S0"
  promote
  [ "$(bq eventpulse 'SELECT pg_is_in_recovery()')" = f ] || die "PgBouncer eventpulse does not reach a primary"
  ts=$(bq eventpulse "UPDATE replication_heartbeat SET writer = '$tag-after', ts = clock_timestamp() WHERE id = 1 RETURNING ts")
  [ "$(nq "$S0" "SELECT ts >= '$ts' FROM replication_heartbeat" eventpulse)" = t ] || die "the write through PgBouncer is not on $S0"
  log "  ok: writes through PgBouncer land on $S0"

  log "--- the old primary $P0 must refuse to start"
  docker start "$(container_of "$P0")" >/dev/null
  sleep 8
  docker logs --tail 30 "$(container_of "$P0")" 2>&1 | grep -q FENCED || die "$P0 did not log FENCED"
  if nq "$P0" 'SELECT 1' >/dev/null; then die "$P0 answers queries: fencing failed"; fi
  log "  ok: $P0 is FENCED (no Postgres running in it)"

  log "--- rebuild $P0 as a standby"
  rebuild_replica

  log "--- failback: promote $P0"
  promote
  log "--- rebuild $S0 as a standby"
  rebuild_replica

  ts=$(bq eventpulse "UPDATE replication_heartbeat SET writer = '$tag-end', ts = clock_timestamp() WHERE id = 1 RETURNING ts")
  wait_for 10 "the final write replicated to $S0" replicated "$S0" "$ts"
  log "  ok: a write through PgBouncer on $P0 reached $S0 ($ts)"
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
