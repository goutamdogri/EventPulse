#!/bin/bash
# Stage 6 (step 2a, S6-F2): entrypoint of BOTH core Postgres nodes ("postgres" and "postgres-replica"). It decides
# the node's role from the marker in pg-directory (table core_primary, written by scripts/pg-failover.sh promote),
# then hands over to the image's own docker-entrypoint.sh.
#
#   marked primary, data present, no standby.signal  -> start as primary
#   marked primary, data present, standby.signal     -> promotion did not happen yet: start as standby (safe)
#   marked primary, empty data directory             -> initdb (the image's normal first start)
#   not primary,    empty data directory             -> pg_basebackup from the primary (slot ep_<node>), standby
#   not primary,    standby.signal                   -> start as standby, following the marked primary
#   not primary,    data present, no standby.signal  -> a RETURNING OLD PRIMARY: refuse to start (FENCED). Its data may
#                                                       hold commits the new primary never saw; it must be rewound
#                                                       (scripts/pg-failover.sh rebuild-replica) before it rejoins.
#
# If pg-directory cannot be reached within EP_DIRECTORY_WAIT_S, the last marker this node saw ($PGDATA/ep_node_state)
# is used, else EP_DEFAULT_PRIMARY. Fencing is therefore only as good as the directory: documented in the runbook.
set -euo pipefail

NODE="${EP_NODE:?EP_NODE (postgres | postgres-replica)}"
PGDATA="${PGDATA:-/var/lib/postgresql/data}"
STATE="$PGDATA/ep_node_state"
DIR_HOST="${EP_DIRECTORY_HOST:-pg-directory}"
DIR_DB="${EP_DIRECTORY_DB:-directory}"
WAIT_S="${EP_DIRECTORY_WAIT_S:-30}"
DEFAULT_PRIMARY="${EP_DEFAULT_PRIMARY:-postgres}"
export PGPASSWORD="${POSTGRES_PASSWORD:?}"

log() { echo "[ep-node $NODE] $*" >&2; }
slot_of() { echo "ep_${1//-/_}"; }

read_marker() {
  local deadline=$(( $(date +%s) + WAIT_S )) out
  while :; do
    if out=$(psql -h "$DIR_HOST" -U "$POSTGRES_USER" -d "$DIR_DB" -Atqc "SELECT node FROM core_primary WHERE cluster = 'core'" 2>/dev/null); then
      if [ -n "$out" ]; then echo "$out"; return 0; fi
      log "pg-directory reachable but core_primary is empty (make migrate-directory?)"; break
    fi
    [ "$(date +%s)" -ge "$deadline" ] && { log "pg-directory unreachable for ${WAIT_S}s"; break; }
    sleep 1
  done
  if [ -s "$STATE" ]; then log "using the last marker seen: $(cat "$STATE")"; cat "$STATE"; return 0; fi
  log "no marker known: assuming EP_DEFAULT_PRIMARY=$DEFAULT_PRIMARY"
  echo "$DEFAULT_PRIMARY"
}

# libpq password file for the walreceiver and pg_basebackup (HOME of the postgres user); never on the command line
write_pgpass() {
  local home=/var/lib/postgresql
  umask 077
  printf '*:5432:*:%s:%s\n' "$POSTGRES_USER" "$POSTGRES_PASSWORD" > "$home/.pgpass"
  chown postgres:postgres "$home/.pgpass"
}

ensure_slot() { # on the primary, for this node
  local primary=$1 slot; slot=$(slot_of "$NODE")
  if psql -h "$primary" -U "$POSTGRES_USER" -d postgres -Atqc \
      "SELECT pg_create_physical_replication_slot('$slot', true) WHERE NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '$slot')" >/dev/null 2>&1; then
    log "slot $slot present on $primary"
  else
    log "could not check slot $slot on $primary (unreachable?): the standby retries the connection by itself"
  fi
}

PRIMARY=$(read_marker | tail -1)
log "marked primary: $PRIMARY"
write_pgpass

EXTRA=()
if [ "$NODE" = "$PRIMARY" ]; then
  if [ -f "$PGDATA/standby.signal" ]; then
    log "marked primary but still a standby (promotion pending or interrupted): starting as STANDBY; run scripts/pg-failover.sh promote"
    PEER=$([ "$NODE" = postgres ] && echo postgres-replica || echo postgres)
    EXTRA=(-c "primary_conninfo=host=$PEER port=5432 user=$POSTGRES_USER application_name=$NODE" -c "primary_slot_name=$(slot_of "$NODE")")
  else
    log "starting as PRIMARY"
  fi
else
  if [ ! -s "$PGDATA/PG_VERSION" ]; then
    log "empty data directory: pg_basebackup from $PRIMARY"
    mkdir -p "$PGDATA" && chown postgres:postgres "$PGDATA" && chmod 700 "$PGDATA"
    until pg_isready -h "$PRIMARY" -U "$POSTGRES_USER" -q; do log "waiting for $PRIMARY"; sleep 2; done
    ensure_slot "$PRIMARY"
    gosu postgres pg_basebackup -h "$PRIMARY" -U "$POSTGRES_USER" -D "$PGDATA" -X stream -S "$(slot_of "$NODE")" -R -c fast -P
  elif [ ! -f "$PGDATA/standby.signal" ]; then
    log "FENCED: $PRIMARY is the primary (pg-directory core_primary) and this node has no standby.signal."
    log "FENCED: this is a returning old primary; starting it would be split brain. Rewind it first:"
    log "FENCED:   scripts/pg-failover.sh rebuild-replica   (pg_rewind against $PRIMARY, then it rejoins as a standby)"
    echo "$PRIMARY" > "$STATE"
    exec sleep infinity
  fi
  ensure_slot "$PRIMARY"
  log "starting as STANDBY of $PRIMARY"
  EXTRA=(-c "primary_conninfo=host=$PRIMARY port=5432 user=$POSTGRES_USER application_name=$NODE" -c "primary_slot_name=$(slot_of "$NODE")")
fi

# remember the marker for directory outages; never in an empty data directory (initdb needs it empty)
if [ -s "$PGDATA/PG_VERSION" ]; then echo "$PRIMARY" > "$STATE"; chown postgres:postgres "$STATE" 2>/dev/null || true; fi
exec docker-entrypoint.sh "$@" "${EXTRA[@]}"
