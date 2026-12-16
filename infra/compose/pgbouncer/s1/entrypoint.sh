#!/bin/sh
# S1 (Stage 6 experiment): render pgbouncer-s1.ini and the auth file into /tmp/pgbouncer from the environment, then
# run PgBouncer. Same idea as ../entrypoint.sh + ../render.sh (nothing secret is committed), without the core-hosts
# failover state, which pg-s1 does not have.
set -eu
: "${POSTGRES_USER:?}" "${POSTGRES_PASSWORD:?}"
POOL_SIZE="${POOL_SIZE:-20}"
MAX_CLIENT_CONN="${MAX_CLIENT_CONN:-2000}"
mkdir -p /tmp/pgbouncer
umask 077
# PgBouncer reads the plain password and does SCRAM with the client and with Postgres itself.
printf '"%s" "%s"\n' "$POSTGRES_USER" "$POSTGRES_PASSWORD" > /tmp/pgbouncer/userlist.txt
sed -e "s/@@APP_USER@@/$POSTGRES_USER/g" -e "s/@@POOL_SIZE@@/$POOL_SIZE/g" -e "s/@@MAX_CLIENT_CONN@@/$MAX_CLIENT_CONN/g" \
  /etc/pgbouncer-s1/pgbouncer-s1.ini > /tmp/pgbouncer/pgbouncer.ini
echo "pgbouncer-s1: pool_size=$POOL_SIZE max_client_conn=$MAX_CLIENT_CONN" >&2
exec pgbouncer /tmp/pgbouncer/pgbouncer.ini
