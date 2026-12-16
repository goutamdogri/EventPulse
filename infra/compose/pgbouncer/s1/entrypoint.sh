#!/bin/sh
# S1 (Stage 6 experiment): render pgbouncer-s1.ini and the auth file into /tmp/pgbouncer from the environment, then
# run PgBouncer. Same idea as ../entrypoint.sh + ../render.sh (nothing secret is committed), without the core-hosts
# failover state, which pg-s1 does not have.
set -eu
: "${POSTGRES_USER:?}" "${POSTGRES_PASSWORD:?}"
POOL_SIZE="${POOL_SIZE:-20}"
MAX_CLIENT_CONN="${MAX_CLIENT_CONN:-2000}"
# S2 knobs (defaults = S1's config)
SESSION_POOL_SIZE="${SESSION_POOL_SIZE:-5}"
MAX_PREPARED_STATEMENTS="${MAX_PREPARED_STATEMENTS:-200}"
SERVER_RESET_QUERY_ALWAYS="${SERVER_RESET_QUERY_ALWAYS:-0}"
IDLE_TRANSACTION_TIMEOUT="${IDLE_TRANSACTION_TIMEOUT:-30}"
QUERY_WAIT_TIMEOUT="${QUERY_WAIT_TIMEOUT:-120}"
mkdir -p /tmp/pgbouncer
umask 077
# PgBouncer reads the plain password and does SCRAM with the client and with Postgres itself.
printf '"%s" "%s"\n' "$POSTGRES_USER" "$POSTGRES_PASSWORD" > /tmp/pgbouncer/userlist.txt
sed -e "s/@@APP_USER@@/$POSTGRES_USER/g" -e "s/@@POOL_SIZE@@/$POOL_SIZE/g" -e "s/@@MAX_CLIENT_CONN@@/$MAX_CLIENT_CONN/g" \
  -e "s/@@SESSION_POOL_SIZE@@/$SESSION_POOL_SIZE/g" -e "s/@@MAX_PREPARED_STATEMENTS@@/$MAX_PREPARED_STATEMENTS/g" \
  -e "s/@@SERVER_RESET_QUERY_ALWAYS@@/$SERVER_RESET_QUERY_ALWAYS/g" -e "s/@@IDLE_TRANSACTION_TIMEOUT@@/$IDLE_TRANSACTION_TIMEOUT/g" \
  -e "s/@@QUERY_WAIT_TIMEOUT@@/$QUERY_WAIT_TIMEOUT/g" \
  /etc/pgbouncer-s1/pgbouncer-s1.ini > /tmp/pgbouncer/pgbouncer.ini
echo "pgbouncer-s1: pool_size=$POOL_SIZE session_pool_size=$SESSION_POOL_SIZE max_client_conn=$MAX_CLIENT_CONN max_prepared_statements=$MAX_PREPARED_STATEMENTS server_reset_query_always=$SERVER_RESET_QUERY_ALWAYS idle_transaction_timeout=$IDLE_TRANSACTION_TIMEOUT query_wait_timeout=$QUERY_WAIT_TIMEOUT" >&2
exec pgbouncer /tmp/pgbouncer/pgbouncer.ini
