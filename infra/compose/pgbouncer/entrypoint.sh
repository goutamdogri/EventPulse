#!/bin/sh
# Stage 6 (S6-F3): render the PgBouncer config and auth file from the environment, then run PgBouncer.
# The auth file holds the plain password (PgBouncer then performs SCRAM with both the client and Postgres); it lives
# in /tmp inside the container only.
set -eu
: "${POSTGRES_USER:?}" "${POSTGRES_PASSWORD:?}"
mkdir -p /tmp/pgbouncer
umask 077
printf '"%s" "%s"\n' "$POSTGRES_USER" "$POSTGRES_PASSWORD" > /tmp/pgbouncer/userlist.txt
sed "s/@@APP_USER@@/$POSTGRES_USER/g" /etc/pgbouncer-template/pgbouncer.ini > /tmp/pgbouncer/pgbouncer.ini
exec pgbouncer /tmp/pgbouncer/pgbouncer.ini
