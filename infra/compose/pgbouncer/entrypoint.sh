#!/bin/sh
# Stage 6 (S6-F3): render the PgBouncer config and auth file from the environment (render.sh; the auth file holds the
# plain password, PgBouncer then performs SCRAM with both the client and Postgres, and it lives in /tmp inside the
# container only), then run PgBouncer. /state/core-hosts (S6-F2) says which core node is the primary / replica.
set -eu
sh /etc/pgbouncer-template/render.sh
exec pgbouncer /tmp/pgbouncer/pgbouncer.ini
