#!/bin/sh
# Stage 6 (S6-F3, S6-F2): render the PgBouncer config into /tmp/pgbouncer from the template and the environment.
# Called by entrypoint.sh at start and by scripts/pg-failover.sh (then RELOAD) after it changes /state/core-hosts.
set -eu
: "${POSTGRES_USER:?}" "${POSTGRES_PASSWORD:?}"
CORE_PRIMARY=postgres
CORE_REPLICA=postgres-replica
# shellcheck disable=SC1091
[ -f /state/core-hosts ] && . /state/core-hosts
# Stage 7 (Kubernetes): /state is a ConfigMap there, which reaches a running pod only after up to a minute;
# scripts/k8s/pg-failover.sh also writes the new hosts here for an immediate RELOAD (never present in compose)
# shellcheck disable=SC1091
[ -f /tmp/pgbouncer/core-hosts ] && . /tmp/pgbouncer/core-hosts
mkdir -p /tmp/pgbouncer
umask 077
printf '"%s" "%s"\n' "$POSTGRES_USER" "$POSTGRES_PASSWORD" > /tmp/pgbouncer/userlist.txt
sed -e "s/@@APP_USER@@/$POSTGRES_USER/g" -e "s/@@CORE_PRIMARY@@/$CORE_PRIMARY/g" -e "s/@@CORE_REPLICA@@/$CORE_REPLICA/g" \
  /etc/pgbouncer-template/pgbouncer.ini > /tmp/pgbouncer/pgbouncer.ini.new
mv /tmp/pgbouncer/pgbouncer.ini.new /tmp/pgbouncer/pgbouncer.ini
echo "pgbouncer config rendered: core primary=$CORE_PRIMARY replica=$CORE_REPLICA" >&2
