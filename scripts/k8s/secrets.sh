#!/usr/bin/env bash
# Stage 7 step 3b (part of make k8s-up): the Secrets of a local or CI cluster, generated ONCE per cluster (random
# passwords and keys) and never printed. The charts reference them by name only; nothing secret is in the repo or in
# a values file. In the cloud the same names are created from AWS SSM Parameter Store by the cluster bootstrap (8a).
#
#   ep-data           ep-postgres       POSTGRES_USER, POSTGRES_PASSWORD
#                     ep-clickhouse     CLICKHOUSE_USER, CLICKHOUSE_PASSWORD, CLICKHOUSE_READER_PASSWORD, CLICKHOUSE_QUERY_API_PASSWORD
#   ep-app            ep-db             DATABASE_URL (PgBouncer, core), DATABASE_URL_DIRECT (core Postgres), DIRECTORY_URL
#                                       (PgBouncer), DIRECTORY_URL_DIRECT (pg-directory), SHARD_URLS (s1..s4, direct),
#                                       POSTGRES_USER, POSTGRES_PASSWORD
#                     ep-clickhouse     (copy of ep-data's)
#                     ep-app            API_KEYS (key:tenant,...: smoke, demo, __probe, __canary), ADMIN_API_KEY,
#                                       WEBHOOK_SECRET_KEY, CURSOR_SECRET, PROBE_API_KEY, MIGRATOR_ADMIN_KEY, SMOKE_API_KEY,
#                                       CANARY_API_KEY
#   ep-observability  ep-grafana-admin  admin-user, admin-password
#
# Idempotent: an existing Secret is kept (the databases were initialised with its passwords); the derived ones are
# rebuilt from it. ROTATE is not supported here: delete the cluster (make k8s-down) for new passwords.
set -euo pipefail
cd "$(dirname "$0")/../.."
export LOG_TAG=secrets
# shellcheck source=scripts/k8s/lib.sh
. scripts/k8s/lib.sh
DATA_NS=${DATA_NS:-ep-data}

rnd() { openssl rand -hex "${1:-24}"; }
exists() { k -n "$1" get secret "$2" >/dev/null 2>&1; }
get() { k -n "$1" get secret "$2" -o jsonpath="{.data.$3}" | base64 -d; }
# create a Secret from KEY=VALUE pairs on stdin (never on the command line: no values in `ps` or shell history)
put() {
  local ns=$1 name=$2 tmp
  tmp=$(mktemp -d); trap 'rm -rf "$tmp"' RETURN
  chmod 700 "$tmp"
  cat >"$tmp/env"
  k -n "$ns" create secret generic "$name" --from-env-file="$tmp/env" --dry-run=client -o yaml \
    | k label --local -f - app.kubernetes.io/part-of=eventpulse -o yaml | k apply -f - >/dev/null
}

for ns in "$DATA_NS" ep-app ep-observability; do k get namespace "$ns" >/dev/null 2>&1 || die "namespace $ns missing: helmfile apply the ep-cluster release first"; done

if exists "$DATA_NS" ep-postgres; then log "ep-postgres: kept"; else
  put "$DATA_NS" ep-postgres <<<"POSTGRES_USER=eventpulse
POSTGRES_PASSWORD=$(rnd)"
  log "ep-postgres: created"
fi
if exists "$DATA_NS" ep-clickhouse; then log "ep-clickhouse: kept"; else
  put "$DATA_NS" ep-clickhouse <<<"CLICKHOUSE_USER=eventpulse
CLICKHOUSE_PASSWORD=$(rnd)
CLICKHOUSE_READER_PASSWORD=$(rnd)
CLICKHOUSE_QUERY_API_PASSWORD=$(rnd)"
  log "ep-clickhouse: created"
fi

U=$(get "$DATA_NS" ep-postgres POSTGRES_USER)
P=$(get "$DATA_NS" ep-postgres POSTGRES_PASSWORD)
B="pgbouncer.$DATA_NS.svc:6432"
pg() { echo "postgres://$U:$P@$1.$DATA_NS.svc:5432/$2"; }
put ep-app ep-db <<<"POSTGRES_USER=$U
POSTGRES_PASSWORD=$P
DATABASE_URL=postgres://$U:$P@$B/eventpulse
DATABASE_URL_DIRECT=$(pg postgres eventpulse)
DIRECTORY_URL=postgres://$U:$P@$B/directory
DIRECTORY_URL_DIRECT=$(pg pg-directory directory)
SHARD_URLS=s1=$(pg postgres eventpulse),s2=$(pg pg-shard-2 eventpulse),s3=$(pg pg-shard-3 eventpulse),s4=$(pg pg-shard-4 eventpulse)"
log "ep-db: written (derived from ep-postgres)"

ch_env=""
for key in CLICKHOUSE_USER CLICKHOUSE_PASSWORD CLICKHOUSE_READER_PASSWORD CLICKHOUSE_QUERY_API_PASSWORD; do
  ch_env+="$key=$(get "$DATA_NS" ep-clickhouse "$key")"$'\n'
done
put ep-app ep-clickhouse <<<"${ch_env%$'\n'}"
log "ep-clickhouse (ep-app): written (copy of $DATA_NS)"

if exists ep-app ep-app; then log "ep-app: kept"; else
  smoke="ep_smoke_$(rnd 16)"; probe="ep_probe_$(rnd 16)"; demo="ep_demo_$(rnd 16)"; canary="ep_canary_$(rnd 16)"
  put ep-app ep-app <<<"API_KEYS=$smoke:smoke,$demo:demo,$probe:__probe,$canary:__canary
SMOKE_API_KEY=$smoke
PROBE_API_KEY=$probe
CANARY_API_KEY=$canary
ADMIN_API_KEY=$(rnd)
WEBHOOK_SECRET_KEY=$(rnd 32)
CURSOR_SECRET=$(rnd)
MIGRATOR_ADMIN_KEY=$(rnd)"
  log "ep-app: created (tenants smoke, demo, __probe, __canary)"
fi

if exists ep-observability ep-grafana-admin; then log "ep-grafana-admin: kept"; else
  put ep-observability ep-grafana-admin <<<"admin-user=admin
admin-password=$(rnd 16)"
  log "ep-grafana-admin: created"
fi
log "read a value with: kubectl --context $KCTX -n <namespace> get secret <name> -o jsonpath='{.data.<KEY>}' | base64 -d"
