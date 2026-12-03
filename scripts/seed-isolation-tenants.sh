#!/usr/bin/env bash
# S5-F10 (step 7): tenants for loadtests/k6/multi-tenant.js. Creates N normal tenants (iso_normal_0..N-1) and one
# flood tenant (iso_flood) in the dev database, sets their limits and creates one API key each through the admin API
# (ADMIN_URL, ADMIN_API_KEY from services/admin-api/.env), and writes the keys to .run/isolation-tenants.env:
#   NORMAL_KEYS=key0,key1,...   FLOOD_KEY=...   FLOOD_RATE=...
# Idempotent for the tenants and limits; every run creates new keys (old ones stay valid; revoke with the admin API).
#   scripts/seed-isolation-tenants.sh [N=5] [NORMAL_RATE=200] [FLOOD_RATE=20]
set -euo pipefail
cd "$(dirname "$0")/.."
N="${1:-5}"; NORMAL_RATE="${2:-200}"; FLOOD_RATE="${3:-20}"
set -a; . infra/compose/.env; [ -f services/admin-api/.env ] && . services/admin-api/.env; set +a
ADMIN_URL="${ADMIN_URL:-http://localhost:${PORT:-8020}}"
: "${ADMIN_API_KEY:?ADMIN_API_KEY (services/admin-api/.env)}"

tenants=(iso_flood)
for i in $(seq 0 $((N - 1))); do tenants+=("iso_normal_$i"); done
values=""
for t in "${tenants[@]}"; do values+="('$t','$t'),"; done
docker exec ep-postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -qc "INSERT INTO tenants (tenant_id, name) VALUES ${values%,} ON CONFLICT DO NOTHING"

admin() { curl -fsS -X "$1" "$ADMIN_URL$2" -H "Authorization: Bearer $ADMIN_API_KEY" -H 'content-type: application/json' ${3:+-d "$3"}; }
limits() { printf '{"rate_per_s":%s,"burst":%s,"max_payload_bytes":4096,"max_inflight":64,"action_rate_per_min":60,"action_concurrency":4,"max_rules":100}' "$1" "$2"; }
key() { admin POST "/v1/admin/tenants/$1/api-keys" '{"label":"isolation"}' | node -e 'let s="";process.stdin.on("data",d=>s+=d).on("end",()=>console.log(JSON.parse(s).api_key))'; }

admin PUT /v1/admin/tenants/iso_flood/limits "$(limits "$FLOOD_RATE" "$FLOOD_RATE")" >/dev/null
flood_key=$(key iso_flood)
normal_keys=()
for i in $(seq 0 $((N - 1))); do
  admin PUT "/v1/admin/tenants/iso_normal_$i/limits" "$(limits "$NORMAL_RATE" $((NORMAL_RATE * 2)))" >/dev/null
  normal_keys+=("$(key "iso_normal_$i")")
done
mkdir -p .run
{ echo "NORMAL_KEYS=$(IFS=,; echo "${normal_keys[*]}")"; echo "FLOOD_KEY=$flood_key"; echo "FLOOD_RATE=$FLOOD_RATE"; } > .run/isolation-tenants.env
echo "seeded iso_flood (rate $FLOOD_RATE/s) and $N normal tenants (rate $NORMAL_RATE/s); keys in .run/isolation-tenants.env"
