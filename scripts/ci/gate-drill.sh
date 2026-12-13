#!/usr/bin/env bash
# Stage 7 step 7a test (make ci-gate-drill): break each CI gate on purpose and prove that the RIGHT check fails.
#
#   scripts/ci/gate-drill.sh                 local: for every gate, apply its break to the working tree, run the
#                                            gate's own command (the one the CI job runs), expect a non-zero exit,
#                                            restore the touched files from a backup (other uncommitted work is
#                                            never touched).
#   scripts/ci/gate-drill.sh lint charts     only these gates
#   IMAGES=1 scripts/ci/gate-drill.sh images the image gate locally too (builds ingest-api and scans it: minutes)
#   PUSH=1 scripts/ci/gate-drill.sh          GitHub: one branch ci-drill/<gate> per gate with the break committed,
#                                            pushed, and a DRAFT pull request opened (gh), so the real CI job fails
#                                            on it. Close the PRs and delete the branches afterwards:
#                                            PUSH=1 CLEANUP=1 scripts/ci/gate-drill.sh
#
# Gates and their breaks:
#   lint       a console.log in service code (lint-console, job lint)
#   typecheck  a type error in a package (job lint)
#   unit       a failing unit test in packages/hashring (job unit)
#   schema     an incompatible events.raw-value v3 (required field without default; job schema-check)
#   charts     ingest-api's liveness probe on /readyz (ep-service guard; job charts)
#   rules      slo.yaml changed without make slo-gen (stale generated rules; job rules)
#   terraform  a badly formatted .tf file (terraform fmt -check; job terraform)
#   images     a node package with a known CRITICAL CVE (lodash 4.17.11, CVE-2019-10744) baked into the ingest-api
#              image (trivy; job images)
# Results: .run/ci/gate-drill.tsv (gate, expected, got). Record them in the plan's implementation notes.
set -uo pipefail
cd "$(dirname "$0")/../.." || exit 1
export PATH="${MISE_DATA_DIR:-$HOME/.local/share/mise}/shims:$PATH"
OUT=.run/ci; mkdir -p "$OUT"
ALL=(lint typecheck unit schema charts rules terraform images)
GATES=("$@"); [ ${#GATES[@]} -gt 0 ] || GATES=("${ALL[@]}")
log() { printf '[gate-drill] %s\n' "$*"; }

# --- the breaks (each touches only the files it names) ---
break_lint() { printf '\nexport function ciGateDrill(): void {\n  console.log("ci gate drill");\n}\n' >>services/ingest-api/src/config.ts; }
break_typecheck() { printf '\nexport const ciGateDrill: number = "not a number";\n' >>packages/hashring/src/index.ts; }
break_unit() {
  cat >packages/hashring/src/ci-gate-drill.spec.ts <<'EOF'
// CI gate drill (scripts/ci/gate-drill.sh): this test fails on purpose; it never lands on main.
describe('ci gate drill', () => {
  it('fails', () => {
    expect(1 + 1).toBe(3);
  });
});
EOF
}
break_schema() {
  cp schemas/fixtures/incompatible/required-field-without-default.avsc schemas/events/v3.avsc
  jq '.subjects["events.raw-value"].files += ["events/v3.avsc"]' schemas/subjects.json >schemas/subjects.json.tmp && mv schemas/subjects.json.tmp schemas/subjects.json
}
break_charts() { yq -i '.probes.liveness.path = "/readyz"' deploy/helm/ingest-api/values.yaml; }
break_rules() { sed -i '0,/target: 0.999/s//target: 0.995/' deploy/observability/slo.yaml; }
break_terraform() {
  mkdir -p deploy/terraform/ci-gate-drill
  printf 'variable "drill" {\ntype=string\n    default="x"\n}\n' >deploy/terraform/ci-gate-drill/main.tf
}
break_images() {
  cat >>deploy/docker/Dockerfile.node <<'EOF'
# CI gate drill (scripts/ci/gate-drill.sh): a package with a known CRITICAL CVE; never lands on main.
COPY <<'PKG' /app/node_modules/lodash/package.json
{ "name": "lodash", "version": "4.17.11", "license": "MIT" }
PKG
EOF
}

# --- the gate's own command (what its CI job runs); must exit non-zero after the break ---
check_lint() { make -s lint-console; }
check_typecheck() { pnpm --filter @eventpulse/hashring typecheck; }
check_unit() { pnpm --filter @eventpulse/hashring test; }
check_schema() {
  docker compose -f tools/schema-check/docker-compose.ci.yml up -d --wait >/dev/null 2>&1 || return 0  # can't run: no verdict
  pnpm --filter @eventpulse/schema build >/dev/null
  node tools/schema-check/src/cli.ts check; local rc=$?
  docker compose -f tools/schema-check/docker-compose.ci.yml down -v >/dev/null 2>&1
  return $rc
}
check_charts() { helm dependency build deploy/helm/ingest-api >/dev/null 2>&1; helm template ingest-api deploy/helm/ingest-api >/dev/null; }
check_rules() { node tools/slo-gen/src/cli.ts check; }
check_terraform() { scripts/ci/terraform-check.sh; }
check_images() { scripts/k8s/images.sh ingest-api && scripts/k8s/images-scan.sh ingest-api; }

# files a break edits (backed up before, copied back after) and files it creates (removed after)
EDITED=(services/ingest-api/src/config.ts packages/hashring/src/index.ts schemas/subjects.json deploy/helm/ingest-api/values.yaml deploy/observability/slo.yaml deploy/docker/Dockerfile.node)
CREATED=(packages/hashring/src/ci-gate-drill.spec.ts schemas/events/v3.avsc schemas/subjects.json.tmp deploy/terraform/ci-gate-drill)
BACKUP=$OUT/gate-drill-backup
backup() { rm -rf "$BACKUP"; for f in "${EDITED[@]}"; do mkdir -p "$BACKUP/$(dirname "$f")"; cp -p "$f" "$BACKUP/$f"; done; }
# the failure a gate must show (proof it failed for the RIGHT reason, not a missing tool or dependency)
declare -A EXPECT=(
  [lint]='no-console' [typecheck]='TS2322' [unit]='ci-gate-drill' [schema]='FAIL events.raw-value'
  [charts]='liveness probe must be /healthz' [rules]='STALE deploy/observability/rules/slo.generated.yml'
  [terraform]='FAIL fmt' [images]='CVE-2019-10744'
)

restore() {
  [ -d "$BACKUP" ] || return 0
  for f in "${EDITED[@]}"; do cp -p "$BACKUP/$f" "$f"; done
  rm -rf "${CREATED[@]}"
  rmdir deploy/terraform 2>/dev/null || true
}

if [ "${PUSH:-0}" = 1 ]; then
  command -v gh >/dev/null || { log "gh (GitHub CLI) is required for PUSH=1"; exit 2; }
  base=$(git rev-parse --abbrev-ref HEAD)
  if [ "${CLEANUP:-0}" = 1 ]; then
    for g in "${GATES[@]}"; do
      gh pr close "ci-drill/$g" --delete-branch >/dev/null 2>&1 && log "closed ci-drill/$g" || log "no PR for ci-drill/$g"
      git branch -D "ci-drill/$g" >/dev/null 2>&1 || true
    done
    exit 0
  fi
  [ -z "$(git status --porcelain --untracked-files=no)" ] || { log "the working tree has changes: commit or stash them first"; exit 2; }
  for g in "${GATES[@]}"; do
    git switch -q -c "ci-drill/$g" "$base" || { log "branch ci-drill/$g exists (CLEANUP=1 first)"; exit 1; }
    "break_$g"
    git add -A && git commit -q -m "ci gate drill: break the $g gate (must fail CI; never merge)"
    git push -q -u origin "ci-drill/$g"
    gh pr create --draft --base "$base" --head "ci-drill/$g" --title "CI gate drill: $g (must fail, never merge)" \
      --body "Opened by scripts/ci/gate-drill.sh. Expected: the \`$g\` gate fails. Close with \`PUSH=1 CLEANUP=1 scripts/ci/gate-drill.sh $g\`." >/dev/null
    log "ci-drill/$g pushed, draft PR opened"
    git switch -q "$base"
  done
  log "watch the runs: gh pr checks ci-drill/<gate>"
  exit 0
fi

for f in "${CREATED[@]}"; do [ ! -e "$f" ] || { log "$f exists: remove it first (the drill creates and deletes it)"; exit 2; }; done
backup
trap 'restore; rm -rf "$BACKUP"' EXIT
printf 'gate\texpected\tgot\n' >"$OUT/gate-drill.tsv"
fail=0
for g in "${GATES[@]}"; do
  if [ "$g" = images ] && [ "${IMAGES:-0}" != 1 ]; then log "images: skipped locally (IMAGES=1 builds and scans; CI runs it with PUSH=1)"; printf 'images\tfail\tskipped\n' >>"$OUT/gate-drill.tsv"; continue; fi
  # negative control first: the unbroken tree passes the gate (else a failure below proves nothing)
  if [ "${BASELINE:-1}" = 1 ] && ! "check_$g" >"$OUT/gate-drill-$g.baseline.log" 2>&1; then
    log "FAIL  $g: the gate fails on the UNBROKEN tree (see $OUT/gate-drill-$g.baseline.log)"; printf '%s\tfail\tbaseline-fails\n' "$g" >>"$OUT/gate-drill.tsv"; fail=1; continue
  fi
  "break_$g"
  if "check_$g" >"$OUT/gate-drill-$g.log" 2>&1; then got=pass; fail=1; log "FAIL  $g: the gate PASSED its broken input (see $OUT/gate-drill-$g.log)"
  elif grep -qF -- "${EXPECT[$g]}" "$OUT/gate-drill-$g.log"; then got=fail; log "ok    $g: failed as it must: $(grep -m1 -F -- "${EXPECT[$g]}" "$OUT/gate-drill-$g.log" | cut -c1-120)"
  else got=wrong-reason; fail=1; log "FAIL  $g: failed, but not with \"${EXPECT[$g]}\" (see $OUT/gate-drill-$g.log)"; fi
  printf '%s\tfail\t%s\n' "$g" "$got" >>"$OUT/gate-drill.tsv"
  restore
done
[ $fail = 0 ] && log "every gate failed on its bad input" || log "a gate let its bad input through"
exit $fail
