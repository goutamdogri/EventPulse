#!/usr/bin/env bash
# Stage 7 step 7b (S7-F7): the deploy history of an environment, kept as GitHub deployments (gh api). The CD
# workflow (.github/workflows/deploy.yml) records every deploy here; the payload of a deployment holds the version
# and the image digests, so "the previous released version" is the last deployment whose latest status is success.
#
#   scripts/ci/deployments.sh last <env> [out.json]        the last successful deploy: {version, digests} (exit 1: none)
#   scripts/ci/deployments.sh create <env> <ref> <payload.json>   -> the deployment id
#   scripts/ci/deployments.sh status <id> <state> [description]   state: in_progress | success | failure | error
#   scripts/ci/deployments.sh frequency <env> [days]        successful deploys in the last N days (default 7)
# Needs gh with a token that can read and write deployments (GH_TOKEN; the workflow's GITHUB_TOKEN with
# `deployments: write`) and GITHUB_REPOSITORY (owner/name; else the repo of the current checkout).
set -euo pipefail
REPO=${GITHUB_REPOSITORY:-$(gh repo view --json nameWithOwner -q .nameWithOwner)}
api() { gh api -H 'Accept: application/vnd.github+json' "$@"; }

latest_state() { api "repos/$REPO/deployments/$1/statuses?per_page=1" --jq '.[0].state // ""'; }

case "${1:-}" in
  last)
    env=${2:?env}; out=${3:-/dev/stdout}
    # newest first; the first one of ours (a payload with a version: a job with `environment:` makes empty ones)
    # whose latest status is success
    for id in $(api "repos/$REPO/deployments?environment=$env&per_page=50" --jq '.[] | select(.payload.version? != null) | .id'); do
      if [ "$(latest_state "$id")" = success ]; then
        api "repos/$REPO/deployments/$id" --jq '.payload' >"$out"
        exit 0
      fi
    done
    exit 1 ;;
  create)
    env=${2:?env}; ref=${3:?ref}; payload=${4:?payload.json}
    jq -n --arg env "$env" --arg ref "$ref" --slurpfile p "$payload" \
      '{ref: $ref, environment: $env, payload: $p[0], auto_merge: false, required_contexts: [], description: "deploy \($p[0].version)"}' |
      api -X POST "repos/$REPO/deployments" --input - --jq '.id' ;;
  status)
    id=${2:?id}; state=${3:?state}; desc=${4:-}
    url="${GITHUB_SERVER_URL:-https://github.com}/$REPO/actions/runs/${GITHUB_RUN_ID:-0}"
    api -X POST "repos/$REPO/deployments/$id/statuses" -f state="$state" -f log_url="$url" -f description="${desc:0:140}" >/dev/null ;;
  frequency)
    env=${2:?env}; days=${3:-7}; since=$(date -u -d "-$days days" +%Y-%m-%dT%H:%M:%SZ); n=0
    for id in $(api "repos/$REPO/deployments?environment=$env&per_page=100" --jq ".[] | select(.created_at >= \"$since\" and .payload.version? != null) | .id"); do
      [ "$(latest_state "$id")" = success ] && n=$((n + 1))
    done
    echo "$n" ;;
  *) sed -n '2,12p' "$0"; exit 2 ;;
esac
