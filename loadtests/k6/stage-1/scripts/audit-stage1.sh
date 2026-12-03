#!/usr/bin/env bash
# HISTORICAL (S4-F9): Stage 1-2 experiment code, kept as the record of how it was run. It uses the Postgres events
# sink (consumer-sink, table `events`), which was retired in Stage 4: the table is events_stage3_archive and the service
# is gone. To run it again, check out the tag temp-stage-3-complete.
# usage: audit-stage1.sh path/to/k6-summary.json
set -Eeuo pipefail

SUMMARY="${1:?k6 summary json}"
SENT=$(jq '(.metrics.ep_accepted.count // .metrics.ep_accepted.values.count // 0)' "$SUMMARY")

ROWS=$(docker exec ep-postgres psql -U eventpulse -d eventpulse -tAc "select count(*) from events")
echo "202 responses: $SENT | rows in table: $ROWS | diff: $((SENT - ROWS))"

[[ "$SENT" -eq "$ROWS" ]] && echo "AUDIT OK" || { echo "AUDIT MISMATCH (a finding, not noise)"; exit 1; }
