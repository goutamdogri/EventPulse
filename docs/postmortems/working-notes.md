# Working notes (Stage 7 step 11.2)

Keep this open while running steps 9 and 10 on the cluster (rollout audits, rollback drills, chaos self-tests). When
something fails or surprises you, write a line **at the time**, not afterwards:

    - 2026-12-14T10:02Z [detection] rollout-audit ingest-api: 37 failed requests (503) during the restart
    - 2026-12-14T10:09Z [diagnosis] k6 log: all failures within 3 s of each old pod's SIGTERM
    - 2026-12-14T10:20Z [mitigation] preStop 8 -> 12 s; rerun

Format: `- <UTC time, ISO 8601> [detection|diagnosis|mitigation|resolution] <what you saw, tried or decided>`. The
phase tag is optional. `tools/incident timeline` merges these lines with the alerts, Kubernetes events, Helm
history, deploys, rollouts and chaos runs of the same window. The first real failure becomes the postmortem
(`docs/postmortems/<date>-<slug>.md` from TEMPLATE.md).

## Notes

