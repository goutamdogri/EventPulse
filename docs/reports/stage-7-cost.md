# Stage 7 cloud cost (Artifact 7)

One row per test session, written by `make cloud-cost-report` (scripts/cloud/cost-report.sh) a day after the session:
the billed cost from Cost Explorer filtered by the `session` tag, divided by the hours the environment existed, next
to the estimate `make cloud-up` printed and the leak check's result. Details per session:
`docs/generated/cost/session-<id>.json`. The budget alerts are at $10 / $25 / $50 per month, the hard cap at $60
(deploy/terraform/envs/account).

| Session | Env | Created (UTC) | Hours | Cost (USD) | USD / hour | Estimate USD / hour | Leak check |
| --- | --- | --- | --- | --- | --- | --- | --- |
