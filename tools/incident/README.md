# incident (Stage 7 step 11, S7-F11)

Tools for an incident and its postmortem. The process (when to declare, roles, comms, when a postmortem is due):
[docs/runbooks/incident-response.md](../../docs/runbooks/incident-response.md).

```bash
make incident-timeline FROM=2026-12-14T09:45Z TO=2026-12-14T10:30Z [SAVE=.run/incident-x.md] [SOURCES=alert,k8s,helm]
make incident-budget SLO=ingest-availability FROM=... TO=...
make incident-actions FILE=docs/postmortems/2026-12-14-rollout-503s.md [CREATE=1 | CHECKLIST=1]
make postmortem-check
```

| Command | Reads | Gives |
| --- | --- | --- |
| `timeline` | Prometheus `ALERTS` (the alert history: Alertmanager keeps only active alerts), Kubernetes events and container terminations, Helm history, `deploy.sh` records, rollout-audit runs, chaos runs, Grafana annotations (optional), `docs/postmortems/working-notes.md` | one Markdown table, sorted, with suggested phases (detection, mitigation, resolution) |
| `budget` | the SLO's good / total selectors from `deploy/observability/slo.yaml` over the window | bad requests, error ratio, share of the 30-day budget, minutes of equivalent full outage |
| `actions` | the postmortem's Action items table | GitHub issues (labels `postmortem`, `action-item`) with the links written back; dry run by default; or a checklist in the file |
| `check` | `docs/postmortems/<date>-<slug>.md` | fails on a missing section, an item without owner or due date, an overdue item without "Verified by" |

Kubernetes keeps events for about an hour: save the timeline (`SAVE=`) soon after an incident. A source that is
unreachable (no cluster, no Grafana) is reported and skipped.
