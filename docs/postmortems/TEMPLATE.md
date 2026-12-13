# Postmortem: <one line: what users saw>

<!--
Copy to docs/postmortems/<yyyy-mm-dd>-<slug>.md (the day it started). Blameless: describe what the system and the
process allowed, never who "should have known". Fill it with real numbers from the tools, not from memory:
  make incident-timeline FROM=<start - 15 min> TO=<end + 15 min>       the Timeline table (edit the phases)
  make incident-budget SLO=ingest-availability FROM=... TO=...          the budget line of the Summary
  make incident-actions FILE=docs/postmortems/<file>.md [CREATE=1]      the action items as GitHub issues
  make postmortem-check                                                  owners, due dates, verification
Delete this comment when done.
-->

Status: draft | final · Date: YYYY-MM-DD · Author: <name> · Severity: <page | ticket> · Environment: <local k3d | cloud-test>

## Summary and impact

- **What happened:** two or three sentences, symptom first.
- **Who or what was affected:** tenants, requests, events (counts), which SLOs.
- **How long:** start → detected → mitigated → resolved (minutes each).
- **Error budget burned:** <SLO>: <x> % of the 30-day budget (`incident budget`); <n> bad requests; <m> minutes of
  equivalent full outage.
- **Data:** acknowledged events lost: <0 | n> (audit); duplicates: <n>.

## Timeline

All times UTC. From `incident timeline`, trimmed to what matters, with the phase of each line: detection, diagnosis,
mitigation, resolution.

| Time (UTC) | Phase | Source | What | Detail |
| --- | --- | --- | --- | --- |
|  |  |  |  |  |

**Time to detect:** <start → first alert / first human notice>. **Time to mitigate:** <…>. **Time to resolve:** <…>.

## Root cause and contributing factors

- **Root cause:** the one change or condition without which this would not have happened.
- **Contributing factors:** what made it possible, bigger, longer, or harder to see (settings, missing alerts,
  dashboards, tooling, process).
- **Trigger:** what started it (a deploy, a chaos run, a load step).

## What went well

-

## What went poorly

-

## Where we got lucky

-

## Action items

Each one: an owner, a due date, a tracking link (`incident actions`), and once done, how it was **verified** (the
commit, test or run that proves it). `make postmortem-check` fails on an item without owner or due date, and on an
item past its due date without verification.

| # | Action | Owner | Due | Tracking | Verified by |
| --- | --- | --- | --- | --- | --- |
| 1 |  |  | YYYY-MM-DD |  |  |

## Supporting material

- Working notes: [working-notes.md](working-notes.md) (the entries of this incident)
- Runs, records, dashboards: links
