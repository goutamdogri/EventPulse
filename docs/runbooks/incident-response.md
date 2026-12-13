# Runbook: incident response (S7-F11)

What to do when something pages, or when you notice users are hurt before anything pages. Alert-specific steps are
in the runbook each alert links (`docs/runbooks/<alert>.md`); this page covers the process around them.

## When to declare an incident

Declare (write the first line of the working notes, below) when **any** of these is true:

- a page fired (severity `page`: burn-rate alerts, `AcknowledgedEventLost`, data-plane loss; see `docs/alerts.md`);
- users are hurt and nothing paged (that is a monitoring gap, and an action item);
- an acknowledged event may be lost (the audit, the canary);
- a deploy or a chaos run went wrong in a way you did not expect;
- you are unsure. Declaring is cheap; an undeclared incident has no timeline.

## Roles (one person can hold all of them; name them anyway)

| Role | Does | Does not |
| --- | --- | --- |
| **Incident lead** | owns the decision on what to try next; declares, keeps time, decides when it is over | debug in depth |
| **Operator** | runs the commands (rollback, scale, failover), one at a time, says what before doing it | improvise changes nobody asked for |
| **Scribe** | writes every observation, decision and command with its UTC time in `docs/postmortems/working-notes.md` | filter "unimportant" things |
| **Comms** | posts updates (template below) every 30 min for pages, at each phase change otherwise | guess at causes in public |

## The first 10 minutes

1. **Notes:** `- <UTC> [detection] <what fired or what you saw>`.
2. **Impact:** what is hurting, measured, not guessed:
   - which SLO dashboard is red;
   - `make incident-budget SLO=<slo> FROM=-1h TO=now`;
   - the canary (`ep_canary_lost_total`).
3. **What changed:** deploys and rollbacks (`make incident-timeline FROM=-2h TO=now`), chaos runs, config changes.
   - The fastest mitigation for "it started with a deploy" is a rollback ([rollback.md](rollback.md)).
   - Roll back first, investigate after.
4. **Mitigate before you fully understand:** roll back, scale up, fail over (the alert's runbook). Write each step
   in the notes with its time.

## Comms template

```
[INCIDENT <short name>] <investigating | identified | mitigated | resolved>   <UTC time>
Impact: <who/what is affected, since when; error rate / latency / lag numbers>
Cause: <unknown | suspected X | confirmed X>
Doing: <the current action>   Next update: <UTC time>
```

## When it is over

- **Resolved:** the steady state holds (SLO dashboard green, lag back, canary clean) for 30 minutes. Write
  `[resolution]` in the notes.
- **Save the timeline now.** Kubernetes events expire after about an hour:

  ```bash
  make incident-timeline FROM=<start - 15m> TO=<end + 15m> SAVE=.run/incident-<slug>.md
  ```

## When to write a postmortem

Always, for any of these:

- a page that burned **more than 5 % of an error budget**;
- **any acknowledged event lost**;
- **any rollback in the cloud**;
- a chaos run that hurt more than its hypothesis said, or needed human action not in a runbook.

Optional, but cheap, for the rest.

## Writing it

1. Copy [TEMPLATE.md](../postmortems/TEMPLATE.md) to `docs/postmortems/<yyyy-mm-dd>-<slug>.md`.
2. Timeline: `make incident-timeline FROM=... TO=...`, trimmed; merge the working notes; set the phases.
3. Budget: `make incident-budget SLO=... FROM=... TO=...` for each SLO hit.
4. Root cause, contributing factors, went well / poorly / lucky. Blameless: the question is "what allowed this",
   never "who".
5. Action items, each with an owner and a due date. Then track them:
   - `make incident-actions FILE=<file>` prints the GitHub issues it would open;
   - `CREATE=1` opens them and writes the links back;
   - `CHECKLIST=1` tracks them in the file instead.
6. Close each item with its proof (the commit, test or run) in "Verified by". `make postmortem-check` fails
   on items without owner or due date, and on overdue items that are not verified.
7. Add a row to [docs/postmortems/README.md](../postmortems/README.md).
