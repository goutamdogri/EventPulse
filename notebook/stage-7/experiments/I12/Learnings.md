# I12 Learnings: who watches the watchers

Monitoring is what tells me something is broken. So when the monitoring itself breaks, nothing tells me, and every dashboard looks calm because there's no data to look bad. Prometheus, Alertmanager and the route to a human are a chain. If any link fails silently, every other alert in the system is switched off with it.

The fix is a check that works the other way round: something that expects a signal all the time and complains when it stops. EventPulse has one, the deadman checker (Stage 7 step 4b). I12 breaks each link of the chain to see whether, and how fast, the deadman notices.

See also: [docs/alerts.md](../../../../docs/alerts.md) and [Explanation.md](Explanation.md) for the purpose and predictions.

## Concepts

**The alerting chain.**
1. Prometheus scrapes targets and evaluates rules every 15 s.
2. A firing rule is sent to Alertmanager.
3. Alertmanager groups, routes and sends notifications to receivers (webhook-sim locally; a pager in real life).

Break Prometheus and nothing is evaluated. Break Alertmanager and nothing is sent. Break the routing and things are sent to the wrong place.

**A dead man's switch.** `Watchdog` is an alert that is always firing (`vector(1)`). Alertmanager routes it (first, alone) to the deadman checker every minute. The deadman counts the time since the last one. After `DEADMAN_SILENCE_MS` (3 min) it alarms by a path that needs none of the chain: an error log and a POST straight to `DEADMAN_ALERT_URL`. It runs in ep-app, not ep-observability, so it doesn't fail along with the namespace it watches.

**Why the heartbeat outlives Prometheus.** Prometheus sends each firing alert with an `endsAt` about 4 x the resend delay (1 min) ahead. If Prometheus stops sending, Alertmanager keeps the alert active until that `endsAt` and keeps notifying on its 1-minute repeat. So after Prometheus dies, the deadman still hears heartbeats for up to ~4 min, then waits its 3 min of silence. The detection time for a dead Prometheus is roughly 4 + 3 = 7 min, not 3.

**Alertmanager down.** Prometheus keeps evaluating and keeps trying to send. Nothing reaches anyone, the Watchdog included, so the deadman alarms ~3 min after the last beat. Alerts that fired meanwhile are re-sent by Prometheus (it resends firing alerts every minute) once Alertmanager is back, so real pages come late, not never. An alert posted only once, like my probe, is lost if it came while Alertmanager was down.

**Misrouting: the failure the deadman can't see.** If the routing sends pages to a receiver nobody reads, everything looks healthy. Prometheus evaluates, Alertmanager sends, and the Watchdog still has its own route to the deadman. Only the pages vanish. A dead man's switch checks that the pipe is connected, not that every branch reaches a human. Catching that needs end-to-end probes of the page route itself, or config checks before deploy (`make alertmanager-test`).

**Probe pages.** A synthetic page posted straight to Alertmanager's API, labelled so it can be found at the receiver. It measures the Alertmanager → receiver leg: posted at t, delivered at t + `group_wait` (30 s) normally. A probe that is accepted but never delivered is a page a human would never have seen.

**Restarting Prometheus.** A stopped Prometheus loses the samples of the outage forever: a gap in every graph and every SLO window. On start it replays its WAL (write-ahead log) to rebuild the in-memory head, and the time and memory that takes grow with the number of active series. That's where cardinality comes back in: more series, a slower and heavier restart.

**High cardinality.** Each distinct label combination is its own series. A label like tenant id on a hot metric multiplies the series by the number of tenants. Prometheus memory grows with the head series. ingest-api folds tenant labels past `TENANT_LABEL_MAX` into `__other__` for this reason.

## Signals and what they mean

- **Deadman heartbeat age.** Normally 0-60 s. Climbing past 60 means no Watchdog arrived; at 180 s it alarms.
- **Deadman alarm.** 1 = the watcher of the watchers fired. When it came, measured from the fault, is the detection time.
- **Probe pages delivered and lost.** Delivered ~30 s after the post means the route to a human works. Lost means that page never reached anyone.
- **Probe posts that failed.** Alertmanager wasn't there to take them.
- **Watchdog firing and targets up.** Prometheus is alive and evaluating.
- **Alerts held by Alertmanager.** Stays up for a few minutes after Prometheus stops: the endsAt grace.
- **Prometheus head series and memory.** Its size; after a restart, how long it took and how much it used.

## Pitfalls

- **Every Prometheus panel is blind during a Prometheus outage.** Including the deadman's own metrics, which are scraped by Prometheus. The watcher in `run.sh` reads the deadman directly for that reason.
- **The deadman alarms by POST to webhook-sim.** Locally that's a recording sink, not a human. In the cloud it points at an external heartbeat service.
- **Probe pages are real pages.** They use the real pager route, so they also land in webhook-sim's `/alerts/page`. They're labelled with the run.
- **The control rewrites the config too.** A no-op misroute makes the same reload as the real one, so a reload hiccup shows up in both.
- **Not covered here:** the cardinality half of the hypothesis. The chaos runner sends one tenant per run, and ingest-api's tenant labels are already on locally with a cap of 500. Seeing a blow-up needs a load spread over many tenants.
