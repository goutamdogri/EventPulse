# Runbook: "the dashboard says X" (S9)

The dashboard ([dashboard.md](../dashboard.md)) only says what the gateway and the API tell it
([realtime-protocol.md §9.2](../realtime-protocol.md#92-what-the-client-derives)): each message below names the part
of the system to look at. Start from the words on screen.

Tools: the badge in the header names the transport and the gateway instance on wide screens; `#/debug` shows the
connection and the last 150 frames; the gateway's side is [realtime-gateway.md](realtime-gateway.md).

## The banner under the header

| On screen | What it means | Look at |
| --- | --- | --- |
| **The key was not accepted.** (and the key screen: "That key was refused") | the ticket request answered 401: the key is wrong or was revoked (a revoked key also closes open streams with 4010) | admin-api: is the key listed for the tenant? `make demo-seed NEW_KEYS=1` for the demo tenants |
| **This key may not open a live view.** | the ticket was refused with 403: the tenant or key has no realtime access | the tenant's settings; the key's scopes |
| **Connection lost. Reconnecting in N s.** | the stream closed (gateway restart, edge timeout, network); the dashboard backs off with jitter and gets a new ticket | gateway logs (`make gw-logs`), the edge; many dashboards at once: "Reconnect storm" in realtime-gateway.md |
| **No word from the gateway.** (badge: Offline) | the connection is open but nothing arrived for 2 heartbeats (`GW_HEARTBEAT_MS`, 15 s): a frozen gateway, a dead host, a proxy holding the socket | is the gateway process alive and its event loop moving (`/debug/stats` answers?); the edge's upstream health |
| **Pipeline stalled since HH:MM:SS.** | the gateway sees no new probe aggregates: the processor or Kafka stopped, or the gateway's reader is stuck. Values are correct up to then | "Pipeline stalled" in realtime-gateway.md; [processor-recovery.md](processor-recovery.md); [freshness.md](freshness.md) |
| **Catching up.** | the pipeline is behind (lagging): values arrive late but arrive | consumer lag of the processor and of the gateway's reader |
| **Pipeline status unknown.** | the gateway has no freshness signal: the query-api prober is off (`FRESHNESS_PROBE`) or no status has arrived yet | query-api's prober; the gateway's `status` frames in `#/debug` |
| **Experiment mode: ...** (red) | `?render=per-message` or `?cap=0` is in the address: a dev mode that breaks a rule on purpose | remove it from the address |

## Next to a chart or a number

| On screen | What it means | Look at |
| --- | --- | --- |
| **"N s old"** in amber, a dot | stale: the pipeline says live but this series' newest data is older than 10 s (2 x the 5 s SLO) | the tenant's ingest (is it still sending?); the series' type in Explore |
| **No new events since HH:MM** | the gateway told the dashboard the subscription is idle: the pipeline is fine, the tenant sends nothing of these types | expected when traffic stops; the tenant's senders otherwise |
| **No data yet** | the subscription has not received a snapshot with data | a new tenant with no events; a type that never arrived |
| The line stops and a shaded band runs to now | the "no flat line" rule: nothing new since the end of the line; the band says why (stalled, offline) | as the banner says |
| **usage unavailable** (hatched, Demo view) | the gateway could not read the usage counters for those seconds (Redis down or slow), never a zero | the main Redis; `GW_USAGE` |
| **Key rejected** on a watched tenant (Demo view) | that tenant's key was refused; your own view is unaffected | remove it and add it again with a valid key |
| **Waiting for the first second of usage** | no usage frame yet: usage off (`GW_USAGE=off`) or Redis down | `GW_USAGE`, Redis |

## The dashboard is slow or the tab grows

- Open the page with `?perf=1` (a dev or perf build, not production): frame rate, long tasks, heap, commits, flush cost.
  The budget and how it was measured are in [perf-budget.md](../perf-budget.md#browser-dashboard-plan).
- Store updates above 10 a second (`framesFlushed` in the overlay's busiest actions) is a bug: the middleware's floor
  is 100 ms (G41, draft).
- A heap that keeps rising for an hour is a bug: every series, buffer and log is capped by configuration (G42, draft).
  Check the address has no `?cap=0`.
