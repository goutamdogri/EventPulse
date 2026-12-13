# Runbook: realtime gateway (S9)

The gateway streams tenant aggregates to browsers over WebSocket and SSE
([protocol](../realtime-protocol.md), [service README](../../services/realtime-gateway/README.md)). Each section starts
from an alert or a symptom. Step 8 added the multi-instance sections (rolling restart, edge timeouts, reconnect storm,
fan-out); step 9 adds the budget; step 11 key rotation (and step 10 the usage channel).

Tools for every section:

```bash
curl -s localhost:8120/debug/stats | jq .                 # sessions, state, groups, backpressure (paused), memory
curl -s localhost:8120/metrics | grep -E '^ep_gw_(paused|slow|total_buffered|pending|send_delay|conn_buffered)'
make gw-logs                                              # JSON lines; "slow client closed" has tenant, transport, reason
```

## Slow disconnects rising

**Alert:** `GatewaySlowDisconnectsHigh`: more than 1 slow client closed per second on an instance for 5 minutes
(`ep_gw_slow_disconnects_total`).

**What it means:** clients are paused (they read slower than the gateway sends) for longer than `GW_SLOW_GRACE_MS`
(10 s), or reach the hard cap (`GW_BUFFER_HARD`, 4 MB), or the node guard closes them. Each close is a dashboard that
lost its stream and reconnects with backoff.

### 1. Which reason, which transport, which tenants

```bash
curl -s localhost:8120/metrics | grep ep_gw_slow_disconnects_total
make gw-logs | grep 'slow client closed'      # tenant, transport, reason, buffered
```

| Reason | Usually | Do |
| --- | --- | --- |
| `grace` from one or a few tenants | their clients are slow (background tabs, slow networks, a heavy dashboard on a weak device) | nothing on the server; tell the tenant to subscribe to fewer types or lower `max_hz` |
| `grace` from many tenants at once | the network between clients and the gateway (a proxy buffering, a congested link), or the gateway sends far more than before | check `ep_gw_bytes_out_total` per instance against yesterday; check the edge (step 8) |
| `hard` | a burst larger than `GW_BUFFER_HARD - GW_BUFFER_HIGH` in one go: huge snapshots (many types x long retention) | check `ep_gw_snapshot_cells`; lower retention or `GW_MAX_TYPES_PER_TENANT` |
| `node_guard` | many medium-slow clients together: the node holds too many bytes | see "Gateway memory rising" |

### 2. Is it the gateway sending too much?

- `ep_gw:conflation_ratio:rate1m` dropping toward 1 with input rising means frames carry more cells each.
- `ep_gw_updates_sent_total` per subscription above `rate_hz`: a bug (the throttle bounds it).
- A new tenant with thousands of cells per subscription: its snapshot alone may exceed HIGH.

### 3. Mitigate

- Short term, more tolerance: raise `GW_SLOW_GRACE_MS` (clients that recover in time stop being closed). It does not
  raise memory much: a paused client costs at most HIGH + one frame, whatever the grace.
- Do **not** turn the policy off (`GW_BACKPRESSURE=off` is refused in production for this reason): buffers then grow
  without bound (proved by `tests/realtime/test/backpressure.int-spec.ts`).

## Gateway memory rising

**Alert:** `GatewayBufferedBytesHigh`: more than 128 MB (half of `GW_TOTAL_BUFFER_MAX`) queued for clients on one
instance for 2 minutes (`ep_gw_total_buffered_bytes`). Also: container memory near its limit, `process_resident_memory_bytes`
climbing.

### 1. Where the memory is

| Look at | If high |
| --- | --- |
| `ep_gw_total_buffered_bytes` | bytes waiting for slow clients: this section |
| `ep_gw_state_cells`, `/debug/stats` `state.approx_bytes` | the aggregate state (about 0.6-1.3 KB per cell): more tenants / types / retention |
| `ep_gw_pending_cells` | updates kept for paused connections: bounded by each subscription's key space |
| `ep_gw_connections` | many connections: each costs a socket and its kernel buffers |
| `ep_gw_detached_bytes`, connections x subscriptions | the resume rings: up to `GW_RESUME_RING_BYTES` (256 KB) per subscription; measured ~0.4 MB per connection with 2 full rings (step 9) |

### 2. Buffered bytes high

- `ep_gw_paused_connections` high and `ep_gw_conn_buffered_bytes` mostly at 256 KB-1 MB: many clients just above LOW.
  They are paused (cost bounded) and closed after the grace. The node guard closes the largest at `GW_TOTAL_BUFFER_MAX`.
- Total buffered high but few paused: buffers between LOW and HIGH on many connections (bursty sends). Lower
  `GW_BUFFER_HIGH` so connections pause earlier, or check what is sending big frames (snapshots: `ep_gw_snapshot_cells`).
- Set `GW_TOTAL_BUFFER_MAX` to about 25% of the container's memory limit; the default 256 MB assumes 1 GB.

### 3. If the node is about to run out of memory

- Scale out (more gateway instances; clients spread at reconnect).
- Lower `GW_TOTAL_BUFFER_MAX` and restart one instance at a time (drain: clients reconnect elsewhere).
- Lower `GW_BUFFER_HIGH` / `GW_BUFFER_HARD`: slow clients are paused and cut off sooner.

## Why a client was closed with 4009 (support question)

`make gw-logs | grep 'slow client closed'` gives tenant, transport and reason. The client did not read for
`GW_SLOW_GRACE_MS` while its queue was above `GW_BUFFER_LOW`. It should reconnect with backoff and gets a fresh
snapshot. If one tenant hits it constantly, its dashboards subscribe to more than their devices can render.

## Pipeline stalled

Alert `GatewayPipelineStalled`: a gateway has seen no `__probe` aggregate for `GW_PIPELINE_STALE_MS` (15 s) for a
minute. Every live dashboard on it shows "Pipeline stalled" ([protocol §9](../realtime-protocol.md#9-status-and-data-age)).
The probe is the query-api prober's marker: ingest-api -> events.raw -> processor -> aggregates.out -> gateway.

### 1. One gateway or all of them

```bash
for p in 8120 8121; do curl -s localhost:$p/v1/realtime/status | jq -c '{instance, pipeline, last_probe_at, watermark_ms}'; done
curl -s localhost:8120/metrics | grep -E '^ep_gw_(pipeline_status|probe_age|data_age|consumer_lag)'
```

- **All gateways stalled:** the pipeline. Go to 2.
- **One gateway stalled, the others live:** its own reader. Check `ep_gw_consumer_lag` and `/debug/stats`
  (`source.partitions`), and its log for consume errors; restart that gateway (clients resume elsewhere).

### 2. Which stage stopped

```bash
make freshness KEY=<any API key>   # the prober: are rounds running, timeouts per path (processor / mv / raw)?
make proc-stats                    # the processor: assigned partitions, lag, position moving?
make lag GROUP=processor           # the processor's consumer lag on events.raw
```

- Prober timeouts on every path, ingest errors: ingest-api or Kafka. Prober not running (`enabled: false`, query-api
  down): no marker is sent, so the gateways also show `stalled` (the last probe they saw gets old). Nothing is wrong
  with the data path then: turn the prober back on. A gateway started after that shows `unknown` once no probe is left
  in its warm-up horizon.
- `raw` path fine but `processor` times out: the processor (stuck, crashed, rebalancing). Its log, then restart.
- Lag growing on aggregates.out but the processor emits: the gateway readers (see 1).

### 3. After the fix

The status goes back to `live` within one probe interval (5 s) on the same connections; held events arrive as
updates. Nothing to do on the clients.

## Status shows `unknown`

No probe aggregate since the gateway started (none in its warm-up replay either): the query-api prober is off (`FRESHNESS_PROBE=false`, or
`PROBE_INTERVAL_MS` very large) or query-api is down. Dashboards show values without a live badge. Turn the prober on.
`freshness: null` in `status` alone (pipeline `live`) means the gateway cannot reach query-api's `/v1/freshness`
(`GW_QUERY_API_URL`, `GW_QUERY_API_KEY`; `ep_gw_freshness_fetches_total{result="error"}`).

## Rolling restart (step 8)

Every instance behind the edge can be restarted without a client noticing more than a reconnect, one at a time:

```bash
make gw-down N=1        # SIGTERM: drain (below); returns when gw-1 exited (<= GW_SHUTDOWN_TIMEOUT_MS, 25 s)
make gw-up N=1          # returns once /readyz is 200 (warm-up done)
curl -s localhost:9902/clusters | grep -E '^realtime_gateway::.*:812[0-4]::health_flags'   # wait for "healthy"
# then the next one
```

What the drain does: `/readyz` 503 and new handshakes refused (`503 draining`, before the ticket is spent: the edge
retries them on another instance) at once; open connections are untouched for `GW_DRAIN_GRACE_MS` (5 s, the edge's
health check marks the instance down in ~4 s); then every connection gets `goaway` and is closed with 1012 at a random
moment of `GW_DRAIN_MS` (10 s). Clients resume through the edge on the other instances (a snapshot: resume needs the same
boot). Wait for the restarted instance to be `healthy` at the edge before the next one: with one instance down and
another draining, every client lands on the rest at once. In Kubernetes the same order comes from `maxUnavailable: 1`
and the readiness probe; `terminationGracePeriodSeconds` must be above `GW_SHUTDOWN_TIMEOUT_MS`.

Check after each one: `ep_gw_drain_closed_total` on the drained instance equals its sessions; `ep_gw_reconnects_total`
rises on the others by about as much; no `5xx` for `/v1/realtime/` in the edge's access log.

## Edge idle timeouts (step 8)

The edge cuts a stream with no bytes in either direction for 120 s (`realtime.idleTimeout`, the `/v1/realtime/` route;
it replaces the listener's 30 s `stream_idle_timeout`). The gateway's heartbeat (WS ping / SSE comment every
`GW_HEARTBEAT_MS`, 15 s) keeps every live stream under it. Symptoms of a timeout below the heartbeat: clients closed
with 1006 (WS) or a stream that just ends (SSE) after exactly the timeout, on quiet subscriptions only; no close logged
by the gateway (`ep_gw_closes_total` does not move). Rule: edge idle timeout > 2 x `GW_HEARTBEAT_MS`, at every proxy on
the way (a cloud load balancer's idle timeout is often 60 s). The listener's `max_connection_duration` (600 s)
does not end a stream: checked with a throwaway Envoy at 5 s, a WebSocket and an SSE stream (HTTP/1.1 and h2c) both
lasted 15 s. Envoy only stops reusing the connection for new requests.

## Reconnect storm (step 8)

Symptoms: `ep_gw_handshakes_total{result=~"rate_ip|rate_tenant|node_full"}` jumping on every instance, ticket 429s
from query-api, `ep_gw_snapshot_seconds` p99 up, CPU on the gateways at the limit, all at once after an instance died
(no drain: a crash, an OOM kill, a node lost) or after the edge restarted.

1. Which instance went away: `curl -s localhost:9902/clusters | grep health_flags`; its log (`.run/realtime-gateway-<n>.log`)
   and exit reason. A crash closes every connection at once (1006): no `goaway` spreading.
2. The survivors take all its clients within seconds: each needs a ticket (query-api: 2/s, burst 10 per tenant) and a
   snapshot. The limits are what keeps this bounded; clients back off on 429 / 503 with jitter (dashboard plan).
3. Do not restart the survivors to "clear" it: their clients join the storm. Bring the missing instance back
   (`make gw-up N=<n>`); the edge's slow start (30 s) ramps traffic to it instead of sending it every new connection.
4. If one tenant dominates `rate_tenant`, it is that tenant's tabs reconnecting: expected, it settles in a minute.

## Capacity of one instance (step 9)

Measured on one laptop ([capacity report](../reports/stage-9-gateway-capacity.md), [budget](../perf-budget.md)): about
**5,000 connections** per instance (2 subscriptions each at 4 Hz). What runs out first is **CPU of the event loop**,
spent writing frames to sockets (one write per frame per connection), then memory (resume rings, ~0.4 MB per
connection).

| Sign | Means | Do |
| --- | --- | --- |
| `ep_gw_event_loop_delay_seconds{quantile="0.99"}` above 0.05 for minutes, process CPU near 1 core | the instance is at its frame-write capacity: handshakes queue behind it (connect latency rises before connects fail) | add instances (`make gw-up N=`); clients spread as they reconnect. Lowering `GW_RATE_HZ` cuts frames out proportionally |
| `ep_gw_tick_overruns_total` rising | flushing due groups takes longer than `GW_TICK_MS`: frames arrive late, rates hold on average | same |
| RSS ~0.4 MB x connections above the state's own size | resume rings | lower `GW_RESUME_RING_BYTES` / `GW_RESUME_FRAMES` (fewer resumes honored, more snapshots) |
| `ep_gw_frame_bytes{type="update"}` p99 above 16 KB | big changes per period (backfills, top_changed) | `GW_MAX_CELLS_PER_FRAME` caps it; `GW_PERMESSAGE_DEFLATE=on` cuts bytes ~4x for ~+20% CPU and ~0.2 MB per connection |

Re-measure: `make ws-load-ramp` (connections), `make ws-soak` (1 h memory trend), `make agg-flood` for input alone.

## Fan-out: every instance reads everything (step 8, ADR 0036)

Each instance consumes all partitions of aggregates.out and alerts.changed with its own reader, so broker egress and
per-instance state grow with the instance count: `ep_gw_source_bytes_in_total` per instance, `ep_gw_state_cells`,
`ep_gw_warmup_seconds`. Numbers and when to change the design: [protocol §10](../realtime-protocol.md#10-fan-out).

## Ticket key rotation (step 11)

Routine (scheduled) or because a key may have leaked. The key ring `REALTIME_TICKET_KEYS=kid:secret,...` is the same
in query-api (it signs tickets with the **first** key) and every gateway (they verify with **any** key, and sign the
SSE session cookie `ep_rt` with the first) ([ADR 0034](../adr/0034-realtime-auth-tickets.md)).

1. New key: `echo "k$(date +%Y%m%d):$(openssl rand -base64 32)"`. Put it in the secret store, never in a file that is
   committed, never in a log or a chat.
2. **Add it in front** on every gateway first (`new,old`), restarted one at a time (the rolling restart section: each
   drains with `goaway`). They still accept tickets signed with the old key.
3. Then the same ring on query-api: new tickets are signed with the new key.
4. **Wait for the longest-lived token signed by the old key**: tickets live 30 s, but SSE session cookies live up to
   `GW_SSE_SESSION_TTL_S` (900 s, sliding, never past `GW_MAX_SESSION_AGE_MS`). Wait at least that (15 min) after
   step 3, or accept that SSE clients resuming with an old cookie get 401 and fetch a new ticket (they recover; a
   resume falls back to a fresh connection).
5. Drop the old key everywhere (`new`), gateways and query-api, with the same rolling restart.

Watch during each step: `ep_gw_handshakes_total{result}`: `bad_ticket` rising means a gateway does not have the key
query-api signs with (step 2 was skipped on some instance); roll back by putting the old key back in front.

**Leaked key**: skip the wait in step 4. Drop the leaked key as soon as every instance has the new one: every ticket
and cookie it signed is refused at once (clients reconnect with new tickets), and a leaked ticket is worth at most one
connection within 30 s anyway (single use). Open connections are not closed by a rotation; to cut them, revoke the
API keys involved (close 4010) or restart the gateways.

## Usage channel shows gaps (null seconds) (step 10)

`null` counts in `usage` frames mean the gateway could not read ingest-api's usage counters for that second (it never
shows 0 for unknown). Check `ep_gw_usage_polls_total{result="error"}` and the gateway's `ep_redis_*{client="usage"}`:
the main Redis is down or slow (the poller uses its own background client, so tickets are unaffected). All zeros
instead, while traffic flows, means ingest-api is not writing counters (`USAGE_COUNTERS=false` in its `.env`).
`GW_USAGE=off` stops the reads altogether (snapshots empty).
