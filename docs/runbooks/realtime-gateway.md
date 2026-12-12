# Runbook: realtime gateway (S9)

The gateway streams tenant aggregates to browsers over WebSocket and SSE
([protocol](../realtime-protocol.md), [service README](../../services/realtime-gateway/README.md)). Each section starts
from an alert or a symptom. Later steps add sections (fan-out, budget).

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
