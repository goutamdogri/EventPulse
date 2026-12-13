# Gateway load and soak runs (Stage 9 step 9.4)

k6 against ONE realtime gateway (its own port, not the edge), with synthetic input from `tools/agg-flood`. Needs
`make up` and k6. Results land in `.run/ws-load/<mode>-<time>/`; the numbers that matter are copied into
`docs/perf-budget.md` and `docs/reports/stage-9-gateway-capacity.md`.

| Command | What |
| --- | --- |
| `make ws-load-ramp` | 1k -> 5k -> 10k connections (`STEPS`, `RAMP`, `HOLD`), 2 subscriptions each at 4 Hz; stops at the first sustained connect failure |
| `make ws-soak` | 500 connections (`CONNS`) for 60 minutes (`DURATION`) at a steady rate (`RATE`, 2000/s); `SPIKE=1` adds x100 for 60 s in the middle |
| `make agg-flood RATE=5000/s` | the synthetic input alone (for the dashboard's browser runs, with `GW_SYNTHETIC_TOPIC=aggregates.synthetic` on the gateways) |

Files: `lib/client.js` (the client: ticket, subscriptions, measures), `ws-connect-ramp.js`, `ws-soak.js`, `run.sh` (starts
agg-flood, a gateway on :8139 with a fresh ticket key, `scripts/gw-sample.sh`, k6; stops them all).

Caveat: k6, the gateway, Kafka and Redis share one laptop's cores. The k6 CPU column of the CSV says when the load
generator, not the gateway, was the limit.
