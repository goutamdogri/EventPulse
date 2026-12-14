# Demo script (Stage 9, S9-F10)

The 5-minute video of the Stage 9 PRD, scene by scene: what runs, what to point at, what to say, and what to do when a
scene misbehaves. The scenarios are scripted in `tools/demo` (plan step 10). The views they are shown in are the
dashboard's, recorded in its video mode (`#/video`, dashboard plan step 6). Grafana stays as the backstage view, for
what the browser does not show (the conflation counter, the trace).

> **Status (step 10): built, not yet run end to end.** The scenarios, seed and runner are unit-tested and dry-run
> only; the first real runs are listed in [plans/stage-9-deferred-runs.md](plans/stage-9-deferred-runs.md). Expect to
> tune the timings (and the "orders spike" threshold) on the first rehearsal.

## Setup checklist

1. `make up` (the pipeline, two gateways) and `make edge-up` (Envoy, the single origin on `:8080`).
2. `make toxiproxy` (the `ch` proxy, for the `clickhouse-slow` scene; query-api must use ClickHouse through it,
   `CLICKHOUSE_URL=http://localhost:18123` in `services/query-api/.env`, or that scene shows nothing).
3. `make demo-seed`: tenants `demo-acme`, `demo-globex`, `demo-noisy` and `synthetic-0..2`, their limits, a webhook
   endpoint on webhook-sim and the rules "orders spike" and "payment failures"; keys in `.run/demo/keys.env` (never
   commit it). Safe to re-run.
4. The dashboard: `make dashboard-dev`, open it through the edge (`http://localhost:8080`), sign in with demo-acme's
   key (from `.run/demo/keys.env`, typed in, never pasted into a chat or a doc).
   - On **Demo**, under "Watch another tenant", add `demo-noisy` with its key. Its usage panel shows next to acme's.
   - Then open **video mode** (`#/video`) in a 1920x1080 window: throughput, alerts and both tenants' usage on one
     screen. The phase markers (violet lines) come from the `demo_marker` events the runner writes; no token needed.
5. Grafana on the pipeline dashboard, for the conflation counter and the trace. For phase markers there too:
   `GRAFANA_TOKEN=<service account token>` in the environment.
6. Rehearse each scene once with `SHORT=1` (15 s phases), then `make demo DRY=1 SCENARIO=full` to print the timeline.
7. k6 installed (`k6 version`).

## The video, scene by scene

| Time | PRD scene | Command | On the dashboard (video mode) | Also point at | Say |
| --- | --- | --- | --- | --- | --- |
| 0:00-0:30 | The problem and architecture | (slides) | | the architecture diagram | one sentence per component: ingest, Kafka, processor, ClickHouse, rule engine, gateway, browser |
| 0:30-1:15 | Live traffic | `make demo SCENARIO=full` starts here (steady phase, 60 s) | "Events per minute": demo-acme's types live, the "full: steady" marker; the data age ("0.4 s old") in the chart's corner, about the 5 s SLO; the badge says Live | one event traced end to end (Tempo) | "Three tenants, live. The number in the corner is how old the data is." |
| 1:15-2:00 | Spike | (full: spike phase, 60 s at 100x on demo-acme) | the "full: spike" marker; the throughput climbs and the chart keeps moving smoothly; Alerts: "Orders spike" Pending then Firing (red), and the firing banner on the other views | the conflation counter (`ep_gw_conflated_total`, Grafana); the browser still gets 4 updates a second | "A hundred times more traffic. The browser still gets four updates a second: we never push every event." |
| 2:00-2:30 | Noisy neighbor | (full: noisy phase, demo-noisy at 20x its limit) | demo-noisy's usage: orange "Rate limited (429)" bars climb, "Accepted" stays at its limit; demo-acme's usage, throughput and data age do not move | | "One tenant floods us. It gets 429s; nobody else notices." |
| 2:30-3:30 | Chaos | (full: one Kafka broker stopped for 60 s, then started) | the "full: fault:broker" marker; ingest keeps accepting (acme's usage), the status banner says degraded at most; the "full: recovery" marker and live again | after the run: `audit: reconciled, no loss` | "We stop a broker under load. Nothing is lost: the audit compares every event we sent with what was stored." |
| 3:30-4:15 | Scaling and cost | **after Stage 7/8** (1, 2, 4, 8 nodes; cost per million events) | | | |
| 4:15-5:00 | Guarantees and evidence | (slides) | | `docs/delivery-guarantees.md` (G34-G39 for the realtime path), the crash matrix, the reports | |

`make demo SCENARIO=full` runs 0:30-3:30 plus 90 s of recovery and the audit (6 minutes); cut the recovery in the
edit. The `full` timeline: steady 60 s, spike 60 s, cool-down 30 s, noisy 60 s, broker 60 s, recovery 90 s.

## The scenarios on their own

`make demo SCENARIO=<name>` (`SHORT=1`: 15 s phases; `DRY=1`: print the timeline only). Ctrl-C at any time undoes
what is in place (starts the broker, restarts the process, removes the toxic) and stops the load.

| Scenario | What it does | What the dashboard shows |
| --- | --- | --- |
| `steady` (`DURATION=300s`) | demo-acme and demo-globex at 200 events/s each, shop type mix | live throughput per type, data age about the SLO, pipeline `live` |
| `spike` (`FLOOD=1`) | steady 60 s, demo-acme x100 for 60 s, recover 120 s; `FLOOD=1` adds agg-flood (synthetic-*) for the browser-smoothness shot (the gateway needs `GW_SYNTHETIC_TOPIC`) | flat update rate, conflation rising, alert FIRING then RESOLVED, webhook received on webhook-sim (`GET :8090/_received`) |
| `noisy` | demo-noisy at 1,000/s (limit 50/s) for 120 s | usage channel 429s; demo-acme untouched |
| `chaos CHAOS=broker` | stop `ep-kafka2` 60 s | ingest keeps accepting (min.insync 2 of 3), recovery, audit |
| `chaos CHAOS=processor` | SIGKILL the processor, restart after 45 s | pipeline `stalled`, data marked stale (not a flat line), catch-up, audit |
| `chaos CHAOS=gateway` | SIGKILL gateway gw-1, restart after 20 s | its browsers offline, then reconnected through the edge to gw-2 without a reload, resync; audit |
| `chaos CHAOS=clickhouse-slow` | 2 s latency on ClickHouse (Toxiproxy `ch`) for 60 s | Explore slow; live views unaffected; audit |
| `full` | the video order above | the whole story |

Every phase change writes a `demo_marker` event to each demo tenant (`payload.phase`) and, with `GRAFANA_TOKEN`, a
Grafana annotation tagged `demo`. After `chaos` and `full` the runner runs the audit (`tools/audit end <run>`): exit 0
reconciled, 1 possible loss, 2 not drained. Results: `loadtests/results/<run>/`, logs in `.run/demo/<scenario>-<run>/`.

## Fallbacks

| Symptom | Likely cause | Do |
| --- | --- | --- |
| `no keys: run make demo-seed first` | no `.run/demo/keys.env` | `make demo-seed` |
| demo tenants get 401 | keys revoked or the tenant store was reset | `make demo-seed NEW_KEYS=1` |
| the alert does not fire in the spike | threshold vs. this machine's achieved rate (k6 could not reach 100x) | lower it: `make demo-seed SPIKE_THRESHOLD=5000` (rules are updated in place), or a smaller `SPIKE_X` and say the number you reached |
| k6 `dropped_iterations` high | the laptop cannot generate the rate | use a smaller spike (`make demo SCENARIO=spike SPIKE_X=20`) and say so |
| broker scene: ingest 503s | only two brokers were up before the scene | check `docker ps` for ep-kafka1..3 before recording |
| processor scene: status never `stalled` | the processor restarted too soon or the probe interval is long | lengthen the fault (`SHORT` off) |
| gateway scene: clients do not come back | the edge is not running (`make edge-up`), so browsers were on :8120 directly | open the dashboard through `:8080` |
| clickhouse-slow shows nothing | query-api talks to ClickHouse directly | point `CLICKHOUSE_URL` at `:18123` (setup step 2) |
| audit exit 2 (not drained) | the sink is behind after the chaos | wait, then `scripts/audit.sh end <run>` again |
| the dashboard says "Key rejected" on demo-noisy | its key was revoked or mistyped | remove it on Demo and add it again (after `make demo-seed NEW_KEYS=1` if revoked) |
| no violet markers on the dashboard | the markers are events: ingest refused them, or the dashboard is signed in as a tenant that is not a demo tenant | check the runner's log for marker errors; sign in with a demo tenant's key |
| a usage panel says "Waiting for the first second of usage" | the gateway's usage reads are off (`GW_USAGE=off`) or the main Redis is down (then the chart shows "usage unavailable" gaps) | unset `GW_USAGE`, check Redis |
| video mode does not fit the screen | the window is not 1920x1080 (or the browser zoom is not 100%) | set the window size; Ctrl+0 |
| something left broken after a crash of the runner | the runner was killed (not Ctrl-C) | `docker start ep-kafka2`; `make up` restarts missing processes; `curl -X DELETE :8474/proxies/ch/toxics/demo_latency` |

## After Stage 7/8

- The scaling scene (1, 2, 4, 8 nodes) and the cost per million events come from Stage 7/8 runs.
- On Kubernetes the chaos actions are pod and broker kills: `tools/demo/src/actions.ts` is the one file to swap
  (dockerStop/killService/startService); the scenarios stay as they are.
