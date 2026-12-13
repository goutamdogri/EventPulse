# Demo script (Stage 9, S9-F10)

The 5-minute video of the Stage 9 PRD, scene by scene: what runs, what to point at, what to say, and what to do when a
scene misbehaves. The scenarios are scripted in `tools/demo` (plan step 10). The views they are shown in are the
dashboard's (the dashboard plan); until it exists, the same facts are on Grafana and in `wscat`/`curl` output.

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
4. Dashboard open on two tenants, side by side: `demo-acme` (Overview) and `demo-noisy` (its usage panel).
5. Grafana on the pipeline dashboard. For phase markers as annotations: `GRAFANA_TOKEN=<service account token>`
   in the environment (without it only the `demo_marker` events are written).
6. Rehearse each scene once with `SHORT=1` (15 s phases), then `make demo DRY=1 SCENARIO=full` to print the timeline.
7. k6 installed (`k6 version`).

## The video, scene by scene

| Time | PRD scene | Command | Point at | Say |
| --- | --- | --- | --- | --- |
| 0:00-0:30 | The problem and architecture | (slides) | the architecture diagram | one sentence per component: ingest, Kafka, processor, ClickHouse, rule engine, gateway, browser |
| 0:30-1:15 | Live traffic | `make demo SCENARIO=full` starts here (steady phase, 60 s) | per-type throughput of demo-acme, the data-age indicator (about the 5 s SLO), pipeline `live`; one event traced end to end (Tempo) | "Three tenants, live. The number in the corner is how old the data is." |
| 1:15-2:00 | Spike | (full: spike phase, 60 s at 100x on demo-acme) | the browser update rate stays at 4 per second, conflation counter rising (`ep_gw_conflated_total`), the "orders spike" alert PENDING then FIRING | "A hundred times more traffic. The browser still gets four updates a second: we never push every event." |
| 2:00-2:30 | Noisy neighbor | (full: noisy phase, demo-noisy at 20x its limit) | demo-noisy's usage panel: `rate_limited` climbing, `accepted` capped at its limit; demo-acme's throughput and data age unchanged | "One tenant floods us. It gets 429s; nobody else notices." |
| 2:30-3:30 | Chaos | (full: one Kafka broker stopped for 60 s, then started) | ingest still accepting, status `degraded` at most, alerts, recovery; after the run: `audit: reconciled, no loss` | "We stop a broker under load. Nothing is lost: the audit compares every event we sent with what was stored." |
| 3:30-4:15 | Scaling and cost | **after Stage 7/8** (1, 2, 4, 8 nodes; cost per million events) | | |
| 4:15-5:00 | Guarantees and evidence | (slides) | `docs/delivery-guarantees.md` (G34-G39 for the realtime path), the crash matrix, the reports | |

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
| something left broken after a crash of the runner | the runner was killed (not Ctrl-C) | `docker start ep-kafka2`; `make up` restarts missing processes; `curl -X DELETE :8474/proxies/ch/toxics/demo_latency` |

## After Stage 7/8

- The scaling scene (1, 2, 4, 8 nodes) and the cost per million events come from Stage 7/8 runs.
- On Kubernetes the chaos actions are pod and broker kills: `tools/demo/src/actions.ts` is the one file to swap
  (dockerStop/killService/startService); the scenarios stay as they are.
