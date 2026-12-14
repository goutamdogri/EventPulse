# Stage 9 (server): what is left to run

Steps 9, 10 and 11 were finished on a laptop that cannot run the whole stack under load. Everything is **built**, and
verified as far as unit tests, typechecks, linters, dry runs and the light integration runs of step 9 reach. What
remains are **runs**, listed here in the order to do them: the command, what passing looks like, and what to update
afterwards. Nothing in this list needs code written first; if a run fails, the fix is new work.

Where: a machine with at least 8 cores and 16 GB (a cloud VM is fine: `make up` runs the whole pipeline in compose plus
host processes). The capacity numbers of step 9 came from the laptop, so a bigger machine gives **different** numbers:
record the machine with every number.

Stage 7's own list is [reports/stage-7-deferred-cloud-tests.md](../reports/stage-7-deferred-cloud-tests.md); its runs
are independent of these.

## What is verified already

| Area | Verified (light, on the laptop) | Not verified (below) |
| --- | --- | --- |
| Step 9 performance budget | unit tests (wire, scheduler, config); `make realtime-test`; flood integration test at 100x (passed); k6 ramp to saturation; 2k-connection deflate / resume comparisons; 1 h soak (RSS trend undecided) | 3 h soak (D9.1), spike soak (D9.2), the step's full int / e2e suites (D9.3) |
| Step 10 usage channel | protocol 53 tests; gateway 226 tests (8 for usage, 3 config); query-api `/v1/usage` 2 tests; Envoy config validated with `/v1/usage` | against real Redis and ingest-api (D10.2, D10.3) |
| Step 10 demo tool | 11 unit tests (seed idempotence, timelines, runner cleanup on abort and error); every scenario dry-run | the seed against admin-api (D10.1), every scenario for real (D10.4), the rehearsal (D10.5) |
| Step 11 close-out | protocol-doc coverage test (3 tests); typecheck of every package; `make lint-console`, `make config-docs-check` | `make test-all`, `make guarantees`, crash matrix, rules, metrics lint (D11.1-D11.6) |

## Runs, in order

Start every session with `make up`, `make edge-up`, `make toxiproxy`; `k6 version` must work. Stop with `make down`.

### Step 9 (performance budget)

| Id | Run | Passing looks like | Then update |
| --- | --- | --- | --- |
| D9.1 | `make ws-soak DURATION=3h` (500 connections, 2,000 records/s) | heap flat **and** RSS slope < 1 MB / 10 min over the last 2 h (the 1 h soak: heap flat, RSS +5.2 MB / 10 min in steps: maybe allocator warm-up). If it still climbs: `--heapsnapshot-near-heap-limit` is no help (heap is flat); compare `GW_RESUME=off`, then try `MALLOC_ARENA_MAX=2` | `docs/perf-budget.md` memory row, the capacity report's soak section, the plan's 9.8 Done-when box |
| D9.2 | `SPIKE=1 DURATION=20m LABEL=spike make ws-soak` (x100 for 60 s at minute 10) | agg-flood stays up (fixed after the laptop run ran it out of memory); k6 `ws_sub_span5_ms` p1 >= 900 ms; after the spike, data age back under 5 s and RSS back near the pre-spike level | the capacity report's "Spike during a soak" section (replace the partial run) |
| D9.3 | `make realtime-int-test` then `make realtime-e2e` | every suite green (flood included); writes the `realtime-int` and `realtime-e2e` stamped reports | nothing; D11.3 uses the reports |
| D9.4 | optional: `make ws-load-ramp` on the bigger machine | the knee (first failed connects) and the limiting resource; the laptop's was ~5,000 connections, CPU in socket writes | perf-budget "connections per node" with the machine named |
| D9.5 | decision, not a run: `segment.ms` on `aggregates.out` (proposed ~1 h) so a gateway's warm-up is bounded by distinct windows, not by a day of traffic | `make realtime-fanout` warm-up time after a long run is seconds, not minutes | the capacity report's warm-up section; topic config in `scripts/up.sh` topics if adopted |

### Step 10 (demo scenarios)

| Id | Run | Passing looks like | Then update |
| --- | --- | --- | --- |
| D10.1 | `make demo-seed`, then again | first run: 6 tenants, 6 keys, 3 endpoints, 6 rules created; second run: nothing created, 6 rules updated, the same keys | nothing |
| D10.2 | `wscat`/browser on the edge: ticket for demo-acme, `{"type":"subscribe","id":"u","channel":"usage"}`; meanwhile `make demo SCENARIO=steady DURATION=60s` | a snapshot, then about one update per second with `accepted` ~200; make the main Redis unreachable for 10 s (`docker pause ep-redis ep-redis-replica`, then `docker unpause` both: pausing only the primary makes Sentinel fail over instead; new handshakes get 503 meanwhile, by design): `null` seconds, never 0; afterwards numbers again after one more null | protocol §4.7 if anything differs |
| D10.3 | `pnpm --filter @eventpulse/realtime-tests exec vitest run --config vitest.config.int.ts test/demo-noisy.int-spec.ts` (after D10.1) | demo-noisy has 429s on its usage channel, accepted per second at most 2x its limit; demo-acme no 429 and ~200/s accepted (it is also part of D9.3's full run) | the plan's 10.7 notes |
| D10.4 | `make demo-smoke` (every scenario and chaos kind, 15 s phases, ~12 min) | exit 0: every scenario completes, the audits after chaos/full reconcile (exit 0), and afterwards every `/readyz` is 200, no `ep-*` container stopped, no toxics | the plan's 10.7 Done-when box ("smoke-tested") |
| D10.5 | the rehearsal: setup checklist of [demo-script.md](../demo-script.md), `make demo SCENARIO=full` with the dashboard open (needs the dashboard plan) or Grafana | the alert fires in the spike, demo-noisy's 429s show, the broker scene recovers, `audit: reconciled, no loss` | tune timings / `SPIKE_THRESHOLD` / `SPIKE_X` in demo-script.md to what the machine reaches |
| D10.6 | `clickhouse-slow` for real: point query-api at the Toxiproxy `ch` proxy (`CLICKHOUSE_URL=http://localhost:18123`), restart it, `make demo SCENARIO=chaos CHAOS=clickhouse-slow` | Explore (or `GET /v1/aggregates`) takes > 2 s during the fault, live WS updates unaffected | demo-script fallbacks |

### Step 11 (close-out)

| Id | Run | Passing looks like | Then update |
| --- | --- | --- | --- |
| D11.1 | `make test-all` (now includes `realtime-test`, `realtime-int-test`, `realtime-e2e`, `envoy-validate`; hours) | green end to end; every stamped report rewritten for the current tree | nothing |
| D11.2 | `make correctness` (part of test-all) regenerates the crash matrix | `docs/generated/crash-matrix.{md,json}` complete, lost 0, stored twice 0 | commit the regenerated matrix |
| D11.3 | **promote G34-G39**: move the six claims of [stage-9-guarantees-draft.md](stage-9-guarantees-draft.md) into `docs/delivery-guarantees.md` after G33; add `'realtime-int', 'realtime-e2e'` to `REQUIRED_SUITES` (`tools/guarantee-check/src/cli-config.ts`); add the realtime row to "How this is checked"; delete the draft file | the next `make guarantees` finds every `[test: G3x.*]` passing | the plan's step 11 Done-when ("written from passing tests") |
| D11.4 | `make guarantees` | green: every claim proved by a passing, current test; crash matrix complete. Today it fails by design: every committed report is stale since Stage 9 changed sources | commit the reports (`docs/generated/test-reports/`) |
| D11.5 | `make prom-rules-test` and `make metrics-lint` (services up) | green; `ep_gw_usage_*` within the cardinality guard | nothing |
| D11.6 | tag: **not yet**. `stage-9-complete` waits for the dashboard plan's exit criteria too (frame rate, long tasks, browser heap over 1 h) | | |

## Dashboard plan

The browser half ([stage-9-dashboard-plan.md](stage-9-dashboard-plan.md), Appendix C). Rows are added as each step is
built; the light checks (unit and component tests, typecheck, lint, production build) pass on the laptop.

| Id | Run | Passes when | Then update |
| --- | --- | --- | --- |
| D-0.1 | `make up`, `make dashboard-preview`, then `curl -i localhost:8080/` and open http://localhost:8080 | `/` is 200 with the dashboard's `index.html`, `/assets/*.js` is 200; the edge's dashboard cluster is healthy (`curl -s localhost:9902/clusters \| grep dashboard`); `make realtime-e2e`'s edge test still green (every other path 404, `POST /` 404) | the plan's step 0 Done-when box |
| D-1.1 | `make up`, `make dashboard-dev`, a key from `make demo-seed`, open http://localhost:5173/#/debug, then again with `?transport=sse` | both reach "Connected" (gateway instance shown), snapshots then updates arrive; no console errors | the plan's step 1 Done-when box |
| D-1.2 | with D-1.1 open, `docker restart` one gateway (`docker compose ps` for the name) | the page reconnects within the backoff window: either `resumed` frames (same instance) or snapshots "because other instance"; never a stop; with two gateways, the other one serves it | step 1 |
| D-3.1 | with D-1.1 open, `docker compose stop` the processor (`docker compose ps` for the name); after a minute, `docker compose start` it | within `GW_PIPELINE_STALE_MS` (15 s) plus 5 s the banner says "Pipeline stalled since <time>", the badge stays Live, the charts grey with a labelled gap and the line ends at its last point; after the start the banner leaves and the data is live again, no reload | the plan's step 3 Done-when box (U11's honest half) |
| D-3.2 | with D-1.1 open, `docker compose stop` every gateway; after 30 s, start them | within 2 heartbeats (30 s at the gateway's 15 s) the values say "not connected" with their age and the banner says "Connection lost. Reconnecting in N s"; after the start it connects again (new snapshots) without a reload | step 3 |
| D-4.1 | `make dashboard-mock`, open http://localhost:5173/?mock=flood#/overview in Chromium (a visible window), DevTools Performance with CPU throttling 4x, then 6x; record 10 s each, then the same with `?chart=svg` | uPlot holds the frame rate and has no long tasks at 4x; record fps, long tasks, commit and draw time for both charts in [ADR 0038](../adr/0038-dashboard-chart-library.md)'s table (step 7's overlay, when built, gives the same figures) | the plan's step 4 Done-when box |
| D-4.2 | `make up`, `make demo SCENARIO=steady`, `make dashboard-dev`, open the Overview with each demo tenant's key in turn | each tenant's own types in the chart and the table (another tenant's types never appear), All types matching the scenario's rate, the busiest types reordering when the scenario changes; freshness panel live with p50 / p99 | step 4 |
| D-5.1 | `make up`, `make demo SCENARIO=spike`, `make dashboard-dev`, open `#/alerts` with the demo tenant's key; leave it open until the spike ends | the `orders spike` rule goes Pending then Firing during the spike (the banner on every view says so) and Resolved after it; about 5 s after the resolve the history shows the new rows without a reload; each row's Explore link opens `order.placed` around the spike | the plan's step 5 Done-when box |
| D-5.2 | with the stack up and the demo stopped for 2 minutes, open the Overview and Explore (`#/explore?range=15m&types=<a busy type>`) | the Overview's value for the last complete minute equals Explore's for the same minute and type (PRD §7 "Consistency") | step 5 |
| D-6.1 | the rehearsal (server plan D10.5): `make up`, `make edge-up`, `make demo-seed`, `make dashboard-dev`; sign in with demo-acme's key, watch demo-noisy (its key from `.run/demo/keys.env`, typed into the form, never pasted anywhere else), open `#/video` at 1920x1080; `make demo SCENARIO=full` | all five scenes read from the one screen: phase markers appear at each phase change on the throughput chart and both usage charts; in the spike the "orders spike" alert goes Pending then Firing; in the noisy phase demo-noisy's rate-limited bars climb while accepted stays at its limit and demo-acme's throughput and data age do not move; in the broker scene the status banner and recovery show; nothing overflows the screen | the plan's step 6 Done-when box |
| D-7.1 | the spike run: `make up` with `GW_SYNTHETIC_TOPIC` set, `make edge-up`, `make demo-seed` (keys for the synthetic tenants), `make dashboard-perf-preview`, then `make dashboard-perf` (starts agg-flood itself; CPU 4x, then 6x) | both phases pass at 4x (frame rate p50 >= 55, long tasks <= 2 a minute and none over 250 ms, data age p95 <= 5 s); 6x is recorded whether it passes or not | `docs/perf-budget.md` browser "Measured" table (spike), with the machine; the plan's step 7 Done-when box |
| D-7.2 | the soak: as D-7.1, then `make dashboard-soak` (60 min; `SOAK_MIN=5` first, as a rehearsal) | heap slope <= 5 MB/h after the 5 min warm-up, and the D-7.1 budget over the hour; if the slope is noise around 0, set `SOAK_MAX_MB_PER_H` from it | the soak table; the threshold in `soak.spec.ts` |
| D-7.3 | the "before" runs: D-7.1 at 4x (`PERF_CPU=4`) with `PERF_URL_EXTRA=&render=per-message`, then `PERF_URL_EXTRA=&cap=0` (with `PERF_STEADY_S=600`, 10 min) | numbers recorded (these are expected to be worse; nothing has to pass) | the experiment-modes table; the before-and-after charts (PRD §10 artifact 3) |
| D-8.1 | `make up` (`AUTH_SOURCE=postgres`), `make edge-up`, `make dashboard-preview`, then `make dashboard-e2e` (about 6 minutes; it creates one tenant per spec file through admin-api and freezes the gateways and the processor with SIGSTOP, always resumed) | all six specs green and the stamped report `docs/generated/test-reports/dashboard-e2e.json` with `success: true`; `[G40.offline]` records its time to "Offline" (at most 2 heartbeats + 5 s) | the plan's step 8 Done-when box; D-3.1, D-3.2 and D-5.2 are covered by it |
| D-8.2 | after D-7.1, D-7.2 and D-8.1 pass, and `make dashboard-test` on the same tree: promote G40-G42 as [stage-9-guarantees-draft.md](stage-9-guarantees-draft.md) says (sections into `delivery-guarantees.md`, the four dashboard suites into `REQUIRED_SUITES`) | `make guarantees` green with G34-G42 | `docs/delivery-guarantees.md` |
| D-8.3 | the tag: every item of "Tag checklist" below | all ticked | `git tag stage-9-complete` (on the user's go-ahead) |

## Tag checklist: `stage-9-complete`

Tag only when every line is ticked, on a clean tree, with the stamped reports current (`make guarantees` reports none
stale).

- [ ] Server plan runs D9.1-D9.3, D10.1-D10.5 and D11.1-D11.3 (the sections above), with their documents updated.
- [ ] Dashboard runs D-0.1 to D-8.2 (the table above; D-3.1, D-3.2 and D-5.2 may be ticked by D-8.1).
- [ ] `make test-all` and `make guarantees` green on that tree, G34-G42 promoted.
- [ ] PRD §12 exit criteria, except "Experiments U1 through U12 recorded" (recorded separately, with the experiment
      helper):
  - gateway serves snapshots and throttled updates over WebSocket and SSE (G35, D-8.1 live and live-sse);
  - conflation, backpressure, resume and resync implemented and tested (G35-G37);
  - authorization tests pass, no cross-tenant access (G34);
  - the dashboard meets the performance budget during a 100x spike and over a one-hour soak (D-7.1, D-7.2);
  - two gateway instances behind the load balancer, per-node connection capacity measured (server step 8 and 9);
  - stale-data and offline states shown correctly during failures (G39, G40);
  - demo scenarios scripted, the 5-minute video recorded (D-6.1, then the recording in video mode).
- [ ] The video: recorded from `#/video` at 1920x1080 during `make demo SCENARIO=full`, linked from
      `docs/demo-script.md`.

## Knobs and switches not built (on purpose)

- `GW_SERIALIZE_ONCE=0` and `GW_SNAPSHOT_CACHE=0` (Appendix B, experiments U3 and U6): serialize-once and the snapshot
  cache are always on. They come with those experiments, if wanted.
- `GW_INSECURE_TENANT_FROM_MESSAGE` (U9): not built.
- `GW_RATE_HZ` up to 60 (U8): `GW_RATE_HZ` already takes any rate; nothing to build.
