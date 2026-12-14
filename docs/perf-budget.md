# Performance budget: realtime dashboard

Stage 9 (S9-F9): the dashboard stays smooth and its memory stable for an hour under a high-rate input. The server half
is measured here (plan step 9); the browser half is filled by the dashboard plan with the same input
(`tools/agg-flood`, synthetic tenants). Every number below was measured on **one laptop** (12 cores; the gateway,
k6, Kafka, Redis and the rest of the stack share them): absolute numbers are a floor for a dedicated node, the
ratios and the limiting resource carry over. Details and raw runs:
[stage-9-gateway-capacity.md](reports/stage-9-gateway-capacity.md).

## Server

| Area | Target | Measured | How |
| --- | --- | --- | --- |
| Update rate to the browser | <= `rate_hz` (4) frames/s per subscription at any input rate, including a 100x spike | **Met.** 100x input (20,000 records/s for 30 s): the fastest 5 consecutive updates of any subscription spanned 968 ms. Gateway side at 2,000-3,000 connections: one frame per 250 ms grid slot, so never more than 4/s on average; a late tick (25 ms ticks overran 70-300 times per run) brings two frames closer: ~1% of intervals were 100-200 ms, fewer than 1 in 10,000 below 100 ms | `flood.int-spec.ts` -> `docs/generated/realtime-flood.json`; `ep_gw_sub_send_interval_seconds`; soak `ws_sub_span5_ms` |
| Frame size | p99 update frame < 16 KB with a `top:8` Overview subscription | **At the limit**: 98.99% of update frames <= 16 KB with the state at full size (60 one-minute windows per type, 240,000 cells); the larger ones are `top_changed` frames (a type entering the top 8 brings its 60 windows). Snapshots 16-64 KB (avg 34 KB). Capped at `GW_MAX_CELLS_PER_FRAME` (500) cells | `ep_gw_frame_bytes{type}` |
| Gateway memory | no growth trend over 1 h: RSS slope over the last 50 min < 1 MB / 10 min | **Not met by the letter**: RSS +5.2 MB / 10 min over the last 50 min of the hour (858 -> 903 MB, in steps), while heap used went *down* (-1.1 MB / 10 min). Reads as allocator high-water steps, not leaking objects; a 3-hour soak decides it. 500 connections, 2,000 records/s, full state | `scripts/gw-sample.sh` + `agg-flood report` |
| Event loop | p99 delay < 20 ms at 5k connections, 4 Hz | **Not met**: p99 15 ms at 1,000 connections, 30-60 ms at 2,000-3,000, 110-250 ms at 5,000 (CPU saturated) | `ep_gw_event_loop_delay_seconds` |
| Per-connection memory | measured (KB/conn) at 1k/5k/10k | **~0.4 MB per connection** with full resume rings (2 subscriptions, frames of ~1 KB average): the rings (`GW_RESUME_FRAMES` 64, `GW_RESUME_RING_BYTES` 256 KB per subscription) are most of it; with `GW_RESUME=off` RSS stayed flat while connections were held. 10k was not reached (CPU first) | RSS / connections, `GW_RESUME=off` comparison |
| Connections per node | measured, limiting resource named | **~5,000** (2 subscriptions each, 4 Hz, 2,000 records/s input, ~22,500 frames/s out). **Limiting resource: CPU of the single event loop, spent in socket writes** (one `writev` per frame per connection: 16% of the CPU profile vs 0.5% for serialization, which serialize-once made cheap). Memory is the next wall (rings) | k6 ramp stop point; `--cpu-prof` at 3,000 connections |
| Data age | p99 consistent with the 5 s freshness SLO under steady load | **Met**: p99 1.4-1.5 s up to 3,000 connections with a small state; 3.7 s at 2,000 connections with the full state, where k6 itself (2.6 cores) delivered messages late. Measured as k6 receive time - newest `dts` of the frame, so it includes the client's lag | `ws_data_age_ms` |

### Input ceiling

One gateway reads ~65,000 records/s on one core (measured in a x84 spike: 168,000 records/s for 60 s took ~160 s to
read; data age p99 2 min 16 s meanwhile, rate bound held). Below that the input rate does not reach the browser; above
it, data ages until the reader catches up.

### permessage-deflate (`GW_PERMESSAGE_DEFLATE`, feeds experiment U6)

2,000 connections, same input and state, clients offering deflate as browsers do: bytes on the wire **-74%**
(8.5 MB/s -> 2.2 MB/s) for **+10 points of one core** (48% -> 59%) and **~0.2 MB more RSS per connection** (zlib
state, even without context takeover). Off by default: on a LAN or behind a compressing edge the bytes are cheap and
the CPU and memory are the node's limits; turn it on where client bandwidth is the constraint (mobile).

### What scales and what does not

- The update rate per subscription is constant in the input rate (conflation). What grows with the input is the frame
  size (more keys changed per period), bounded by `GW_MAX_CELLS_PER_FRAME`, and the gateway's input work
  (`__total__` upkeep was 5% of the CPU profile at 2,000 records/s).
- Frames out scale with connections x subscriptions x the share of 250 ms periods with a change; every one is a
  socket write. Coalescing a connection's frames of one tick into one write (`cork`) is the next lever.

## Browser (dashboard plan)

The requirement (S9-F9): about 55 frames per second or more on a mid-range laptop during a 100x spike; long tasks rare
and recorded; the JS heap without a growth trend over an hour; data age within the 5 s SLO. Measured by the dashboard
itself (`?perf=1`, `window.__ep_perf`, [dashboard.md](dashboard.md#performance-perf1-and-the-experiment-modes)) and
judged by code ([`budget.ts`](../apps/dashboard/src/features/perf/budget.ts)), so the numbers below and the pass/fail
of a run come from the same place.

### Method

- **Build:** the perf build (`make dashboard-perf-preview`: `vite build --mode perf`, React's profiling build, served
  on :4173 behind the edge). Not the dev server: development React is several times slower and would fail the budget
  on its own.
- **Browser:** Playwright's Chromium (revision 1223, `@playwright/test` 1.60.0), headless, 1280x720, one tab, nothing
  else open. CPU throttled through CDP (`Emulation.setCPUThrottlingRate`) to stand for a mid-range laptop: **4x and
  6x** on the machine that runs the stack. Record that machine (cores, CPU model, memory) with every number.
- **Input:** `tools/agg-flood` into `aggregates.synthetic` (server step 9.1; the gateway with `GW_SYNTHETIC_TOPIC`),
  200 synthetic tenants x 20 types x 5 windows at 2,000 cells/s; the dashboard signed in as `synthetic-0` (its key from
  `make demo-seed`). The gateway conflates to at most 4 frames per subscription per second whatever the input: the
  spike shows what that is worth, not that the browser can take 200,000 cells a second.
- **Spike run** (`make dashboard-perf`, `e2e/perf.spec.ts`): the Overview, live; 60 s steady, then 60 s at x100
  (`--spike-x 100`); one snapshot a second. Each phase is judged on its own.
- **Soak** (`make dashboard-soak`, `e2e/soak.spec.ts`): the Overview for 60 min at the steady rate. Every 30 s a forced
  GC (`HeapProfiler.collectGarbage`) then the heap (`Runtime.getHeapUsage`); the first 5 min are left out (series fill
  to their caps); a least-squares slope over the rest.
- **Results:** `apps/dashboard/test-results/perf/*.json` (every sample, and the verdict), not committed; the numbers
  go into the tables below.

### Budget

| Area | Target | How it is judged |
| --- | --- | --- |
| Frame rate | p50 >= 55 fps | median over the phase of each sample's 10 s p50 (rAF deltas) |
| Long tasks | <= 2 a minute, none over 250 ms | the observer's count over the phase; its longest |
| JS heap over 1 h | slope <= 5 MB/h after the warm-up | first guess: set from the first runs |
| Data age | p95 <= 5 s | the "All types" badge's age, sampled each second |

### Measured

Spike run (D-7.1):

| CPU | Phase | Frame rate p50 | Worst 10 s p5 | Long tasks / min (max ms) | Commits / s | Flush p95 | Update to paint p95 | Data age p95 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 4x | steady | | | | | | | |
| 4x | x100 | | | | | | | |
| 6x | steady | | | | | | | |
| 6x | x100 | | | | | | | |

Soak (D-7.2):

| Minutes | Heap after GC, first / last (MB) | Slope (MB/h) | Long tasks | Frame rate p50 | Data age p95 |
| --- | --- | --- | --- | --- | --- |
| 60 | | | | | |

Experiment modes (D-7.3, the "before" half of U1, U7 and U8; the same spike at 4x):

| Mode | Frame rate p50 | Commits / s | Dispatches / s | Heap at 10 min (MB) |
| --- | --- | --- | --- | --- |
| the dashboard (after) | | | | |
| `?render=per-message` (U8, U1) | | | | |
| `?cap=0` (U7) | | | | |

The server guarantees what the browser can rely on: at most 4 update frames per subscription per second whatever the
input, each at most `GW_MAX_CELLS_PER_FRAME` cells, numbers without float noise (`avg` to 6 significant digits).
