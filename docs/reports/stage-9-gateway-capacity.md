# Stage 9: realtime gateway capacity (one node)

Plan step 9 (S9-F9). How many connections one gateway process holds, what each costs, what runs out first, and
whether memory stays flat for an hour. Budget targets: [perf-budget.md](../perf-budget.md).

**Caveat: everything ran on one laptop** (12 cores, Linux): the gateway, k6 (up to 6 cores), Kafka, Redis and the rest
of the stack. A dedicated node does better in absolute terms; what runs out first, and the ratios, carry over.

## Setup

- **Input**: `tools/agg-flood` -> `aggregates.synthetic`, 2,000 records/s over 200 tenants x 20 types x the 5 newest
  1-minute windows; every record a real change. From the backfilled runs on, the 60 retained windows of every type are
  written first, so the gateway holds its full state from the start (240,000 cells).
- **Gateway**: one process on :8139 (`tests/ws-load/run.sh`), defaults except limits raised for one client IP,
  `GW_SYNTHETIC_TOPIC` on, its own ticket key. Single-use tickets on (Redis `SET NX` per handshake).
- **Clients**: k6 (`k6/websockets`), one connection per VU, 2 subscriptions each on a synthetic tenant: 4 types /
  `count`, and the Overview (`types ["*"]`, `top 8`, `avg`). Both at 4 Hz.
- **Sampling**: `scripts/gw-sample.sh` every 10 s (RSS, heap, event-loop p99, CPU, FDs, connections, frames and bytes
  out; k6 CPU too).

## Connections per node

Ramp 1k -> 5k -> 10k (90 s ramps, 60 s holds; state 24,000-45,000 cells, growing as windows rolled in):

| Connections | Gateway CPU (1 core = 100%) | Event loop p99 | RSS | Frames out (gateway counter) |
| --- | --- | --- | --- | --- |
| 1,000 | 22% | 15 ms | 460 MB | 4,500/s |
| 3,000 (profiled run) | 52-55% | 34-46 ms | 0.9-1.1 GB | 14,000/s |
| 5,000 | 73-77% | 114-249 ms | 0.85-1.27 GB | 22,500/s |
| ~5,600 | 91-98%: `/metrics` stopped answering | - | 1.37 GB | - |

Connect failures began between **4,200 and 6,000** active VUs (dial timeouts, then 97.6% connect success, under the
99% threshold that stopped the run at 8,142 attempts). Handshake latency p90 went from 2 ms to 7 s: the handshake waits
behind the same saturated event loop. File descriptors were not a limit (soft limit raised to the hard one, 1,048,576;
the start scripts now raise it for every gateway).

**Limiting resource: CPU of the single event loop**, spent in socket writes. A CPU profile at 3,000 connections
(`--cpu-prof`, 148 s):

| Where | Share of all samples |
| --- | --- |
| idle | 53% |
| `ws` send path (`writev` syscall 12.6% self, `writeOrBuffer`, framing) | 16% |
| `__total__` upkeep on input (`series-store updateTotal`) | 5% |
| program / GC | 6% |
| serialization of shared update bodies (`wire.ts tail`) | 0.5% |
| scheduler flush, emit, metrics | ~5% |

About 4.5 frames per connection per second (2 subscriptions, at most 8). Every frame is one socket write per connection, so the cost follows frames out (connections x subscriptions x
the share of 250 ms slots with a change), not the input rate. Serialize-once made the JSON nearly free: in a 2,000
connection run each update body was serialized once and reused ~8 times (150,000 serializations, 1.19 million reuses,
2.2 s of CPU in 3 minutes).

## Memory per connection

2,000 connections held for 2 minutes, full state (240,000 cells):

| Run | RSS while held | Note |
| --- | --- | --- |
| resume on (default) | 1,114 MB -> **1,548 MB** (flat from 80 s) | the rings fill, then stay at their cap |
| `GW_RESUME=off` (small state) | 569 -> 579 MB | flat from the start |
| deflate on | 1,495 -> 1,929 MB | + zlib state per connection |

About **0.4 MB per connection** with full rings: each subscription keeps its last 64 frames up to 256 KB
(`GW_RESUME_FRAMES`, `GW_RESUME_RING_BYTES`), and with frames averaging ~1 KB (p99 16 KB) the byte cap is what binds.
At 10,000 connections that is ~4 GB of rings: memory would be the second wall after CPU. The rings buy gap-free
resume after a short disconnect; a smaller `GW_RESUME_RING_BYTES` trades resume depth (more `gap_too_old` snapshots)
for connections per GB.

## permessage-deflate

Same 2,000-connection run, k6 offering deflate (as browsers do):

| | off | on |
| --- | --- | --- |
| Gateway CPU | 48% | 59% |
| Bytes on the wire | 8.5 MB/s | 2.2 MB/s (-74%) |
| RSS | 1,548 MB | 1,929 MB |

## Rate bound under 100x input

`flood.int-spec.ts` (20 connections, 10 synthetic tenants, 300 cells): 200 records/s for 10 s, 20,000 records/s for
30 s (agg-flood reached the full 100x), 200/s for 10 s.

| Phase | Records in/s | Gateway CPU | Bytes out/s | Conflated |
| --- | --- | --- | --- | --- |
| before | 263 | 4.9% | 64 KB | 43% |
| spike (100x) | 19,972 | 31% | 301 KB | 96% |
| after | 199 | 3.7% | 73 KB | 30% |

Every subscription stayed at 4 Hz (fastest 5 consecutive updates: 968 ms), and every client's view equalled a fresh
snapshot afterwards. A 100x input costs ~6x the CPU and ~4.7x the bytes out (bigger frames), not 100x.

## One-hour soak

`make ws-soak`: 500 connections for 60 minutes, 2,000 records/s, full state (240,000 cells) from the start.

| | Result |
| --- | --- |
| Connections | 500 of 500 for the whole hour, none closed |
| Update rate | 4 Hz held client-side: 5 consecutive updates of a subscription spanned >= 976 ms (p1) |
| Data age | p99 1.44 s |
| Event loop p99 | 16 ms median of the samples (131 ms worst sample, during the first minutes) |
| Gateway CPU | 27% of one core average |
| Heap used | 370 -> 344 MB over the last 50 minutes: slope **-1.1 MB / 10 min** (no trend) |
| RSS | 858 -> 903 MB over the last 50 minutes: slope **+5.2 MB / 10 min** (budget: < 1) |

RSS by time: 858 MB at 10 min, 884.7 MB flat from 15 to 30 min, then steps to 887 (35 min), 894 (45 min), 903 MB
(50 min), flat to the end; the heap went down over the same time. RSS is the allocator's high-water mark (V8 keeps
the pages of its old space, 397 MB committed for 350 MB used at the end), so this reads as occasional new peaks, not a
growing set of objects. But **by the budget's definition the hour does not pass**, and one hour cannot tell
high-water steps from a slow native leak: a 3-hour soak (does RSS flatten?) and `--max-old-space-size` set to the
container size are the follow-ups.

## Spike during a soak (one partial run)

`SPIKE=1 DURATION=20m make ws-soak`: 500 connections, 2,000 records/s, x100 for 60 s at minute 10. agg-flood reached
**168,000 records/s** (84x).

- **Rate bound held**: 5 consecutive updates of a subscription spanned >= 972 ms (p1) through the whole run.
- **Input ceiling of one gateway: ~65,000 records/s** (one core). The ~10 million spike records took ~160 s to read,
  at 100% CPU; data age reached p90 90 s / p99 2 min 16 s while the reader caught up (the 5 s target does not hold
  above that input rate). The event loop stayed at p99 45-73 ms and no connection was dropped.
- agg-flood itself then ran out of memory (it built 2 s of a 200,000/s target as one batch); input stopped, so the
  post-spike phase measured nothing. Fixed (at most 50,000 records per turn, 1 s of debt); **the run was not
  repeated** (the laptop's capacity). Re-run with `SPIKE=1 DURATION=20m make ws-soak` on a bigger machine.
- 6 of 500 handshakes at the start were refused `redis_down`: 500 handshakes in the same instant made some single-use
  ticket checks miss the Redis fast-fail budget, and the closed policy refuses then (the client retries with a new
  ticket). Worth knowing for reconnect storms.

## Warm-up after a day of input

A gateway started after the hour's soak did not get ready within 2 minutes: its warm-up had to replay **11.6 million
records** of `aggregates.synthetic` (every run of the day inside the 25 h horizon). The topic is `compact,delete`, but
the log cleaner only compacts closed segments, and with the broker defaults a segment closes after 7 days or 1 GB.
agg-flood now creates its topic with 10-minute segments and 2 h retention, and the load gateway's horizon is 65
minutes. **`aggregates.out` has the same defaults**: its warm-up is bounded by traffic, not by distinct windows, until
a segment closes. At step 8's rate (300,000 records in 3.7 s, ~80,000/s) a day of a busy processor's output could
take minutes. Proposed (not changed here, it is a shared topic): `segment.ms` of about an hour on `aggregates.out`,
re-measured with `make realtime-fanout`.

## Next levers (not done in step 9)

- **Coalesce a connection's frames of one tick into one write** (`socket.cork()` around the group flushes): the send
  path is the CPU; two subscriptions per connection would halve the syscalls.
- **Resume ring size**: decide `GW_RESUME_RING_BYTES` from the reconnect data (how far back resumes actually reach).
- `__total__` upkeep per input record (5%) could be batched per consume call.
