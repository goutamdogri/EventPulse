# S6 Virtual node sweep and weights

Why this experiment and what I expect: see `notebook/stage-6/experiments/S6/Explanation.md`

S6 has no server and no load generator. It measures the hash ring of `packages/hashring` (the one EventPulse uses to
place tenants on Redis nodes and Postgres shards) directly: `sweep.mjs` builds rings with different numbers of
virtual nodes (points per node), assigns 1M tenant ids, and times lookups. The shared `loadtests/k6/analyze.py`
turns the result lines into summary rows (`jsonrow --all-lines`, added in S5).

## 1. Run the server

Nothing to start. `sweep.mjs` imports `packages/hashring/dist/index.js`; `run.sh` builds the package when `dist/` is
missing or older than `src/`. It runs pinned to one cpu (`CPU`, default 3), so lookup times are comparable. The
dashboard needs node_exporter and Prometheus (`docker compose -f infra/compose/docker-compose.yml up -d --no-deps
prom-server node-exporter grafana`); the summaries do not.

## 2. Run configuration

| Part | What | Measured |
| --- | --- | --- |
| `sweep` | virtual nodes per node 1, 16, 64, 128, 256 (the EventPulse default), 1024, 4096 x 2..10 nodes; keys = 1M tenant ids `t_0000001` ... | keys per node: max/avg, min/avg, stddev/avg (`cv`); at 4 and 10 nodes lookup ns (murmur3 + binary search, best of 3 rounds over all keys), search ns alone, murmur3 ns alone; points, memory (12 bytes per point), build ms; at 4 nodes: fraction moved when the 4th node joins and how evenly the 3 old nodes give their keys |
| `weights` | node `big` of weight 0.5, 2, 4 next to three nodes of weight 1; the ring at every vnodes count, and rendezvous | big's share vs W/(3+W); keys moved when big joins (expected W/(3+W)); keys moved when big's weight goes from W to W+1 (the minimum is the increase of its share) |

3 repeats; repeat r uses node names `r<r>-node-i` / `r<r>-big` (repeat 1: `node-i`, `big`), so every repeat is another
ring layout. 261 rows, about 3 min.

## 3. Instrumentation needed

- **ADDED BY S6**, written by `sweep.mjs` to `infra/compose/textfile/ep_s6_r<repeat>.prom`, all gauges, kept until
  `HOLD_S` (20 s) after the last repeat, then removed: `ep_s6_max_over_avg`, `ep_s6_cv`, `ep_s6_build_ms`,
  `ep_s6_memory_bytes` (labels `repeat, vnodes, nodes`), `ep_s6_lookup_ns`, `ep_s6_search_ns` (at the timed node
  counts), `ep_s6_givers_cv` (4 nodes), `ep_s6_weight_share_ratio` (labels `repeat, scheme, vnodes, weight`).
- node_exporter: `node_cpu_seconds_total` (the bench cpu).
- No code change in `packages/hashring`.

## 4. Grafana panels

| Row | Panel | What I read from it |
| --- | --- | --- |
| 1 | Max / average by vnodes | balance and its diminishing returns |
| 1 | Stddev / average (4 nodes) | the same as a spread, against 1/sqrt(vnodes) |
| 1 | Lookup time | the price per key |
| 1 | Memory and build time (10 nodes) | the price per ring and per membership change |
| 2 | Max / average by node count (256) | the default from 2 to 10 nodes |
| 2 | Givers when a 4th node joins | one neighbour vs every node |
| 2 | Weighted node share / expected | do weights work, and from which vnodes count |
| 3 | CPU busy on the bench cpu | timing validity |
| 4 | Result series per repeat | every repeat finished |

## 5. Run it

From `loadtests/k6/stage-6/S6/`.

(a) Dry run: `DRY_RUN=1 ./run.sh`

(b) Plumbing trial (never quoted):

```bash
REPEATS=1 KEYS=100000 HOLD_S=0 RESULTS_NAME=s6-trial ./run.sh
```

(c) The full experiment:

```bash
./run.sh
```

(d) Other settings: `VNODES="32 256 512" PARTS=sweep ./run.sh`, `WEIGHTS="1.5 3" PARTS=weights ./run.sh`,
`N_MAX=32 TIMED_N="4 32" ./run.sh`. One repeat by hand:

```bash
node sweep.mjs --keys 100000 --repeat 1 --vnodes "1 256" --parts sweep
```

Results in `results/<RESULTS_NAME>/`: `summary-sweep.tsv`, `summary-weights.tsv`
(`python3 ../../analyze.py table --all results/<name>/summary-sweep.tsv`), `runs.tsv`, `env.txt` (cpu and cache
sizes), `sweep.log`, `runs/s6-repeat-n<r>.jsonl`.

## 6. What this script changes on my machine

- May build `packages/hashring/dist/` (git-ignored build output).
- Writes `ep_s6_r<repeat>.prom` into `infra/compose/textfile/` (removed at the end).
- No containers, no sudo, no sysctl.

## 7. Analyze in Grafana

Import `../../../../infra/observability/dashboards/stage-6/S6 - Virtual node sweep and weights.json` (Dashboards ->
New -> Import, pick the Prometheus datasource) and set the time range to the run from `runs.tsv`. The panels show the
results as flat lines while the metrics exist; the numbers to quote are in the summary tables (every repeat and node
count separately).
