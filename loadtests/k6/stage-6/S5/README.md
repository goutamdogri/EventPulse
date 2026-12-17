# S5 Modulo vs consistent hashing

Why this experiment and what I expect: see `notebook/stage-6/experiments/S5/Explanation.md`

S5 has no server and no load generator. The thing under test is an algorithm: given a list of nodes, which node
owns a key, and how many keys change owner when the list changes. `movement.mjs` uses the routers of
`packages/hashring` (the ring EventPulse uses for Redis and Postgres shards, plus the modulo and rendezvous baselines
kept for comparison) directly, assigns every key for every node list, and compares the assignments. The shared
`loadtests/k6/analyze.py` turns the result lines into summary rows (`jsonrow --all-lines`, added for S5).

## 1. Run the server

Nothing to start. `movement.mjs` imports `packages/hashring/dist/index.js`; `run.sh` builds the package first when
`dist/` is missing or older than `src/` (`pnpm --filter @eventpulse/hashring build`). It runs pinned to one cpu
(`CPU`, default 3) so the lookup times of the schemes are comparable. The dashboard needs node_exporter and Prometheus
running (`docker compose -f infra/compose/docker-compose.yml up -d --no-deps prom-server node-exporter grafana`); the
summaries do not.

## 2. Run configuration

| What | Values |
| --- | --- |
| Keysets | `tenant`: 1M sequential tenant ids `t_0000001` ... (how EventPulse tenants look); `uuid`: 1M random UUIDs (seeded) |
| Schemes | `modulo` (`hash(key) % N`), `ring` (256 virtual nodes per node, the EventPulse default), `ring-v1` (1 point per node, the ring without virtual nodes), `rendezvous` (highest random weight). All use murmur3 |
| Transitions | `add` 3 -> 4 (node-3 joins), `remove_newest` 4 -> 3 (node-3 leaves again), `remove_middle` 4 -> 3 (node-1 leaves: modulo's node list shifts), `remove_of_3` 3 -> 2 (node-1 leaves) |
| Sweep | `add_N_(N+1)` for N = 1..9 |
| Repeats | 3. Repeat r uses node names `r<r>-node-i` (repeat 1: `node-i`, as in production) and UUID seed r: the ring's points move with the names, so the ring results vary between repeats; modulo and rendezvous vary only by sampling |

3 repeats x 2 keysets x 4 schemes x 13 comparisons = 312 rows, about 4 min.

## 3. Instrumentation needed

- **ADDED BY S5**, written by `movement.mjs` to `infra/compose/textfile/ep_s5_r<repeat>.prom` (labels `repeat,
  keyset, scheme, transition`), all gauges, kept until `HOLD_S` (20 s) after the last repeat, then removed:
  `ep_s5_moved_fraction`, `ep_s5_minimum_fraction`, `ep_s5_unnecessary_fraction`, `ep_s5_max_over_avg{state}`,
  `ep_s5_lookup_ns`, and for the add transition `ep_s5_moved_keys{direction=to|from,node}`.
- **ADDED BY S5**: `analyze.py jsonrow --all-lines` (every line of a JSONL file becomes one row).
- node_exporter: `node_cpu_seconds_total` (the bench cpu).
- No code change in `packages/hashring`.

Columns of the summaries: `moved` / `moved_frac` (keys that changed owner), `minimum_frac` (keys the new node owns
afterwards, or the leaving node owned: they have to move in any scheme), `theory_ring` (1/(N+1) or 1/N),
`theory_modulo` (N/(N+1), add only), `unnecessary_frac` (share of the moved keys that went from a node that stays to a
node that was already there), `givers` (add: how many old nodes gave keys), `receivers` (remove: how many nodes got
the leaving node's keys), `moved_to` / `moved_from` (per node), `max_over_avg_before/after` (balance), `lookup_ns`,
`build_ms` (building the router).

## 4. Grafana panels

| Row | Panel | What I read from it |
| --- | --- | --- |
| 1 | Fraction moved by scheme and transition | 3/4 vs 1/4 |
| 1 | Moved vs the minimum (add) | how much more than necessary modulo moves |
| 1 | Sweep N -> N+1 | modulo gets worse as N grows, the ring better |
| 2 | Keys moved to / from each node | who receives and who gives |
| 2 | Unnecessary moves | moves between nodes that did not change |
| 2 | Balance after the change | what virtual nodes are for |
| 3 | Lookup cost, cpu | the price of each scheme per key |
| 4 | Result series per repeat | every repeat finished |

## 5. Run it

From `loadtests/k6/stage-6/S5/`.

(a) Dry run: `DRY_RUN=1 ./run.sh`

(b) Plumbing trial (never quoted):

```bash
REPEATS=1 KEYS=100000 HOLD_S=0 RESULTS_NAME=s5-trial ./run.sh
```

(c) The full experiment:

```bash
./run.sh
```

(d) Other settings: `SCHEMES="modulo ring" ./run.sh`, `KEYS=10000000 REPEATS=1 ./run.sh` (about 12 min, 1 GB of memory),
`SWEEP_MAX=20 ./run.sh`. One repeat by hand, results on stdout:

```bash
node movement.mjs --keys 100000 --repeat 1 --schemes "modulo ring"
```

Results in `results/<RESULTS_NAME>/`: `summary-transition.tsv` and `summary-sweep.tsv`
(`python3 ../../analyze.py table --all results/<name>/summary-transition.tsv`), `runs.tsv` (start/end epochs),
`env.txt`, `movement.log`, `runs/s5-repeat-n<r>.jsonl` (every comparison of a repeat).

## 6. What this script changes on my machine

- May build `packages/hashring/dist/` (the normal `pnpm build` output, git-ignored).
- Writes `ep_s5_r<repeat>.prom` into `infra/compose/textfile/` (removed at the end).
- No containers, no sudo, no sysctl.

## 7. Analyze in Grafana

Import `../../../../infra/observability/dashboards/stage-6/S5 - Modulo vs consistent hashing.json` (Dashboards -> New
-> Import, pick the Prometheus datasource) and set the time range to the run from `runs.tsv`. The panels show the
results as flat lines while the metrics exist; the numbers to quote are in the summary tables, which hold every
repeat separately.
