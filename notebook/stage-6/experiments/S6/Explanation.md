# S6 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

EventPulse's ring uses 256 virtual nodes per node of weight 1 (`DEFAULT_VNODES_PER_WEIGHT`), chosen in Stage 6 step
4a/4b from a benchmark. I want to measure the trade-off myself: how balance improves with the number of points,
where it stops being worth it, what each point costs in lookup time, memory and build time, how points change the
way a new node takes its keys, and whether weights give a bigger node a proportional share. Then I can defend 256 (or
not) and know which vnodes count to pick if nodes ever get different capacities.

## Hypothesis

Balance improves with more virtual nodes with diminishing returns: the spread of node loads falls roughly like
1/sqrt(V). Lookup time grows slowly (log2 of the points, plus cache misses once the point array leaves the L1
cache), memory and build time grow linearly. With many points a new node takes keys from every old node; with one
point from exactly one. A node of weight W gets about W/(3+W) of the keys next to three nodes of weight 1, and the
accuracy of that follows the number of points; rendezvous gets it right without points.

## Predictions (written before the run)

Common numbers: 1M tenant ids, so sampling alone gives a node's share about ±0.2% (at 4 nodes); murmur3; L1d 48 KB
and L2 1.25 MB per core; 12 bytes per point.

1. **max/avg, worst over 2..10 nodes:** 1 vnode 2.5-4; 16: 1.4-1.8; 64: 1.2-1.3; 128: 1.15-1.25; 256: 1.08-1.15;
   1024: 1.04-1.07; 4096: 1.02-1.04. Every 4x more points roughly halves the excess over 1.
2. **stddev/avg at 4 nodes:** about k/sqrt(V) with k between 0.7 and 1: about 0.7-1 at V=1, 0.06 at 256, 0.015 at
   4096 (where the 0.2% sampling noise is no longer negligible). The three repeats differ a lot at small V and hardly
   at large V.
3. **lookup ns (hash + search):** murmur3 alone about 40-50 ns per key, the same for every V. Search alone about 10-20
   ns at V=1 growing to about 60 ns at 256 and 90-110 ns at 4096 x 10 nodes (160 KB of point hashes: more than L1,
   inside L2). So the default costs about 1.5x the lookup of V=16, and 4096 about 1.3x the default.
4. **memory and build:** linear in N x V: 10 nodes x 256 = 2560 points = 30 KB, built in about 1 ms; 10 x 4096 =
   40,960 points = 480 KB, about 20-40 ms (sorting n log n).
5. **a 4th node joins:** moved about 0.25 at every V except V=1 (anything from about 0.02 to 0.5). Givers: at V=1
   exactly one node gives everything (max/min infinite, cv about 1.41); at 16 max/min about 2-4; at 256 about 1.1-1.5;
   at 4096 under 1.1.
6. **weights:** ring share / expected within ±10% at V >= 256 and ±3% at V >= 1024 for W = 2 and 4; at V = 1 far
   off, and for W = 0.5 at V = 1 the big node gets 1 point, like a weight-1 node (expected 0.143, it gets about a
   quarter on average). Rendezvous within ±1% for every W.
7. **join and reweight movement:** keys moved when big joins = its share (the minimum); when big goes from W to W+1
   the ring moves only the new points' keys, all to big: close to the minimum (W=2 -> 3: 0.5 - 0.4 = 0.10) at large V;
   rendezvous also moves only keys to big (raising one weight only raises that node's scores).

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | none: `packages/hashring` (built `dist/`) called directly by `sweep.mjs` |
| Sysctls           | none |
| Route / generator | `sweep.mjs` (Node 24), one process per repeat, pinned to cpu 3 |
| Matrix            | sweep: 7 vnodes counts x 9 node counts (lookup timed at 4 and 10 nodes); weights: 3 weights x (7 ring vnodes counts + rendezvous); 3 repeats with other node names; 261 rows, about 3 min |
| Dashboard         | [S6 - Virtual node sweep and weights.json](../../../../infra/observability/dashboards/stage-6/S6%20-%20Virtual%20node%20sweep%20and%20weights.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. `./run.sh` builds `packages/hashring` if needed and records env.txt (cpu model, cache sizes).
2. Per repeat, sweep: for every V and N build the ring (timed), count keys per node with precomputed hashes, and at
   N = 4 and 10 time full lookups, the search alone and murmur3 alone (best of 3 rounds over 1M keys); at N = 4
   compare with the 3-node ring (moved, givers). Weights: for each W and each router, big's share, the keys moved when
   it joins and when its weight goes up by 1. One JSON line per row; analyze.py makes summary-sweep.tsv and
   summary-weights.tsv.
3. Balance numbers are compared per V as the worst and the median over the 9 node counts and 3 repeats; a prediction
   holds if the median and the worst both fall in the predicted range.
4. Discard rules, decided now: a repeat that did not finish; the ns columns of a repeat during which the bench cpu
   was busy with something else.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
