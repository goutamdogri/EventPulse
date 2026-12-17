# S5 Experiment explanations

Status: PRE-RUN. Written 2026-12-17 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

EventPulse places tenants on Redis nodes and Postgres shards with a hash ring (S6-F4/F5), and every placement change
becomes a tenant migration (S6-F6). I want to see with my own numbers why the ring and not the obvious
`hash % N`: how many keys each scheme moves when one node is added or removed, how many of those moves were
necessary, which nodes give and receive them, and what each scheme costs per lookup. Then I can explain the
choice of the ring (and of 256 virtual nodes), and know what to expect from a real rebalance: about how many tenants
move when a shard is added.

## Hypothesis

Adding one node to N moves about N/(N+1) of the keys under modulo and about 1/(N+1) under the ring and rendezvous;
removing one moves about N/(N+1) (modulo) vs only the leaving node's keys. With modulo most moves go between nodes
that did not change; with the ring and rendezvous every move involves the added or removed node. The ring with 256
virtual nodes takes keys from every old node about evenly, the ring with one point per node from exactly one, and
its fraction depends on where the point lands. Sequential tenant ids behave like random UUIDs (murmur3).

## Predictions (written before the run)

Common numbers: 1M keys per keyset, so the sampling noise of a fraction is about sqrt(p(1-p)/n) ≈ 0.0004; murmur3
everywhere. For modulo the exact fractions follow from counting `h mod lcm(N_before, N_after)`.

1. **modulo, add 3 -> 4:** moved 0.750 (±0.002). 2/3 of the moved keys go between old nodes (unnecessary share
   0.667); the new node gets 0.250 of all keys (the minimum), each old node receives about 1/6 of the keys from the
   other old nodes. All 4 nodes receive keys.
2. **modulo, remove_newest (4 -> 3) and remove_middle (4 -> 3, node-1):** both 0.750, unnecessary share 0.667;
   **remove_of_3 (3 -> 2):** 0.667, unnecessary share 0.5. Removing the middle node is no worse than the last one:
   the divisor changes either way.
3. **ring (256 vnodes), add 3 -> 4:** moved = the new node's share, 0.25 within about ±0.025 (balance at 4 nodes is
   about max/avg 1.1, so a node's share lies roughly between 0.22 and 0.28, depending on the repeat's node names);
   unnecessary share 0; givers 3, each giving about 1/12 of the keys. **remove_newest:** exactly the same number of
   keys as the add of the same repeat (the same arcs go back). **remove_middle:** node-1's share, 0.25 ± 0.025,
   receivers 3. **remove_of_3:** about 0.33.
4. **ring-v1 (1 point per node), add 3 -> 4:** moved anywhere from about 0.02 to about 0.6 depending on where the
   point lands (1/4 on average over many layouts, but with 3 repeats I expect three quite different values);
   unnecessary share 0; givers exactly 1; max/avg after the change often 1.5-2.5.
5. **rendezvous, add 3 -> 4:** 0.250 ± 0.002 in every repeat (it does not depend on the node names the way the ring
   does: every node's share is 1/N up to sampling), givers 3 evenly, unnecessary share 0, max/avg about 1.00.
6. **sweep:** modulo N/(N+1): 0.50, 0.67, 0.75, 0.80 ... 0.90 for 9 -> 10. Ring and rendezvous 1/(N+1): 0.50, 0.33,
   0.25 ... 0.10, the ring within about ±10% of it, rendezvous within ±1%.
7. **keysets:** tenant ids and UUIDs within 0.005 of each other for every scheme and transition.
8. **lookup cost (one cpu):** modulo the cheapest (one hash, about 50-100 ns), ring about 1.5-2x that (hash + binary
   search over 1024 points), ring-v1 about modulo's, rendezvous about N times one hash: about 400-600 ns at 4 nodes
   and 1-1.5 µs at 10 nodes.

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | none: `packages/hashring` (built `dist/`) called directly by `movement.mjs` |
| Sysctls           | none |
| Route / generator | `movement.mjs` (Node 24), one process per repeat, pinned to cpu 3 |
| Matrix            | 2 keysets x 4 schemes x (4 transitions + 9 sweep steps); 3 repeats (node names and UUID seed per repeat); 312 rows, about 4 min |
| Dashboard         | [S5 - Modulo vs consistent hashing.json](../../../../infra/observability/dashboards/stage-6/S5%20-%20Modulo%20vs%20consistent%20hashing.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. `./run.sh` builds `packages/hashring` if needed and records env.txt.
2. Per repeat: for each keyset and scheme, build a router for every node list (1..10 nodes, 4 minus node-1, 3 minus
   node-1), assign all keys to each, then compare the assignments of every transition: keys moved, the minimum, the
   unnecessary share, per-node counts, balance, lookup ns over 200k keys. One JSON line per comparison; analyze.py
   turns them into summary-transition.tsv and summary-sweep.tsv.
3. A prediction holds if all 3 repeats agree with it (for ring-v1: if the three repeats spread as described).
   Fractions are compared with the theory column in the same row.
4. Discard rules, decided now: a repeat that did not finish (fewer than 104 rows); lookup ns of a repeat during which
   the bench cpu was busy with something else (row 3 of the dashboard), for the ns column only.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
