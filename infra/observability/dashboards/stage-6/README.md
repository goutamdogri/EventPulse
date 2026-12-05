# Stage 6 dashboards

One JSON per area, added by the step that builds it (docs/plans/stage-6-server-build-plan.md), imported by hand
like the Stage 1-5 JSONs (Grafana provisions only `ui-dashboards/`):

| Dashboard | Step |
| --- | --- |
| `pgbouncer.json` (generate.py) | 1 |
| `replica.json` (generate.py) | 2a, 2b |
| `partitions.json` (generate.py) | 3b |
| `ring.json` (generate.py, Redis rings) | 5a |
| `shards.json` (generate.py: shard map, routing; scatter-gather in 5c) | 5b, 5c |
| `migration.json` (generate.py: states, copy, catch-up, verification, cutover freeze, fences, cleanup; rebalance in 9) | 6a, 6b, 9 |
| `skew.json` (generate.py: skew ratios, partition heatmaps, shards, ring nodes, epochs, hot tenants) | 8 |

Data sources from step 0: Prometheus jobs `postgres-stage6` (directory and shards 2-4) and `redis-ring`.
