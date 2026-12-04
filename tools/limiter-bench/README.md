# @eventpulse/limiter-bench

Stage 5, S5-F2 (step 3b). It replays the same deterministic traffic through every limiter of `@eventpulse/ratelimit`
against Redis and measures accuracy, Redis cost, memory, latency and Redis CPU. Design and the first numbers:
[docs/design/limiter.md](../../docs/design/limiter.md#the-benchmark-harness-toolslimiter-bench).

```bash
make limiter-bench ARGS="--algorithms fixed,sliding,token,sliding-log,lease --pattern bursty --tenants 100 --duration 30s --concurrency 64"
```

| Flag | Default | |
| --- | --- | --- |
| `--algorithms` | all five | `token`, `fixed`, `sliding`, `sliding-log`, `lease` |
| `--pattern` | `steady` | `steady`, `bursty`, `boundary`, `zipf` |
| `--tenants` / `--duration` / `--concurrency` | 100 / 30s / 64 | |
| `--rate` / `--burst` / `--factor` | 50 / rate / 2 | per-tenant limit; offered load = factor × rate |
| `--nodes` / `--lease-size` / `--lease-ttl-ms` | 3 / 10 / 1000 | lease limiter: simulated nodes (round robin) |
| `--seed` | 1 | the schedule is deterministic |
| `--redis-url` | `REDIS_URL` or `redis://localhost:6379/15` | every key it creates is deleted afterwards |
| `--out` | `docs/generated/limiter-bench/<run>-<pattern>.json` | |

The run starts on a wall-clock second, so `boundary` bursts land on the scripts' window edges. Times are client
send times: near a window edge they are uncertain by up to the request's latency.

Tests:

- `pnpm test`: patterns, oracles, statistics, INFO parsing, the CLI.
- `make limiter-bench-smoke`: all five limiters for 1 s against Redis; checks the report is valid and no key is left.
