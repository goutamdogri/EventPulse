# R3 Redis failure and failover

Why this experiment and what I expect: see [notebook/stage-5/experiments/R3/Explanation.md](../../../../notebook/stage-5/experiments/R3/Explanation.md)

## 1. Run the server

Needs the pipeline (`make up`: Postgres, ep-main Redis with its replica and 3 Sentinels, Kafka, admin-api) and the
monitoring (`make monitoring-up`). `run.sh` checks that ep-main has a primary and a **healthy replica** before it
starts. Without a replica, a kill has nobody to promote.

`run.sh` starts a fresh ingest-api on :8001 for every run:

```bash
LIMITER_FAILURE_POLICY=<open|closed|local> LIMITER_EXPECTED_NODES=1 REDIS_MODE=sentinel \
RATE_LIMIT_ENABLED=true LIMITER_ALGORITHM=token LIMITER_MODE=direct PORT=8001 \
  taskset -c 0,6 node --env-file=services/ingest-api/.env services/ingest-api/dist/main.js
```

- `REDIS_MODE=sentinel`: all of the node's Redis clients (limiter, idempotency, usage) ask the Sentinels for the
  primary and follow a failover. The default (`standalone`) would keep talking to :6379.
- `LIMITER_EXPECTED_NODES=1`: there is one node, so the local fallback gets the tenant's full limit (ADR 0016: keep it
  equal to the node count).
- Everything else is the default: limiter budget 5 ms, breaker after 5 failures with a probe every 1 s, idempotency
  `IDEM_FAILURE_POLICY=open`, Redis command timeout 50 ms.
- Pinning: the node on cpus `0,6`, k6 on `1,2,3,7,8,9`. Redis and the Sentinels are containers, not pinned.

Tenants (seeded through the admin API; keys in `.run/r3-tenants.env`, git-ignored):

| Tenant | rate_per_s / burst | Sends |
| --- | --- | --- |
| `r3_hot` | 50 / 100 | 200 req/s (4x its limit: the bucket is always empty) |
| `r3_good` | 100 / 200 | 20 req/s |

## 2. Run configuration

Variable: `LIMITER_FAILURE_POLICY` = `open`, `closed`, `local`. 3 repeats, order rotated. Each run is 105 s:

| Time (s after k6 starts) | What happens |
| --- | --- |
| 0-30 | steady load (`window=pre`) |
| 30 | `docker kill` of the CURRENT primary (asked from Sentinel). SIGKILL: no shutdown, no last replication |
| 30-45 | `window=fault`: Sentinel needs `down-after-milliseconds` = 3000 to call it down, then promotes the replica; the node's clients reconnect |
| 75 | `docker start` of the killed container: it comes back and becomes a replica of the new primary |
| 45-105 | `window=after` |

Between runs `run.sh` waits (up to 120 s) until Sentinel lists the restarted node as a replica with its link `ok`.
At the end it runs `scripts/redis.sh failback`, so ep-redis (:6379) is the primary again.

A light poller writes `timeline-<testid>.tsv` every 0.25 s (one `/metrics` GET of the node and one Sentinel query).
From it, `run.sh` computes when Sentinel named the new primary and when the limiter's decisions left Redis and came
back.

Total: 9 runs x (105 s + start + about 40 s replica resync) ≈ **25 min** (the resync wait varies).

| Env | Default | What it is |
| --- | --- | --- |
| `POLICIES` | `open closed local` | the variable |
| `REPEATS` | `3` | repeats |
| `RESULTS_NAME` | `r3-<date>` | results folder |
| `DURATION` / `KILL_AT` / `RESTORE_AT` / `FAULT_WINDOW` | `105s` / `30` / `75` / `15` | run timeline (seconds) |
| `HOT_LIMIT` / `HOT_BURST` / `HOT_RPS` | `50` / `100` / `200` | r3_hot |
| `GOOD_LIMIT` / `GOOD_RPS` | `100` / `20` | r3_good |
| `EXPECTED_NODES` | `1` | `LIMITER_EXPECTED_NODES` |
| `POLL_S` | `0.25` | timeline sampling |
| `REPLICA_WAIT` | `120` | longest wait for the replica between runs |
| `PORT` / `SERVER_CPUS` / `GAP` | `8001` / `0,6` / `5` | node and rest before a run |

## 3. Instrumentation needed

Nothing was added to the code for R3.

prom-client defaults (`:8001`): `process_cpu_seconds_total`, `nodejs_eventloop_lag_p99_seconds`.

Custom metrics, ingest-api:
- limiter (`packages/ratelimit/src/metrics.ts`): `ep_ratelimit_decisions_total{algorithm,decision,source}`,
  `ep_ratelimit_fallback_total{policy,reason}`, `ep_ratelimit_breaker_state{limiter}`, `ep_ratelimit_failovers_total`,
  `ep_ratelimit_redis_rtt_seconds`
- `ep_ratelimit_requests_total{tenant,decision}` (`services/ingest-api/src/limits/limit-metrics.ts`)
- Redis clients (`packages/redis`): `ep_redis_client_ready{client}`, `ep_redis_errors_total{client,kind}`,
  `ep_redis_role_changes_total{client}`
- idempotency (`packages/idempotency`): `ep_idem_requests_total{result}`

redis_exporter (job `redis`, both ep-main nodes): `redis_up`, `redis_instance_info{role}`, `redis_connected_slaves`,
`redis_cpu_user_seconds_total`, `redis_cpu_sys_seconds_total`. node_exporter: `node_cpu_seconds_total`.

k6 (`script.js`; tags `tenant`, `window`, `policy`; label `testid=r3-<policy>-n<rep>`):
`k6_r3_status_total{tenant,s,window}` (s = 202 | 429 | 503 | other), `k6_http_req_duration_seconds`,
`k6_dropped_iterations_total`, `k6_resp_202_total` / `k6_resp_429_total` / `k6_resp_other_total`.

## 4. Grafana panels

Dashboard: [R3 - Redis failover.json](../../../../infra/observability/dashboards/stage-5/R3%20-%20Redis%20failover.json)
(from `dashboard.spec.json`). `[w]` = `$__rate_interval`, `:8001` = `instance=~".*:8001"`.

| # | Panel | Query | What it shows |
| --- | --- | --- | --- |
| 1.1 | Responses by tenant and status | `sum by (tenant,s)(rate(k6_r3_status_total{testid=~"r3-.*"}[w]))` | availability per policy |
| 1.2 | r3_hot admitted vs limit | `sum(rate(ep_ratelimit_requests_total{:8001,tenant="r3_hot",decision="allowed"}[w]))`, `vector(50)` | over-admission, the extra burst |
| 1.3 | r3_good latency | `histogram_quantile(q, sum(rate(k6_http_req_duration_seconds{tenant="good"}[w])))` | cost of the outage for a good tenant |
| 1.4 | Decisions by source | `sum by (source)(rate(ep_ratelimit_decisions_total{:8001}[w]))` | redis / local / failopen |
| 2.1 | Redis role per node | `max by (instance,role)(redis_instance_info)`, `redis_up` | promotion |
| 2.2 | Breaker and fallbacks | `max(ep_ratelimit_breaker_state{:8001})`, `sum by (policy,reason)(rate(ep_ratelimit_fallback_total{:8001}[w]))` | the policy at work |
| 2.3 | Redis clients ready / errors | `min by (client)(ep_redis_client_ready{:8001})`, `sum by (client,kind)(rate(ep_redis_errors_total{:8001}[w]))` | reconnects |
| 2.4 | Idempotency outcomes | `sum by (result)(rate(ep_idem_requests_total{:8001}[w]))` | accepted without dedup |
| 2.5 | Limiter RTT p99 | `histogram_quantile(0.99, sum by (le)(rate(ep_ratelimit_redis_rtt_seconds_bucket{:8001}[w])))` | after recovery |
| 2.6 | Failovers followed | `sum(ep_ratelimit_failovers_total{:8001})`, `sum by (client)(ep_redis_role_changes_total{:8001})` | one per run |
| 3.1-3.3 | API CPU, Redis CPU per node, host CPU | `process_cpu_seconds_total`, `redis_cpu_*`, `node_cpu_seconds_total` | cost |
| 4.1 | Dropped iterations | `sum by (testid)(rate(k6_dropped_iterations_total{testid=~"r3-.*"}[w]))` | must be 0 |
| 4.2 | Other responses | `sum by (tenant)(rate(k6_r3_status_total{s="other"}[w]))` | must be 0 |
| 4.3 | Replicas | `max(redis_connected_slaves)` | 1 before each kill |
| 4.4 | Event-loop lag | `nodejs_eventloop_lag_p99_seconds{:8001}` | node health |

Verify in Explore:

```promql
count by (tenant, s, window) (k6_r3_status_total{testid=~"r3-.*"})
max by (instance, role) (redis_instance_info{job="redis"})
```

## 5. Run it

```bash
loadtests/k6/stage-5/R3/run.sh                                              # full, about 25 min
DRY_RUN=1 loadtests/k6/stage-5/R3/run.sh                                    # plan and order only
REPEATS=1 POLICIES=local RESULTS_NAME=r3-trial loadtests/k6/stage-5/R3/run.sh   # trial, never quoted
```

The failover by hand (what a run does at 30 s and 75 s):

```bash
scripts/redis.sh info                            # who is primary, is the replica ok
docker kill "$(scripts/redis.sh primary)"        # remember the name it printed
scripts/redis.sh info                            # after ~4 s: the other node is primary
docker start <the killed container>              # it comes back as a replica
make redis-failback                              # ep-redis (:6379) primary again
```

Watch during a run:

```bash
watch -n0.5 scripts/redis.sh info
watch -n1 'curl -s localhost:8001/metrics | grep -E "^ep_ratelimit_(decisions_total|fallback_total|breaker_state)"'
```

Results in `loadtests/k6/stage-5/R3/results/<RESULTS_NAME>/`:
- `summary.tsv`: one row per run (shared `analyze.py`), with these columns:
  - from the timeline (ms after the kill): `promotion_ms`, `redis_away_ms`, `redis_back_ms`
  - r3_hot: `hot_202`, `hot_excess` (= `hot_202` - (burst + limit x 105 s)), `hot_202_fault`, `hot_503`
  - r3_good: `good_202`, `good_not202`, `good_p99_pre_ms`, `good_p99_fault_ms`
  - over the run: `fallbacks`, `idem_fail_open`
- `timeline-<testid>.tsv`: ms, primary, decisions by source (cumulative), fallbacks, breaker state, idempotency
  fail_open
- `fault-<testid>.env`: kill and restore times (ms), which container
- `runs.tsv`, `env.txt`, `server-<policy>.out`, the runner's `<timestamp>/` folders

```bash
python3 loadtests/k6/analyze.py table loadtests/k6/stage-5/R3/results/<name>/summary.tsv
```

## 6. What this script changes on my machine

- **Kills a Redis container**: `docker kill` of the current ep-main primary (`ep-redis` or `ep-redis-replica`) in
  every run, and `docker start` of it 45 s later. The EXIT trap starts it again if the script is interrupted. A kill
  loses writes that had not reached the replica yet (asynchronous replication).
- **Moves the primary**: after each run the primary is whichever node was promoted. At the end
  `scripts/redis.sh failback` (a Sentinel failover) makes ep-redis (:6379) the primary again. If that fails, run
  `make redis-failback`.
- **Other services are hit too**: everything from `make up` that uses `REDIS_MODE=standalone` on :6379 (the ingest-api
  on :8000 and the others) loses Redis whenever ep-redis is killed, and gets a read-only replica until the failback.
  Expect errors in their logs during the experiment.
- No sudo, no sysctl, no tc.
- Postgres: tenants `r3_hot`, `r3_good`, their limits, new API keys per run. `.run/r3-tenants.env`.
- Kafka: the admitted events (about 70/s, more under `open` during the outage).
- Processes: an ingest-api on :8001 per run and the poller, both stopped after the run and on exit.

## 7. Analyze in Grafana

Import `infra/observability/dashboards/stage-5/R3 - Redis failover.json`. Zoom to one run at a time from `runs.tsv`
(the kill is at start + 30 s), and read:

1. Row 4: clean run? There must be one replica before the kill and no dropped iterations.
2. Row 2: the failover itself (role per node, breaker, client reconnects).
3. Row 1: what tenants experienced (status per tenant, admitted vs limit, latency).
4. Then the exact times in `timeline-<testid>.tsv`. Prometheus samples once a second, which is too coarse for a 4 s
   event.
