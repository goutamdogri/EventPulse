# C8 Outbox failure modes

Why this experiment and what I expect: see notebook/stage-3/experiments/C8/Explanation.md

## 1. Run the server

`run.sh` starts everything it needs itself. The only things I start by hand are the stack and the builds:

- Docker stack up (`docker compose -f infra/compose/docker-compose.yml -f infra/compose/docker-compose.kafka.yml up -d`): 3 Kafka brokers (`ep-kafka1..3`), Postgres (`ep-postgres`), the schema registry on :8081, Prometheus, Grafana, node_exporter (with the textfile directory `infra/compose/textfile` mounted), kafka-exporter, postgres-exporter. Redis and toxiproxy are not used.
- Migrations applied (tables `tenants`, `tenant_config`, `outbox` from `db/migrations/0008_tenant_config_outbox.sql`) and the schema `config.changed-value` registered (`make schemas`). The preflight checks both.
- Nothing listening on :8020 (admin-api), :8021 or :8022 (outbox-relay). `make up` starts a relay on :8021 when its `.env` exists: stop it first.
- Both services built: `pnpm --filter @eventpulse/admin-api build` and `pnpm --filter @eventpulse/outbox-relay build` (it builds `packages/outbox` first, which holds the C8 hook). The preflight refuses a relay `dist` without `ep_outbox_relay_claim_lost_total`.
- `services/admin-api/.env` and `services/outbox-relay/.env` exist (`DATABASE_URL`). `run.sh` passes everything else on the command line and unsets the same names from my shell first, because variables already set win over `--env-file`.
- The admin-api is started by `run.sh` once per trial with `node --env-file=.env dist/main.js`, `PORT=8020`, its own admin key, `CONFIG_TOPIC=<trial topic>`, `OUTBOX_NOTIFY=true`.
- Every relay runs with `RELAY_TOPICS=<trial topic>` and a `RELAY_LOCK_KEY` of this invocation only, so it touches no other outbox row and competes with no other relay. Other settings: `RELAY_BATCH_SIZE=100`, `RELAY_POLL_MS=200`, `RELAY_LISTEN=true`, `RELAY_STANDBY_POLL_MS=1000`, `RELAY_SEND_TIMEOUT_MS=10000`, `RELAY_RETENTION_MS=0` (no deletes during a trial), `OUTBOX_GAUGE_POLL_MS=500` (instead of 2000, for a finer age line).
- Crash trials arm relay A with the fault injector (`DEBUG_FAULTS=true`): in a steady trial with `POST /debug/faults {"faults":"relay:<point>"}` at 20 s (the next hit of that point kills the process), in a backlog trial with `FAULTS=relay:<point>@b1` at start (its first batch). The relay prints `[fault] CRASH_AT=relay:<point> ... rows=<n>` before the SIGKILL; `run.sh` takes the batch size from that line.
- Pinning (CPU ids): admin-api 0,6 | relay A 1 | relay B or the watcher 7 | Kafka brokers 2,8,3,9 | k6 4,10 | Prometheus, Grafana, exporters, Postgres, the schema registry and the order checker 5,11. The container cpusets are moved with `docker update` and put back when the script ends.

## 2. Run configuration

Two parts, both run by default (`PARTS="crash multi"`). Every trial has the same input: k6 sends **50 config PUTs/s for 60 s** over **10 fresh tenants** (one change per tenant every 200 ms), so 3,000 outbox rows per trial. Each trial gets its own topic (6 partitions, RF 3, `min.insync.replicas=2`) and its own tenants, so versions start at 1.

**Part 1, crash.** Two variables:

- `CRASH` point, 3 levels: `relay:before-publish` (rows claimed and locked, nothing produced), `relay:after-publish-before-mark` (Kafka acked, `published_at` not set), `relay:after-mark-before-commit` (acked, `published_at` set, not committed).
- `MOMENT`, 2 levels: `steady` (relay A runs from 0 s and is armed at 20 s: it dies at its next batch) and `backlog` (no relay from 0 to 20 s, 1,000 rows pile up; relay A starts at 20 s armed with `@b1` and dies in its first batch of 100).

One trial: topic, tenants, order checker, admin-api, watcher relay (`OUTBOX_RELAY_ENABLED=false` on :8022: it publishes nothing and only reports the backlog gauges, so the oldest unpublished age is visible while relay A is dead), k6 starts, the crash, relay A stays dead `DOWN_S`=10 s, a new relay (no fault) starts on :8021, k6 ends at 60 s, the script waits until every row is published and the checker has read every record. 6 cells x 3 repeats = 18 trials; the cell order flips every other repeat.

**Part 2, multi.** The variable is `RELAY_MODE`, 2 levels: `single` and `multi`. Always two relays (A on :8021 cpu 1, B on :8022 cpu 7), both started 20 s into the stream (backlog 1,000 rows, then the steady stream). single: one takes the advisory lock, the other stands by. multi: both claim with `SKIP LOCKED` and publish at the same time. 2 levels x 3 repeats = 6 trials, order flipped every other repeat.

Total: about 32 min for part 1 and 11 min for part 2 (`DRY_RUN=1` prints it).

| Variable | Default | Meaning |
|---|---|---|
| `PARTS` | `crash multi` | which parts run |
| `RATE` | `50` | config PUTs/s (= outbox rows/s) |
| `TENANTS` | `10` | tenants in the stream |
| `DURATION_S` | `60` | length of the stream of one trial |
| `CRASH_LIST` | the 3 relay points | crash points of part 1 |
| `MOMENT_LIST` | `steady backlog` | moments of part 1 |
| `REPEATS` | `3` | repeats of part 1 |
| `CRASH_AT_S` | `20` | seconds into the stream: arm (steady) or start the armed relay (backlog) |
| `DOWN_S` | `10` | seconds between the kill and the start of the new relay |
| `CRASH_WAIT_S` | `15` | longest wait for the armed relay to die |
| `MODE_LIST` | `single multi` | relay modes of part 2 |
| `MULTI_REPEATS` | `3` | repeats of part 2 |
| `BACKLOG_S` | `20` | part 2: both relays start this many seconds into the stream |
| `BATCH_SIZE` | `100` | `RELAY_BATCH_SIZE` of every relay |
| `PARTITIONS` | `6` | partitions of each topic |
| `GAP_S` | `10` | quiet seconds after each trial |
| `DRAIN_TIMEOUT_S` | `120` | longest wait for "all published" and for the checker |
| `RESULTS_NAME` | `c8-outbox-failure-modes` | results folder |
| `DRY_RUN` | `0` | `1` prints the plan and runs nothing |

Files written:

- `crash.tsv` (part 1): one line per trial. Columns: status (`ok`, `FAILED` = k6 exit code, `NO_CRASH`, `DIED_OTHERWISE` = died without the fault line, `ARM_FAILED`, `NO_RESTART`, `DRAIN_TIMEOUT`, `CHECK_SHORT` = the checker read fewer records than the topic holds); `died`, `batch_at_crash` (rows of the batch that was killed, from the fault line); at the kill: `published_at_kill`, `unpublished_at_kill`, `claimed_at_kill` (unpublished rows with attempts > 0), `kafka_at_kill` (records already in the topic); `down_s` (kill to the new relay ready); `enqueued` (admin-api counter); from Postgres at the end: `rows`, `published`, `retried` (attempts > 1), `max_attempts`, `delay_p50_s` / `delay_p99_s` / `delay_max_s` (`published_at - created_at`); `kafka` (records in the topic); from the checker: `consumed`, `distinct`, `duplicates`, `max_copies`, `violations`, `version_gaps`; `lost` (= rows - distinct event_ids read); the new relay's `republished_new_relay` and `batches_new_relay`; k6 `puts_ok`, `dropped`.
- `multi.tsv` (part 2): one line per trial. Same idea, plus `backlog_rows` (committed before the relays started), `catchup_s` (relay start to the last of those rows published, from Postgres), `pub_a` / `pub_b`, `repub_a` / `repub_b`, `claim_lost_a` / `claim_lost_b`, `batches_a` / `batches_b`, `violations_backlog` / `violations_steady` (split by the outbox id of the violating message: up to the last backlog id, or after it), `reorder_depth_max`.
- `summary-crash.tsv` and `summary-multi.tsv`: one line per trial from the shared `analyze.py` (PUT latency and response classes, the row audit `--rows` = outbox rows of the trial against 200 answers, plus the extras above). Two files because the two parts compare different variables.
- `captures/<testid>.txt` (start, armed, kill and restart lines with the Postgres and Kafka numbers at the kill), `captures/<testid>.violations.tsv` (every order violation: tenant, version, highest version read before it, outbox id, partition, offset), `captures/<testid>.check.state` (the checker's final counts), `captures/<testid>.admin.out`, `<testid>.relay-*.out`, `<testid>.checker.err`, `<testid>.k6.out`.

## 3. Instrumentation needed

- prom-client defaults used: `nodejs_eventloop_lag_p99_seconds` (admin-api and relays).
- Custom server metrics used:
  - admin-api: `ep_outbox_enqueued_total{topic}`, `ep_admin_config_puts_total{result}`, `ep_admin_config_put_seconds_bucket`.
  - outbox-relay: `ep_outbox_unpublished`, `ep_outbox_oldest_unpublished_age_seconds`, `ep_outbox_published_total{topic}`, `ep_outbox_republished_total{topic}`, `ep_outbox_publish_latency_seconds_bucket`, `ep_outbox_relay_is_leader`, `ep_outbox_relay_cycle_failures_total`.
  - ADDED BY C8: `ep_outbox_relay_batch_rows` (histogram, no labels, buckets 1 to 500): rows in one published batch. In `services/outbox-relay/src/metrics.ts`, observed in `published()`.
  - ADDED BY C8: `ep_outbox_relay_claim_lost_total` (counter, no labels): rows a relay claimed but could not lock because another relay had them or had already published them. New observer hook `claimLost` in `packages/outbox/src/relay.ts` (`cycle()`, after the lock query), with a unit test in `packages/outbox/src/outbox.spec.ts`; counter in `services/outbox-relay/src/metrics.ts`; listed in `services/outbox-relay/README.md`.
- Textfile metrics (node_exporter, job `node`), ADDED BY C8 in `order-check.py` (this folder), labels `testid`, `part`, `variant`, `moment`: `ep_c8_consumed_total`, `ep_c8_distinct_events`, `ep_c8_duplicates_total`, `ep_c8_order_violations_total`, `ep_c8_reorder_depth_max`, `ep_c8_max_copies`. Written to `infra/compose/textfile/ep_c8.prom` every 0.5 s, removed at the end of each trial.
- k6 metrics used (exist in Prometheus only after a k6 run): `k6_dropped_iterations_total`, ADDED BY C8 in `script.js`: `k6_c8_puts_total` (tag `outcome` = ok / unavailable / other), plus `resp_200` / `resp_503` / `resp_other` for `analyze.py`.
- node_exporter metrics used: `node_cpu_seconds_total`.

## 4. Grafana panels

`[w]` = `$__rate_interval`. Job filters are left out (`eventpulse-outbox-relay` on the relay metrics, `eventpulse-admin-api` on the admin-api ones, `node` on CPU).

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | Duplicates at the consumer (crash trials) | `max by (variant, moment)(ep_c8_duplicates_total{part="crash"})` | republished copies the checker read |
| 1.2 | Order violations at the consumer (two-relay trials) | `max by (variant)(ep_c8_order_violations_total{part="multi"})` | single vs multi |
| 1.3 | Oldest unpublished row | `max by (instance)(ep_outbox_oldest_unpublished_age_seconds)` | the delay while the relay is dead |
| 1.4 | Unpublished rows | `max by (instance)(ep_outbox_unpublished)` | the backlog |
| 1.5 | Committed vs published rows/s | `sum(rate(ep_outbox_enqueued_total[w]))`, `sum by (instance)(rate(ep_outbox_published_total[w]))` | catch-up after the restart |
| 1.6 | Commit to published latency | `histogram_quantile(0.5 / 0.99, sum by (le, instance)(rate(ep_outbox_publish_latency_seconds_bucket[w])))` | ms normally, seconds after a crash |
| 2.1 | Rows per published batch | `histogram_quantile(0.5 / 0.99, sum by (le, instance)(rate(ep_outbox_relay_batch_rows_bucket[w])))` | what a crash would resend |
| 2.2 | Republished vs real duplicates | `sum by (instance)(increase(ep_outbox_republished_total[w]))`, `sum by (variant)(increase(ep_c8_duplicates_total[w]))` | the upper bound vs the truth |
| 2.3 | Claimed but taken by the other relay | `sum by (instance)(rate(ep_outbox_relay_claim_lost_total[w]))` | multi mode overlap |
| 2.4 | Which relay is active | `max by (instance)(ep_outbox_relay_is_leader)` | leader, standby, takeover |
| 2.5 | Published per relay | `sum by (instance)(rate(ep_outbox_published_total[w]))` | who does the work |
| 2.6 | How far back a late message was | `max by (variant, part)(ep_c8_reorder_depth_max)` | swapped neighbours or whole batches |
| 3.1 | CPU busy per pinned group | `1 - avg(rate(node_cpu_seconds_total{mode="idle",cpu=~"$cpu_<group>"}[w]))` | admin, relay_a, relay_b, brokers, k6, infra |
| 3.2 | Event-loop lag p99 | `max by (job, instance)(nodejs_eventloop_lag_p99_seconds)` | admin-api and relays |
| 3.3 | Config PUT latency | `histogram_quantile(0.5 / 0.99, sum by (le)(rate(ep_admin_config_put_seconds_bucket[w])))` | writers vs a dead relay |
| 4.1 | k6 dropped iterations | `sum by (testid)(increase(k6_dropped_iterations_total[w]))` | must be 0 |
| 4.2 | PUTs that were not 200 (stat) | `sum(increase(k6_c8_puts_total{outcome!="ok"}[$__range]))` | must be 0 |
| 4.3 | admin-api PUT results | `sum by (result)(rate(ep_admin_config_puts_total[w]))` | only ok |
| 4.4 | Relay cycle failures | `sum by (instance)(increase(ep_outbox_relay_cycle_failures_total[w]))` | must be 0 |
| 4.5 | k6 CPU busy | node CPU on `$cpu_k6` | under 70 % |
| 4.6 | Checker: messages read | `max by (testid)(ep_c8_consumed_total)`, `max by (testid)(ep_c8_distinct_events)` | the checker keeps up |

Verify in Grafana Explore after a run:

```promql
count by (part, variant, moment) (ep_c8_consumed_total)
sum by (instance) (ep_outbox_relay_batch_rows_count)
```

## 5. Run it

```bash
cd loadtests/k6/stage-3/C8
DRY_RUN=1 ./run.sh                                                                                              # (a) print the plan, run nothing
PARTS=crash CRASH_LIST=relay:after-publish-before-mark MOMENT_LIST=backlog REPEATS=1 RESULTS_NAME=c8-trial ./run.sh   # (b) one crash trial, about 2 min (never quote it)
PARTS=multi MODE_LIST=multi MULTI_REPEATS=1 RESULTS_NAME=c8-trial ./run.sh                                     # (b) one two-relay trial, about 2 min (never quote it)
./run.sh                                                                                                       # (c) the full experiment, about 42 min
PARTS=multi BATCH_SIZE=10 RESULTS_NAME=c8-multi-batch10 ./run.sh                                               # (e) smaller batches in part 2
```

(d) The stream by hand through the shared runner, with an admin-api (`ADMIN_API_KEY=c8-admin-key-0123456789`, `CONFIG_TOPIC=<a topic I created>`) on :8020, a relay with `RELAY_TOPICS=<that topic>`, and tenants `c8manual-t01` to `c8manual-t10` inserted into `tenants`:

```bash
cd loadtests/k6
RESULTS_NAME=c8-manual LABEL=c8-manual-1 SCRIPT=stage-3/C8/script.js RATE=50 DURATION=60s TENANTS=10 TENANT_PREFIX=c8manual \
  ADMIN_KEY=c8-admin-key-0123456789 BASE_URL=http://localhost:8020 ROUTE=/healthz K6_CPUS=4,10 ./runner.sh
```

One config change by hand, and what the relay holds for it:

```bash
curl -s -X PUT localhost:8020/v1/admin/tenants/c8manual-t01/config -H 'authorization: Bearer c8-admin-key-0123456789' \
  -H 'content-type: application/json' -d '{"config":{"rate_limit_per_s":5}}'
docker exec ep-postgres psql -U eventpulse -d eventpulse -c "SELECT id, attempts, created_at, published_at FROM outbox WHERE aggregate_id='c8manual-t01' ORDER BY id DESC LIMIT 5"
```

To watch during a run, in another terminal:

```bash
watch -n1 'curl -s localhost:8022/debug/stats | jq -c ".backlog, .relay.published"'      # backlog (watcher or relay B)
watch -n1 'cat infra/compose/textfile/ep_c8.prom | grep -v "^#"'                         # the checker's counts
```

Results: `results/<RESULTS_NAME>/` inside this folder: `crash.tsv`, `multi.tsv`, `summary-crash.tsv`, `summary-multi.tsv`, `runs.tsv` (testid, phase, start and end epoch, status), `env.txt`, `captures/`, and the k6 lap JSONs under `<timestamp>/`.

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc, no toxiproxy.
- Processes: per trial one admin-api, two relay processes (relay A or the watcher / relay B) and one order checker (a console consumer inside a broker container piped into `order-check.py`), all stopped at the end of the trial and in the EXIT trap. **In a crash trial relay A is killed on purpose** by its own fault injector (SIGKILL of that process only). The console consumer inside the container is stopped with `kill` on the pid it wrote to `/tmp/c8-<testid>.pid` in that container. On exit it also stops the k6 process tree it started.
- Postgres: per trial 10 tenants (`c8<invocation><part><repeat><trial>-t01..t10`), their `tenant_config` rows and about 3,000 `outbox` rows. All of them are deleted at the end of the trial (and in the EXIT trap, so an aborted trial leaves no unpublished row for a topic that no longer exists).
- Kafka topics: creates `c8-c-r<n>-p<k>` and `c8-m-r<n>-p<k>` (deletes each first if it exists) and deletes it after the trial. The checker's consumer groups `c8-check-<testid>` stay registered (empty).
- node_exporter textfile: writes `infra/compose/textfile/ep_c8.prom` during a trial and removes it after.
- Container cpusets: `docker update --cpuset-cpus` on the brokers, Postgres and the monitoring containers; put back in the EXIT trap. `KEEP_PINNING=1` leaves them pinned.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-3/C8 - Outbox failure modes.json`](../../../../infra/observability/dashboards/stage-3/C8%20-%20Outbox%20failure%20modes.json) (spec: `dashboard.spec.json` in this folder, built with the skill's `gen_dashboard.py`). Import: Grafana, Dashboards, New, Import, upload the JSON, pick the Prometheus datasource.

Zoom to one trial with the epochs in `runs.tsv`. For a crash trial read row 1 (duplicates, the oldest unpublished age climbing while relay A is dead, the catch-up), then row 2 (the batch size at the crash and republished vs real duplicates). For a two-relay trial read 1.2 (violations), then 2.3 to 2.6 (claims lost, who published, how far back). Row 3 says whether anything was busy enough to change the timing, row 4 whether the trial is valid (no dropped iterations, every PUT 200, no relay cycle failure, the checker caught up). The numbers at the kill (published rows, Kafka records, claimed rows) and the Postgres delays are only in `crash.tsv` / `multi.tsv`.
