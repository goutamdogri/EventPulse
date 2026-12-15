# C11 Registry unavailable

Why this experiment and what I expect: see notebook/stage-3/experiments/C11/Explanation.md

## 1. Run the server

`run.sh` starts all five Node processes itself, fresh in every trial. What I start by hand is the stack and the builds:

- Docker stack up (`docker compose -f infra/compose/docker-compose.yml -f infra/compose/docker-compose.kafka.yml up -d`): the schema registry `ep-schema-registry` on :8081, toxiproxy `ep-toxiproxy` (control API :8474), the 3 Kafka brokers (`ep-kafka1..3`), Postgres (`ep-postgres`), Prometheus, Grafana and node_exporter (with the textfile collector reading `infra/compose/textfile/`). Redis is not used.
- `make toxiproxy` once after toxiproxy starts: it creates the proxy `registry` (localhost:18081 -> host.docker.internal:8081). The preflight checks that it exists, points there, is enabled and has no toxics.
- Migrations applied (`dlq_meta` must exist).
- Nothing listening on :8000, :8001, :8002 (scraped by Prometheus) or :8030, :8031 (not scraped).
- Built: `pnpm --filter @eventpulse/schema build`, `pnpm --filter @eventpulse/ingest-api build`, `pnpm --filter @eventpulse/consumer-sink build`. The preflight refuses a `dist` without the two C11 gauges (`ep_schema_writer_ready`, `ep_schema_writer_ids_cached`).
- `services/ingest-api/.env` and `services/consumer-sink/.env` exist. `run.sh` passes everything else on the command line and unsets the same names from my shell first, because variables already set win over `--env-file`.
- C10's helper `loadtests/k6/stage-3/C10/c10.mjs` is reused (register files under a subject, make a `SCHEMAS_DIR`, delete subjects by prefix). It talks to the registry directly on :8081, never through the proxy.

What `run.sh` starts per trial, each with `node --env-file=.env dist/main.js` under `taskset`, ALL with `SCHEMA_REGISTRY_URL=http://localhost:18081` (the proxy), `SCHEMA_REGISTRY_TIMEOUT_MS=2000`:

| Process | Port | CPUs | Schema | Started | Role |
|---|---|---|---|---|---|
| API A | 8000 | 0,6 | writes events/v2 | before the outage, waits for `/readyz` | the main traffic (warm producer) |
| API N | 8030 | 2,8 | writes events/v1 | before the outage, waits for `/readyz` | sends only from +50 s (a new writer id for sink W) |
| sink W | 8001 | 1 | reads events/v2 | before the outage, waits for its partitions | warm consumer, group `<trial>-w`, DLQ `<topic>-dlq-w` |
| sink C | 8002 | 7 | reads events/v2 | +30 s, inside the outage, no wait | cold consumer, own group `<trial>-c` from the beginning, DLQ `<topic>-dlq-c` |
| API C | 8031 | 2,8 | writes events/v2 | +30 s, inside the outage, no wait | cold producer; run.sh POSTs one event per second to it |

- APIs: `KAFKA_TOPIC=<trial topic>`, one API key `c11key` for the trial's tenant `c11-<run id>`, acks=all, idempotent producer, key = event_id, `IDEM_ENABLED=false`, `SERIALIZATION=avro`, `SCHEMA_SUBJECT=<trial subject>`, `SCHEMAS_DIR=<folder with its own subjects.json>` (the last file is the writer schema), `SCHEMA_INIT_RETRY_MAX_MS=5000`.
- Sinks: `SINK_ROLE=main`, `RETRY_TOPICS_ENABLED=false`, `SINK_DLQ_ENABLED=true`, `SINK_ACCEPT_JSON=false`, dedup on, chunks of up to 500, `PG_POOL_MAX=4`, `SINK_PAUSE_MS=5000`, `LAG_POLL_MS=1000`.
- Pinning (CPU ids): API A 0,6 | API N + API C 2,8 | sink W 1 | sink C 7 | k6 4,10 | the 1 s monitor and the CLI tools 5,11 (the registry and toxiproxy containers already live on 5,11 through compose). The containers are not moved (no `docker update`).

## 2. Run configuration

The variable is the outage kind. Each trial is the same timeline (t = seconds since k6 started):

| t | What happens |
|---|---|
| before 0 | fresh topic `c11-<run id>` (3 partitions, RF 3) and `-dlq-w`, `-dlq-c`; subject `c11-<run>-live-<run id>` with events/v1 and events/v2 at FULL_TRANSITIVE; API A, API N, sink W up |
| 0 | k6: 200 events/s to API A for 110 s |
| 20 | outage on |
| 25 | deploy probe: `tools/schema-check register` of `<subject>-deploy` through the proxy (exit code and seconds) |
| 30 | sink C and API C start; one probe POST per second to API C from now on |
| 50 to 60 | k6: 5 events/s to API N (v1 records: 50 in total) |
| 80 | outage off; then the same deploy probe again |
| 110 | k6 ends; wait until both groups have read everything; audit |

| Outage kind | How | What a client sees |
|---|---|---|
| `down` | toxiproxy `POST /proxies/registry {"enabled":false}`; back with `true` | connection refused at once |
| `hang` | toxiproxy toxic `timeout` (stream upstream, timeout 0) on the proxy; back by deleting the toxic | the connection opens, nothing ever answers: every call waits its 2 s timeout |
| `stop` | `docker stop -t 10 ep-schema-registry`; back with `docker start` and waiting for `GET /subjects` | connection reset through the proxy; recovery includes the registry's own restart |

3 kinds x 3 repeats = 9 trials, order reversed in even repeats. About 27 min (`DRY_RUN=1` prints it).

| Variable | Default | Meaning |
|---|---|---|
| `OUTAGES` | `down hang stop` | outage kinds |
| `REPEATS` | `3` | repeats of every kind |
| `RATE` | `200` | events/s to API A |
| `WARM_S` / `OUTAGE_S` / `AFTER_S` | `20` / `60` / `30` | seconds before, during and after the outage (k6 runs the sum) |
| `DEPLOY_AT_S` | `5` | seconds into the outage for the deploy probe |
| `COLD_AT_S` | `10` | seconds into the outage when sink C and API C start |
| `NEWID_AT_S` / `NEWID_S` / `NEWID_RATE` | `30` / `10` / `5` | when, how long and how fast k6 sends to API N |
| `PARTITIONS` | `3` | partitions of every trial topic |
| `SINK_PAUSE_MS` | `5000` | how long a sink pauses a partition after a failed chunk |
| `REGISTRY_TIMEOUT_MS` | `2000` | `SCHEMA_REGISTRY_TIMEOUT_MS` of every service |
| `INIT_RETRY_MAX_MS` | `5000` | longest wait between the APIs' startup lookups |
| `DRAIN_TIMEOUT_S` | `120` | longest wait until both groups have nothing left to read |
| `REGISTRY_START_TIMEOUT_S` | `180` | `stop`: longest wait for the restarted registry |
| `GAP_S` | `10` | quiet seconds after each trial |
| `KEEP_DATA` | `0` | `1` keeps the trial's `events` and `dlq_meta` rows |
| `REGISTRY_URL` / `PROXY_URL` / `TOXI_URL` | `:8081` / `:18081` / `:8474` | direct registry, proxied registry, toxiproxy API |
| `REGISTRY_CONTAINER` | `ep-schema-registry` | the container `stop` stops |
| `RESULTS_NAME` | `c11-registry-unavailable` | results folder |
| `DRY_RUN` | `0` | `1` prints the plan and runs nothing |

Files written (in `results/<RESULTS_NAME>/`):

- `trials.tsv`: one line per trial. Times: `outage_on_epoch`, `outage_off_epoch`, `registry_back_direct_s` (stop only), `registry_back_proxy_s`. API A: `sent`, `accepted`, `resp_503`, `retried_attempts`, `dropped` (k6), `api_a_registry_calls` (all registry requests of API A's life). Deploy: `deploy_outage_exit`, `deploy_outage_s`, `deploy_after_exit`, `deploy_after_s` (exit 0 ok, 2 registry error). Cold API C: `probes`, `probe_202`, `probe_503`, `probe_other` (000 = no answer, e.g. while it boots), `capi_ready_during_outage` (seconds with `/readyz` 200 inside the outage), `capi_ready_after_s` (seconds after the outage until `/readyz` 200), `capi_failed_lookups`. Per sink (`w_`, `c_`): `inserted`, `dup`, `reg_chunk_fail`, `registry_err`, `registry_ok`, `dlq` (dead letters published), `rebalances`, `decoded_by_writer` (`id:n;...`), `peak_lag`; W also `w_cached_at_outage`, `w_stall_at_s` (seconds into the outage when its lag first went above 2 s of input), C also `c_ready_after_start_s` (its `/readyz` 200); `*_catchup_s` = seconds after the outage until the lag is back under 1 s of input (`RATE` records). Audit: `rows`, `stored_twice`, `rows_from_k6`, `kafka_dlq_w`, `kafka_dlq_c`, `ids_before`, `ids_after` (registry ids of v1 and v2), `drain_s`.
- `summary.tsv`: one line per trial from the shared `analyze.py` (API A latency and response classes, the row audit against `rows_from_k6`, plus `w_peak_lag`, `c_peak_lag`, `w_catchup_s`, `c_catchup_s`, `capi_ready_s`, `dlq`).
- `runs.tsv`: testid, phase (`trial/<kind>` and `outage/<kind>`), start and end epoch, status.
- `env.txt`: git, versions (registry, toxiproxy), settings, pinning, the full env of the services.
- `captures/<testid>.timeline.tsv`: the 1 s monitor. Columns `t outage proxy`, per sink `lag inserted dup reg_fail cached ready`, `a_ready a_writer_ready capi_ready capi_post`.
- `captures/<testid>.*`: `api-a.out`, `api-n.out`, `api-c.out`, `sink-w.out`, `sink-c.out` (logs), `*.metrics.txt` (the final `/metrics` of each process, including API N and API C, which are not scraped), `deploy-outage.out`, `deploy-after.out`, `probes.tsv`, `ids`, `dlq_meta.txt`, `k6.out`, `schemas-<testid>/` (the `SCHEMAS_DIR` folders).

## 3. Instrumentation needed

- prom-client defaults used: `nodejs_eventloop_lag_p99_seconds`, `process_start_time_seconds`.
- Custom server metrics used. consumer-sink (job `eventpulse-consumer-sink`, :8001 and :8002): `ep_consumer_lag`, `ep_sink_rows_inserted_total`, `ep_sink_duplicates_total`, `ep_dlq_published_total{error_class}`, `ep_consumer_chunk_failures_total{reason}` (`registry_unavailable`), `ep_consumer_paused`, `ep_consumer_errors_total{class}`, `ep_consumer_rebalances_total`, `ep_schema_records_decoded_total{writer_id}` (C10). Both services: `ep_schema_registry_requests_total{op,result}`, `ep_schema_registry_latency_seconds_bucket{op}`.
  - ADDED BY C11: `ep_schema_writer_ids_cached` (consumer-sink, gauge: size of the serde's writer-schema cache; 0 = cold). In `services/consumer-sink/src/observability/sink-stats.ts` (`setWriterIdsCachedSource()`, wired in `src/consumer/pipeline.ts` to `serde.knownIds().length`). Unit test in `src/observability/metrics.spec.ts`; listed in `services/consumer-sink/README.md`.
  - ADDED BY C11: `ep_schema_writer_ready` (ingest-api, gauge: 1 once the writer schema id is known, always 1 for `SERIALIZATION=json`). In `services/ingest-api/src/schema/schema.service.ts`. Unit test in `src/schema/schema.service.spec.ts`.
- Textfile metrics written by `run.sh` (node_exporter, job `node`, file `infra/compose/textfile/ep_c11.prom`, removed after each trial): `ep_c11_registry_outage{outage}` (1 during the outage) and `ep_c11_registry_reachable` (1 when `GET /subjects` answers through the proxy).
- k6 metrics used (exist in Prometheus only after a k6 run): `k6_dropped_iterations_total`, `k6_resp_202_total`, `k6_resp_503_total`, `k6_resp_other_total` (label `target`), ADDED BY C11 in `script.js`: `k6_c11_sent_total{target}`, `k6_c11_attempts_total{target,kind}`.
- node_exporter metrics used: `node_cpu_seconds_total`.
- Used and not changed: the registry client `packages/schema/src/registry.ts` (2 s timeout, network error / timeout / 5xx = `RegistryUnavailableError`), `EventSerde.init()` / `prefetch()`, the API's startup retry in `services/ingest-api/src/schema/schema.service.ts`, the sink's pause in `services/consumer-sink/src/consumer/batch-handler.ts` (`RegistryUnavailableChunkError`), `tools/schema-check register`.

## 4. Grafana panels

`[w]` = `$__rate_interval`. Job filters are left out. Sink W = instance `:8001`, sink C = `:8002`.

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | Events accepted vs refused, by target | `sum by (target)(rate(k6_resp_202_total[w]))`, same for `_503_`, `_other_` | the warm producers during the outage |
| 1.2 | Consumer lag, W vs C | `sum by (instance)(ep_consumer_lag)` | the cost of the outage per consumer |
| 1.3 | Rows inserted and duplicates, by sink | `sum by (instance)(rate(ep_sink_rows_inserted_total[w]))`, `... ep_sink_duplicates_total ...` | when each sink really stores |
| 1.4 | Dead letters, by sink and class | `sum by (instance, error_class)(increase(ep_dlq_published_total[w]))` | must stay 0 |
| 2.1 | Outage window and reachability | `max by (outage)(ep_c11_registry_outage)`, `max(ep_c11_registry_reachable)` | when the registry was away (read every other panel against it) |
| 2.2 | Registry requests | `sum by (job, instance, op, result)(rate(ep_schema_registry_requests_total[w]))` | who asks the registry, and how often while it is away |
| 2.3 | Chunks paused (registry) | `sum by (instance)(rate(ep_consumer_chunk_failures_total{reason="registry_unavailable"}[w]))` | which sink is blocked |
| 2.4 | Writer schemas cached | `max by (instance)(ep_schema_writer_ids_cached)` | warm vs cold |
| 2.5 | Records decoded by writer id | `sum by (instance, writer_id)(rate(ep_schema_records_decoded_total[w]))` | the v1 records and when they are decoded |
| 2.6 | API A writer ready (stat) | `min(ep_schema_writer_ready)` | the warm API stays ready |
| 2.7 | Paused partitions | `max by (instance)(ep_consumer_paused)` | partitions waiting |
| 2.8 | Registry latency p99 | `histogram_quantile(0.99, sum by (le, instance, op)(rate(ep_schema_registry_latency_seconds_bucket[w])))` | fast failure (down, stop) vs 2 s timeouts (hang) |
| 2.9 | Errors by class | `sum by (instance, class)(rate(ep_consumer_errors_total[w]))` | nothing judged a bad record |
| 3.1 | CPU busy per pinned group | `1 - avg(rate(node_cpu_seconds_total{mode="idle",cpu=~"$cpu_<group>"}[w]))` | api, api_extra, sink_w, sink_c, tools |
| 3.2 | Event-loop lag p99 | `max by (job, instance)(nodejs_eventloop_lag_p99_seconds)` | API A and the sinks |
| 4.1 | k6 dropped iterations | `sum by (testid)(increase(k6_dropped_iterations_total[w]))` | must be 0 |
| 4.2 | Sent and retried, by target | `sum by (target)(rate(k6_c11_sent_total[w]))`, `sum by (target, kind)(rate(k6_c11_attempts_total[w]))` | 200/s + 5/s, retries 0 |
| 4.3 | Rebalances and uptime | `sum by (instance)(increase(ep_consumer_rebalances_total[w]))`, `time() - max by (instance)(process_start_time_seconds)` | no crash, no rejoin while blocked |
| 4.4 | k6 CPU | node CPU on `$cpu_k6` | under 70 % |

Verify in Grafana Explore after a run:

```promql
max by (instance) (ep_schema_writer_ids_cached)
max by (outage) (ep_c11_registry_outage)
```

## 5. Run it

```bash
cd loadtests/k6/stage-3/C11
DRY_RUN=1 ./run.sh                                                    # (a) print the plan, run nothing
OUTAGES=down REPEATS=1 RESULTS_NAME=c11-trial ./run.sh                # (b) one trial, about 3 min (never quote it)
./run.sh                                                              # (c) the full experiment, about 27 min
OUTAGES=stop REPEATS=3 ./run.sh                                       # only one kind (same results folder)
```

(d) The load by hand through the shared runner, with API A on :8000 and API N on :8030 started as in section 1 (the outage is then mine to start, e.g. `curl -X POST localhost:8474/proxies/registry -d '{"enabled":false}'`, and to end with `{"enabled":true}`):

```bash
cd loadtests/k6
RESULTS_NAME=c11-manual LABEL=c11-manual-1 SCRIPT=stage-3/C11/script.js RUN_ID=c1100aaa RATE=200 DURATION=110s OUTAGE=manual \
  API_KEY=c11key NEWID_URL=http://localhost:8030 NEWID_RATE=5 NEWID_START_S=50 NEWID_S=10 BASE_URL=http://localhost:8000 ROUTE=/healthz K6_CPUS=4,10 ./runner.sh
```

To put the registry back by hand if anything is left over (the EXIT trap does the same):

```bash
docker start ep-schema-registry
curl -s -X POST localhost:8474/proxies/registry -H 'Content-Type: application/json' -d '{"enabled":true}'
curl -s -X DELETE localhost:8474/proxies/registry/toxics/c11_hang
curl -s localhost:8474/proxies/registry | jq '{enabled, toxics}'                             # enabled true, toxics []
```

To watch during a trial, in another terminal:

```bash
tail -f results/c11-registry-unavailable/captures/c11-*-r*.timeline.tsv | cut -f1-4,8,10,14,15,18,19      # t outage proxy w_lag w_cached c_lag c_cached c_ready capi_ready capi_post
watch -n1 'for p in 8001 8002; do curl -s localhost:$p/metrics | grep -E "^ep_(consumer_lag|schema_writer_ids_cached|consumer_chunk_failures_total\{reason=\"registry)"; done'
```

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc (toxiproxy works in its own container), no `docker update`.
- **Stops and starts the schema registry container** (`docker stop -t 10 ep-schema-registry` / `docker start`) in every `stop` trial. Anything else that uses the registry on :8081 during those seconds fails too. The EXIT trap starts it again if it is stopped.
- **Changes the toxiproxy proxy `registry`**: disables it (`down`) or adds the toxic `c11_hang` (`hang`). The EXIT trap and the start of every trial enable it and delete the toxic. Other proxies (`pg`, `redis`) are not touched.
- Writes `infra/compose/textfile/ep_c11.prom` during each trial (removed after the trial and in the EXIT trap).
- Processes: per trial two warm APIs, one warm sink, and (inside the outage) one cold sink and one cold API; all stopped (SIGTERM, then SIGKILL after 10 s) at the end of the trial and in the EXIT trap, which also stops the k6 process and the monitor.
- Schema registry: subjects `c11-<run>-live-<run id>` (v1, v2) and `...-deploy` (registered by the deploy probe after the outage), hard-deleted after each trial and again, by prefix, in the EXIT trap. The real subjects are never written.
- Postgres: per trial the events of tenant `c11-<run id>` (about 22,000 + 50 + the probes), deleted at the end (`KEEP_DATA=1` keeps them); `dlq_meta` rows of the trial's DLQ topics, if any; `sink_offsets` rows of the trial's groups stay.
- Kafka topics: creates `c11-<run id>`, `-dlq-w`, `-dlq-c` (deletes each first if it exists) and deletes them after the trial. The consumer groups stay registered (empty).
- A temporary folder `$TMPDIR/c11.XXXXXX` for the monitor's flags, removed at exit.

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-3/C11 - Registry unavailable.json`](../../../../infra/observability/dashboards/stage-3/C11%20-%20Registry%20unavailable.json) (spec: `dashboard.spec.json` in this folder, built with the skill's `gen_dashboard.py`). Import: Grafana, Dashboards, New, Import, upload the JSON, pick the Prometheus datasource.

Zoom to one trial with the epochs in `runs.tsv` (the `outage/<kind>` rows mark the outage). Read panel 2.1 first, because everything is timed against it. Row 1 is the verdict: did API A keep accepting (1.1), how much lag did each sink build and how fast did it go away (1.2, 1.3), and is the DLQ still empty (1.4)? Row 2 says why: which process asked the registry and failed (2.2, 2.3, 2.8), warm vs cold (2.4), and the moment the new writer id arrived (2.5). Rows 3 and 4 say whether the trial is valid. The cold API C and the deploy step are not in Grafana: read them in `trials.tsv` (`capi_*`, `probe_*`, `deploy_*`) and in the timeline file.
