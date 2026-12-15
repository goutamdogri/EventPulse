# C10 Schema compatibility

Why this experiment and what I expect: see notebook/stage-3/experiments/C10/Explanation.md

## 1. Run the server

`run.sh` starts the processes it needs itself (only in the live part, once per trial). The only things I start by hand are the stack and the builds:

- Docker stack up (`docker compose -f infra/compose/docker-compose.yml -f infra/compose/docker-compose.kafka.yml up -d`): the schema registry on :8081 (all four parts need it), and for the live part the 3 Kafka brokers (`ep-kafka1..3`), Postgres (`ep-postgres`), Prometheus, Grafana and node_exporter. Redis and toxiproxy are not used.
- Migrations applied (`dlq_meta` must exist; the preflight checks it).
- Nothing listening on :8000 (ingest-api), :8001 and :8002 (the two consumer-sinks). All three ports are already scraped by Prometheus.
- Built: `pnpm --filter @eventpulse/schema build` (`c10.mjs` and the CI tool use `packages/schema/dist`), `pnpm --filter @eventpulse/ingest-api build` and `pnpm --filter @eventpulse/consumer-sink build`. The preflight refuses a sink `dist` without `ep_schema_records_decoded_total` (the C10 counter).
- `services/ingest-api/.env` and `services/consumer-sink/.env` exist (`DATABASE_URL` for the sink). `run.sh` passes everything else on the command line and unsets the same names from my shell first, because variables already set win over `--env-file`.
- What `run.sh` starts per live trial, each with `node --env-file=.env dist/main.js` under `taskset`:
  - ingest-api (cpus 0,6): `KAFKA_TOPIC=<trial topic>`, one API key `c10key` for the trial's tenant `c10-<run id>`, acks=all, idempotent producer, key = event_id, `IDEM_ENABLED=false`, `SERIALIZATION=avro`, `SCHEMA_SUBJECT=<trial subject>`, `SCHEMAS_DIR=<a folder with its own subjects.json>`. The last file in that subjects.json is the schema the API writes with; `/readyz` stays 503 until the registry gives its id.
  - consumer-sink a (cpu 1, :8001) and consumer-sink b (cpu 7, :8002) on the SAME topic, each in its own group (`c10-<run id>-a` / `-b`) and with its own DLQ topic (`<topic>-dlq-a` / `-b`) and its own `SCHEMAS_DIR` (the last file = its reader schema). `SINK_ROLE=main`, `RETRY_TOPICS_ENABLED=false`, `SINK_DLQ_ENABLED=true`, `SINK_ACCEPT_JSON=false`, dedup on, chunks of up to 500, `PG_POOL_MAX=4`.
- Pinning (CPU ids): ingest-api 0,6 | sink a 1 | sink b 7 | k6 4,10 | `c10.mjs` and the CI tool 5,11. The containers are not moved (no `docker update`).

## 2. Run configuration

Four parts, run in this order in every repeat. Everything uses the registry at `REGISTRY_URL` (default `http://localhost:8081`) and never touches the real subjects `events.raw-value` and `config.changed-value`: each part makes its own subjects starting with `c10-<3 hex of this run>-` and hard-deletes them.

**The changes** (`schemas/changes.json`). Every candidate is `schemas/base.avsc` with ONE change. `base.avsc` is the real `schemas/events/v2.avsc` plus an enum field `channel` {WEB, MOBILE} without a default, so the enum row has something to change.

| Change id | Candidate (vs base) | Sample records the candidate writes |
|---|---|---|
| `add-optional-field` | + `region: ["null","string"]`, default null | region "eu" |
| `add-field-no-default` | + `region: string`, no default | region "eu" |
| `remove-optional-field` | - `source` (had default null) | |
| `remove-required-field` | - `payload_json` | |
| `rename-no-alias` | `type` renamed `event_type` | event_type "c10.event" |
| `rename-with-alias` | the same, with `aliases: ["type"]` | event_type "c10.event" |
| `int-to-long` | `schema_version` int to long | 3 |
| `long-to-int` | `received_at` long (timestamp-millis) to int | 12345 |
| `string-to-int` | `tenant_id` string to int | 7 |
| `add-enum-symbol` | `channel` + symbol API | one record WEB, one API |
| `add-union-branch` | `source` ["null","string"] to ["null","string","long"] | one "sdk-js", one 42 |
| `required-to-optional` | `type` string to ["null","string"], default null | one "c10.event", one null |
| `rename-optional-no-alias` | `source` renamed `origin` (both optional with default null) | origin "sdk-js" |
| `transitive` | history base, then `transitive-v2.avsc` (+ `region: string` default ""), candidate + `region: string` without default | region "eu" |

| Part | What it does | Output |
|---|---|---|
| registry | `c10.mjs registry`: per change and level a throw-away subject gets the level, base (and the history), then the candidate is tested (`POST /compatibility/subjects/<s>/versions/latest?verbose=true`) and registered (`POST /subjects/<s>/versions`) | `registry.tsv`, `captures/registry/r<R>/<change>.<level>.json` (the full answers) |
| ci | the real CI tool `node tools/schema-check/src/cli.ts check --candidate <file>` with a `SCHEMAS_DIR` made for each change (`captures/ci-dirs/<change>.<level>/`), per level in `CI_LEVELS`; then `cli.ts fixtures` on the repo's own `schemas/` | `ci.tsv`, `captures/ci/r<R>/<change>.<level>.out`, `repo-fixtures.out` |
| decode | `c10.mjs decode`: per change a subject at `NONE` takes base, the history and the candidate (the bypass). Then the old reader (base) decodes `COPIES` copies of each candidate sample record, and the new reader (candidate) decodes `COPIES` base records, with the writer schema fetched from the registry by id, `createResolver`, `fromBuffer` (the calls `EventSerde` makes). Then the subject goes back to `FULL_TRANSITIVE` and the candidate + one optional field is tested on top. No Kafka in this part | `decode.tsv`, `captures/decode/r<R>/<change>.json` |
| live | the real pipeline, 3 variants (table below), each `RATE` events/s for `SEND_S` s, a fresh trial subject with the real `events/v1.avsc` and `events/v2.avsc` at `FULL_TRANSITIVE` | `live.tsv`, `summary.tsv`, `captures/<testid>.*` |

| Live variant | API writes | sink a reads | sink b reads |
|---|---|---|---|
| `new-data` | events/v2 | events/v1 | events/v2 |
| `old-data` | events/v1 | events/v1 | events/v2 |
| `rename-reader` | events/v2 | events/v2 | `schemas/live/v2-rename-type.avsc` (v2 with `type` renamed `event_type`, no alias, never registered) |

3 repeats; the live variant order is reversed in even repeats. About 17 min (`DRY_RUN=1` prints it).

| Variable | Default | Meaning |
|---|---|---|
| `PARTS` | `registry ci decode live` | which parts run |
| `LIVE_VARIANTS` | `new-data old-data rename-reader` | variants of the live part |
| `REPEATS` | `3` | repeats of everything |
| `LEVELS` | `BACKWARD BACKWARD_TRANSITIVE FORWARD FULL FULL_TRANSITIVE` | levels of the registry part |
| `CI_LEVELS` | `FULL_TRANSITIVE BACKWARD` | levels of the ci part (the project's level and the registry default) |
| `COPIES` | `100` | decode part: copies of each sample record |
| `RATE` | `200` | live part: events/s |
| `SEND_S` | `30` | live part: seconds of sending (`RATE x SEND_S` = 6,000 events) |
| `PARTITIONS` | `3` | partitions of every live topic |
| `DRAIN_TIMEOUT_S` | `120` | longest wait until both sink groups have nothing left to read |
| `GAP_S` | `10` | quiet seconds after each live trial |
| `KEEP_DATA` | `0` | `1` keeps the trial's `events` and `dlq_meta` rows |
| `REGISTRY_URL` | `http://localhost:8081` | the schema registry |
| `RESULTS_NAME` | `c10-schema-compat` | results folder |
| `DRY_RUN` | `0` | `1` prints the plan and runs nothing |

Files written:

- `registry.tsv`: repeat, change, level, `predicted` (true = accepted, from `changes.json`), `test_compatible` (the registry's verdict), `match`, `register_http` (200 or 409), `register_error_code`, `register_id`, `history_ok`, `n_messages`, `first_message` (the first reason the registry gave).
- `ci.tsv`: repeat, change, level, predicted, `exit` of the CI tool (0 ok, 1 incompatible, 2 registry/infrastructure error), verdict, match; one `repo-fixtures` row per repeat.
- `decode.tsv`: repeat, change, `cell` (`old_on_new` = base reader on candidate data, `new_on_old` = candidate reader on base data), reader, `writer_id`, records, ok, failed, `stage` (`resolver` = the reader refused the whole writer version, `record` = only some records failed), predicted, match, `dropped` (writer fields no reader field receives), `defaulted` (reader fields filled from their default), `bypass_registered`, `next_ok_after_bypass`, `error` (the first exception text).
- `live.tsv`: one line per live trial: status, `n_events`, k6 `sent`, `accepted`, `dropped`; the schema files of the API and the sinks, `registered_ids` (file=id); `rows` (rows of the trial's tenant in `events`), `stored_twice`, `drain_s`; per sink (`a_*`, `b_*`): `inserted`, `duplicates`, `deser_fail`, `incompatible`, `dlq` (dead letters published), `ids_in_use`, `decoded_by_writer` (`id:n;...`), `fail_by_reason`; `kafka_dlq_a`, `kafka_dlq_b` (records in each DLQ topic); `a_first_error`, `b_first_error` (class / code / message of the first `dlq_meta` row).
- `summary.tsv`: one line per live trial from the shared `analyze.py` (API latency and response classes, the row audit, plus `a_fail`, `b_fail`, `dlq_b`).
- `captures/`: the registry, ci and decode captures above, and per live trial `<testid>.api.out`, `.sink-a.out`, `.sink-b.out`, `.k6.out`, `.ids`, `.dlq_meta.txt`, and the `SCHEMAS_DIR` folders it used (`schemas-<testid>/api`, `sink-a`, `sink-b`).

## 3. Instrumentation needed

- prom-client defaults used: `nodejs_eventloop_lag_p99_seconds`, `process_start_time_seconds` (ingest-api and both consumer-sinks).
- Custom server metrics used (consumer-sink, job `eventpulse-consumer-sink`, instances :8001 and :8002): `ep_schema_deserialize_failures_total{reason}`, `ep_schema_ids_in_use`, `ep_dlq_published_total{error_class}`, `ep_sink_rows_inserted_total`, `ep_sink_duplicates_total`, `ep_consumer_errors_total{class}`, `ep_consumer_lag`; on both the API and the sinks `ep_schema_registry_requests_total{op,result}` and `ep_schema_registry_latency_seconds_bucket{op}`. `run.sh` also reads `ep_consumer_rebalances_total` from `/metrics` (sink ready).
  - ADDED BY C10: `ep_schema_records_decoded_total{writer_id}` (counter: records decoded with this reader, by writer schema id; one series per registered version in use) and `ep_schema_reader_info{reader}` (gauge, value 1: the reader schema file under `SCHEMAS_DIR`). Both in `services/consumer-sink/src/observability/sink-stats.ts` (`noteSchemaId()` counts, `setReaderSchema()` is called once from `src/consumer/pipeline.ts`). Unit test in `src/observability/metrics.spec.ts`; listed in `services/consumer-sink/README.md`.
- k6 metrics used (exist in Prometheus only after a k6 run): `k6_dropped_iterations_total`, `k6_resp_202_total`, `k6_resp_503_total`, `k6_resp_other_total`, ADDED BY C10 in `script.js`: `k6_c10_sent_total`, `k6_c10_attempts_total`.
- node_exporter metrics used: `node_cpu_seconds_total`.
- Used and not changed: `SCHEMAS_DIR` and `SCHEMA_SUBJECT` of both services (`packages/schema/src/files.ts`: `latestSchema()` = the last file of the subject in `subjects.json`), the registry client `packages/schema/src/registry.ts`, the CI tool `tools/schema-check`.
- Not in Prometheus: the registry, ci and decode parts write only files (`c10.mjs` and the CI tool have no `/metrics`); their numbers are in the TSVs.

## 4. Grafana panels

`[w]` = `$__rate_interval`. Job filters are left out (`eventpulse-consumer-sink` on the sink metrics, `node` on CPU). Sink a = instance `:8001`, sink b = `:8002`. Only the live part shows up in Grafana.

| # | Panel | Query | What it shows |
|---|---|---|---|
| 1.1 | Records decoded, by sink and writer schema id | `sum by (instance, writer_id)(rate(ep_schema_records_decoded_total[w]))` | which writer version each reader really read |
| 1.2 | Deserialization failures | `sum by (instance, reason)(rate(ep_schema_deserialize_failures_total[w]))` | consumer errors from the schema |
| 1.3 | Dead letters published | `sum by (instance, error_class)(rate(ep_dlq_published_total[w]))` | where the unreadable records went |
| 1.4 | Inserted vs duplicates; accepted | `sum by (instance)(rate(ep_sink_rows_inserted_total[w]))`, `... ep_sink_duplicates_total ...`, `sum(rate(k6_resp_202_total[w]))` | every accepted event processed by each sink |
| 2.1 | Reader schema of each sink (stat) | `max by (instance, reader)(ep_schema_reader_info)` | which reader file each sink uses |
| 2.2 | Writer ids in use | `max by (instance)(ep_schema_ids_in_use)` | one writer version per trial |
| 2.3 | Registry requests | `sum by (job, op, result)(rate(ep_schema_registry_requests_total[w]))` | lookups / fetches only at startup |
| 2.4 | Errors by class | `sum by (instance, class)(rate(ep_consumer_errors_total[w]))` | PERMANENT_SCHEMA on the broken reader |
| 2.5 | Consumer lag | `sum by (instance)(ep_consumer_lag)` | both sinks keep up |
| 2.6 | Registry latency p99 | `histogram_quantile(0.99, sum by (le, job, op)(rate(ep_schema_registry_latency_seconds_bucket[w])))` | startup cost of a schema fetch |
| 3.1 | CPU busy per pinned group | `1 - avg(rate(node_cpu_seconds_total{mode="idle",cpu=~"$cpu_<group>"}[w]))` | api, sink a, sink b, tools |
| 3.2 | Event-loop lag p99 | `max by (job, instance)(nodejs_eventloop_lag_p99_seconds)` | API and sinks |
| 4.1 | k6 dropped iterations | `sum by (testid)(increase(k6_dropped_iterations_total[w]))` | must be 0 |
| 4.2 | Events the client gave up on (stat) | `sum(increase(k6_resp_503_total[$__range]))`, `sum(increase(k6_resp_other_total[$__range]))` | must be 0 |
| 4.3 | Events sent and retried attempts | `sum by (testid)(rate(k6_c10_sent_total[w]))`, `... k6_c10_attempts_total ...` | 200/s, retries 0 |
| 4.4 | Process uptime and k6 CPU | `time() - max by (job, instance)(process_start_time_seconds)`, node CPU on `$cpu_k6` | no restart inside a trial; k6 under 70 % |

Verify in Grafana Explore after a run:

```promql
sum by (instance, writer_id) (ep_schema_records_decoded_total)
max by (instance, reader) (ep_schema_reader_info)
```

## 5. Run it

```bash
cd loadtests/k6/stage-3/C10
DRY_RUN=1 ./run.sh                                                                       # (a) print the plan, run nothing
PARTS="registry ci decode" REPEATS=1 RESULTS_NAME=c10-trial ./run.sh                      # (b) the parts without services, 1 repeat, about 1 min (never quote it)
PARTS=live LIVE_VARIANTS=rename-reader REPEATS=1 RESULTS_NAME=c10-trial ./run.sh          # (b) one live trial, about 2 min (never quote it)
./run.sh                                                                                 # (c) the full experiment, about 17 min
```

(d) One part by hand, without `run.sh` (the registry must be up; subjects start with the prefix and must be removed after):

```bash
cd loadtests/k6/stage-3/C10
node c10.mjs registry --repeat 1 --out results/c10-manual --levels "BACKWARD FULL" --prefix c10-manual
node c10.mjs decode --repeat 1 --out results/c10-manual --copies 10 --prefix c10-manual
node c10.mjs drop --prefix c10-manual                                                    # hard-delete what is left
```

The CI tool on one candidate by hand (exit 0 compatible, 1 incompatible):

```bash
cd loadtests/k6/stage-3/C10 && node c10.mjs ci-dirs --out /tmp/c10-ci --levels FULL_TRANSITIVE >/dev/null
cd ../../../.. && SCHEMAS_DIR=/tmp/c10-ci/rename-with-alias.FULL_TRANSITIVE node tools/schema-check/src/cli.ts check --candidate changes/rename-with-alias.avsc; echo "exit $?"
```

The live load by hand through the shared runner, with an ingest-api on :8000 and the two sinks started as in section 1:

```bash
cd loadtests/k6
RESULTS_NAME=c10-manual LABEL=c10-manual-1 SCRIPT=stage-3/C10/script.js RUN_ID=c10000aa N_EVENTS=6000 RATE=200 DURATION=35s \
  VARIANT=manual API_KEY=c10key BASE_URL=http://localhost:8000 ROUTE=/healthz K6_CPUS=4,10 ./runner.sh
```

To watch during a live trial, in another terminal:

```bash
watch -n1 'for p in 8001 8002; do curl -s localhost:$p/metrics | grep -E "^ep_schema_(records_decoded|deserialize_failures)_total|^ep_schema_reader_info"; done'
curl -s localhost:8081/subjects | jq -c '[.[] | select(startswith("c10-"))]'           # this run's subjects
```

Results: `results/<RESULTS_NAME>/` inside this folder: `registry.tsv`, `ci.tsv`, `decode.tsv`, `live.tsv`, `summary.tsv`, `runs.tsv` (testid, phase, start and end epoch, status; one row per part per repeat and per live trial), `env.txt` (with the registry version), `captures/`, and the k6 lap JSONs under `<timestamp>/`.

## 6. What this script changes on my machine

- No sudo, no sysctl, no tc, no toxiproxy, no `docker update`. No process is killed on purpose.
- Schema registry: creates subjects `c10-<run>-...` (throw-away subjects of the registry, ci and decode parts, and one `c10-<run>-live-<run id>` per live trial) and hard-deletes them (soft delete, then `?permanent=true`, then its config) after each pair / trial and again, by prefix, in the EXIT trap. The CI tool's own subjects (`schema-check-<random>-...`) are deleted by the tool. The real subjects are never written. A schema id stays used if the same schema text is also registered under another subject (the registry gives the same text the same id).
- Processes (live part): per trial one ingest-api and two consumer-sinks, stopped (SIGTERM, then SIGKILL after 10 s) at the end of the trial and in the EXIT trap, which also stops the k6 process it started.
- Postgres: per live trial the events of tenant `c10-<run id>` (6,000 rows), the `dlq_meta` rows of its two DLQ topics (6,000 in rename-reader), and `sink_offsets` rows of the trial's groups. The `events` and `dlq_meta` rows are deleted at the end of the trial and in the EXIT trap (`KEEP_DATA=1` keeps them); `sink_offsets` rows stay.
- Kafka topics: creates `c10-<run id>`, `c10-<run id>-dlq-a` and `-dlq-b` (deletes each first if it exists) and deletes them after the trial. The consumer groups stay registered (empty).

## 7. Analyze in Grafana

Dashboard: [`infra/observability/dashboards/stage-3/C10 - Schema compatibility.json`](../../../../infra/observability/dashboards/stage-3/C10%20-%20Schema%20compatibility.json) (spec: `dashboard.spec.json` in this folder, built with the skill's `gen_dashboard.py`). Import: Grafana, Dashboards, New, Import, upload the JSON, pick the Prometheus datasource.

Grafana shows only the live part. Zoom to one trial with the epochs in `runs.tsv`. Row 1 first: what each sink decoded (1.1, by writer id), failed (1.2) and dead-lettered (1.3), and whether every accepted event was processed by both (1.4). Row 2 says why: the reader file of each sink (2.1), the writer ids it met (2.2), and that the registry is only asked at startup (2.3). Rows 3 and 4 say whether the trial is valid. The registry, ci and decode parts are read from the TSVs: `registry.tsv` and `ci.tsv` side by side (the same verdicts?), then `decode.tsv` (does the runtime agree with the verdict?).
