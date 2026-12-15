# C10 Experiment explanations

Status: PRE-RUN. Written 2026-12-15 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to see, for every common kind of schema change, what the schema registry really accepts under BACKWARD and FULL (and their transitive variants), and whether consumers really break the way the Avro rules say when an old reader meets new data and a new reader meets old data. Stage 3 made `events.raw-value` an Avro subject at `FULL_TRANSITIVE` with a CI check (S3-F7), and my compatibility notes (note 3, section 20) predict a verdict for each change purely from the rules. Once I know which predictions hold, for both the Java registry and the Node consumer, I can write the evolution rules into the policy (`schemas/README.md`, `docs/runbooks/schema-change.md`) from evidence instead of from the table.

## Hypothesis

From the PRD: the registry rejects incompatible changes; a compatible change lets old and new consumers coexist; a renamed field without an alias breaks consumers.

What I think happens in EventPulse, from the code and the notes:

- The registry is the authority. Under each level it accepts exactly the changes the Avro resolution rules allow in that level's direction(s), and a refused registration is an HTTP 409 with no id, so nothing incompatible can be written through the normal path. The CI tool (`tools/schema-check`) only asks the registry, so its exit code gives the same verdict.
- A FULL-compatible change (v1 to v2 of the real schema: an optional field with a default) lets a v1 reader and a v2 reader read the same topic at the same time with no error: the old one skips the new field, the new one fills it from the default.
- A rename without an alias breaks both directions for a required field. But the "breaks" happens in two different places: the registry rejects it (so the bytes never exist, unless someone bypasses with `NONE`), and a consumer whose READER schema has the rename fails on every record, because readers are never registered and nothing checks them.
- The Node consumer (avsc) decides at resolver build time, per writer version: when a change breaks a reader, ALL records of that writer fail, not only the records that use the new enum symbol or union branch. This is different from the "fails on new symbol" column of my notes, which describes the Java behaviour.
- A rename of an OPTIONAL field passes every level, and both readers silently get null instead of the value.

## Predictions (written before the run)

Counts per repeat: 14 changes x 5 levels = 70 registry verdicts; 14 changes x 2 levels = 28 CI tool runs plus 1 fixtures run; 14 changes x 2 decode cells = 28 cells; 3 live trials of 200 events/s x 30 s = 6,000 events each.

**Registry part** (A = accepted, R = rejected; levels B = BACKWARD, BT = BACKWARD_TRANSITIVE, F = FORWARD, FULL, FT = FULL_TRANSITIVE). The reasoning for each column: B asks "can the candidate read base data", F asks "can base read candidate data", FULL needs both.

| Change | B | BT | F | FULL | FT | Why |
|---|---|---|---|---|---|---|
| add optional field (default null) | A | A | A | A | A | old reader skips it; new reader uses the default |
| add field without default | R | R | A | R | R | new reader has no value and no default for old data |
| remove optional field | A | A | A | A | A | new reader skips it; old reader uses its default |
| remove required field (`payload_json`) | A | A | R | R | R | old reader needs it and has no default |
| rename required field, no alias | R | R | R | R | R | = remove + add without defaults, both directions |
| rename with alias | A | A | R | R | R | the alias helps the new reader only |
| int to long | A | A | R | R | R | promotion one way only |
| long to int (`received_at`) | R | R | A | R | R | the logical type does not change the rule |
| string to int | R | R | R | R | R | no conversion either way |
| add enum symbol (no enum default) | A | A | R | R | R | old reader does not know the symbol |
| add union branch | A | A | R | R | R | old reader's union cannot hold `long` |
| required to optional | A | A | R | R | R | old non-union reader cannot read the union |
| rename OPTIONAL field, no alias | A | A | A | A | A | both sides have defaults: silent loss, no error |
| default removed after it was added (8.1) | A | R | A | A | R | only the transitive levels compare with base |

1. All 70 verdicts match this table in all 3 repeats (the registry is deterministic). If one differs, it is the alias row or the logical-type row, where the Java checker could treat aliases or `timestamp-millis` differently from my reading of the rules.
2. Every rejected verdict has at least one message naming the field (for example `region` or `type`), and the real registration of every rejected candidate answers HTTP 409 with error code 409 and gets no id. Every accepted one answers 200 with an id.
3. **CI part:** the CI tool's exit code agrees with the registry part for the same change and level in every case: exit 1 exactly where the table has R (under FT: 11 of 14 changes; under B: 4 of 14) and exit 0 elsewhere, never exit 2. The `fixtures` run on the repo's own `schemas/` passes (exit 0).

**Decode part (bypass under NONE).** All 14 candidates register under NONE (14 of 14 with an id). Predicted result per cell (ok = every record decodes, fail = none decodes):

| Change | old reader, new data | new reader, old data | Dropped / defaulted fields |
|---|---|---|---|
| add optional field | ok | ok | old reader drops `region`; new reader defaults `region` |
| add field without default | ok | fail | |
| remove optional field | ok | ok | old reader defaults `source` |
| remove required field | fail | ok | |
| rename required, no alias | fail | fail | |
| rename with alias | fail | ok | |
| int to long | fail | ok | |
| long to int | ok | fail | |
| string to int | fail | fail | |
| add enum symbol | fail | ok | |
| add union branch | fail | ok | |
| required to optional | fail | ok | |
| rename OPTIONAL, no alias | ok | ok | each reader drops the other's name and defaults its own: `sdk-js` becomes null |
| default removed after added | ok | fail | |

4. Every "fail" fails at the resolver, never per record. So the enum and union rows fail for ALL records of the candidate (for example 0 of 200 ok for `add-enum-symbol`, although 100 of them hold the old symbol WEB), and `required-to-optional` fails for the records with a value too, not only for the null ones. This is the avsc behaviour from `createResolver` (every incompatibility throws there, before any record is read).
5. The error texts are avsc's: `no matching field for default-less com.eventpulse.Event.<field>` for missing fields, `cannot read "<writer type>" as "<reader type>"` for type changes, enums and unions.
6. After the bypass, the next harmless version (the candidate + one optional field) under FULL_TRANSITIVE is accepted exactly for the changes that are accepted under FT in the table above (3 of 14) and rejected for the other 11: the bad version stays in the history and every later version is compared with both it and base.

**Live part (real ingest-api and two consumer-sinks, 6,000 events per trial).**

7. new-data (API writes v2, sink a reads v1, sink b reads v2): both sinks decode 6,000 records, all with the v2 id; 0 deserialization failures; 0 dead letters; per sink inserted + duplicates = 6,000 (the two together insert 6,000 rows and absorb 6,000 duplicates); Postgres holds 6,000 rows, none twice.
8. old-data (API writes v1, sinks v1 and v2): the same numbers, every record with the v1 id. The v2 reader fills `source` with null; the sink does not store `source`, so the rows are identical to new-data.
9. rename-reader (API writes v2, sink a v2, sink b v2 with `type` renamed `event_type` and no alias): sink a decodes and stores all 6,000. Sink b decodes 0, counts 6,000 `incompatible_schema` failures and 6,000 `PERMANENT_SCHEMA` errors, publishes 6,000 dead letters (`kafka_dlq_b` = 6,000, `dlq_meta` rows 6,000), and its `dlq_meta.error_message` names `event_type` (`writer schema <id> cannot be read with the reader schema: no matching field for default-less com.eventpulse.Event.event_type`). It inserts nothing and counts no duplicates. Postgres still holds 6,000 rows (from sink a). The sink does not stop and builds no lag: dead-lettering is about as fast as storing at 200/s.
10. Registry calls in every trial: the API 1 `lookup`, each sink 1 `get_by_id` (sink b too: the answer "incompatible" is cached per id like a good one). After that 0 registry calls while 6,000 records flow.
11. What I expect NOT to change: `stored_twice = 0`, `dropped = 0`, no event the client gave up on, `ep_schema_ids_in_use` = 1 on every sink that decoded something, no process restart.

## Setup (planned)

| Item | Value |
| --- | --- |
| Server | live part only: ingest-api (`node --env-file=.env dist/main.js`, cpus 0,6, `SERIALIZATION=avro`, own `SCHEMAS_DIR` and trial subject) and two consumer-sinks (cpu 1 on :8001 and cpu 7 on :8002, `SINK_ROLE=main`, retry tiers off, DLQ on, each with its own group, DLQ topic and reader schema), all started by `run.sh` for every trial |
| Schema registry | the dev registry on :8081 (Confluent cp-schema-registry, version recorded in `env.txt`); throw-away subjects only, real subjects untouched |
| Sysctls | none changed |
| Route / generator | `POST /v1/events`, k6 `constant-arrival-rate` 200/s for 30 s through `loadtests/k6/runner.sh`, cpus 4,10; `c10.mjs` and the CI tool on 5,11 |
| Matrix | 3 repeats x (registry: 14 changes x 5 levels; ci: 14 changes x 2 levels + fixtures; decode: 14 changes x 2 cells; live: new-data, old-data, rename-reader), live order reversed in even repeats; about 17 min |
| Dashboard | [C10 - Schema compatibility](../../../../infra/observability/dashboards/stage-3/C10%20-%20Schema%20compatibility.json) (live part only) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. Each change is ONE edit of `schemas/base.avsc` (the real v2 plus an enum field), kept in `loadtests/k6/stage-3/C10/schemas/` with its predictions in `changes.json`, written before the run. The registry part gives every (change, level) its own throw-away subject with the level set explicitly (never the inherited global level), registers base (and the history), tests the candidate and then registers it, so I get both the verdict with its reasons and the real HTTP answer.
2. The ci part runs the real `tools/schema-check` on the same candidates under FULL_TRANSITIVE and BACKWARD, so the CI output is the tool's, not my harness's.
3. The decode part creates the incompatible bytes through a bypass (NONE), then decodes them with the Node library the services use, through the same calls as `EventSerde` (writer schema by id from the registry, `createResolver`, `fromBuffer`). It never goes through Kafka: the bytes on Kafka are the same bytes.
4. The live part checks the two claims that matter in production with the real services: old and new readers side by side on one topic (new-data, old-data), and a reader with an unchecked rename (rename-reader). Each trial has its own topic, DLQ topics, groups, tenant and subject, and fresh processes, so the sinks' counters are the trial's counts.
5. Numbers I will quote: for the registry, ci and decode parts, the verdict and whether it was the same in all 3 repeats; for the live part, the median and range over the 3 repeats of each variant.
6. A live trial is discarded if: k6 dropped iterations > 0; any event the client gave up on; a process restarted during the trial; the status in `live.tsv` is not `ok` (`K6_FAILED`, `DRAIN_TIMEOUT`); k6 CPU above 70 %. A registry/ci/decode repeat is discarded if the CI tool exits 2 or the part's status in `runs.tsv` is `FAILED` (registry unreachable); a verdict that changes between repeats is a finding, not a reason to discard.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
