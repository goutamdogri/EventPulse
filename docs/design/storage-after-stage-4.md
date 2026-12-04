# Storage after Stage 4: what lives where, and why

*S4-F9. The Postgres events sink (`consumer-sink`, group `sink-postgres`, table `events`) was retired after the Postgres vs ClickHouse comparison ([reports/dashboard-query-report.md](../reports/dashboard-query-report.md), experiment W1). Events live in ClickHouse. Postgres keeps the data that is small, mutable and transactional: metadata, the outbox and the processor's checkpoints.*

## The pipeline

```
client ── POST /v1/events ──> ingest-api ──> Kafka events.raw ──┬──> sink-clickhouse (raw)  ──> ClickHouse events_raw ──> Path A views (agg_1m/1h_mv_target)
                                  │                             │          └─ bad data ──> events.dlq + Postgres dlq_meta
                                  │ Redis (idempotency keys)    └──> processor (Path B) ──> aggregates.out ──> sink-clickhouse (agg) ──> agg_1m / agg_1h / agg_5m_s1m
                                  │                                        │  checkpoints ──> Postgres processor_checkpoint / processor_state
                                  │                                        └─ late ──> events.late ──> sink-clickhouse (late) ──> late_events
admin-api ──> Postgres tenants, tenant_config, outbox ──> outbox-relay ──> config.changed
query-api ──> ClickHouse (row policy per tenant) + Postgres api_keys
```

Until S4-F9, a second branch ran next to the raw sink: `events.raw -> consumer-sink -> Postgres events`, with the retry tiers `events.retry.{1,2,3}`.

## What lives where

| Store | Table / topic | What | Written by | Read by | Why here |
| --- | --- | --- | --- | --- | --- |
| ClickHouse | `events_raw` | every accepted event, raw (ReplacingMergeTree, day partitions) | sink-clickhouse (raw) | query-api, processor backfill, audit, Path A views, correctness tests | wide scans over many rows (W1: 79x faster for the 30-day chart at 300M rows, 4.7x less disk) |
| ClickHouse | `agg_1m_mv_target`, `agg_1h_mv_target` | Path A states (materialized views) | ClickHouse | query-api (`path=a`), agg-compare | computed at insert, no extra service |
| ClickHouse | `agg_1m`, `agg_1h`, `agg_5m_s1m` | Path B aggregates (event time, versioned) | sink-clickhouse (agg) | query-api (default), agg-compare, audit (check M) | replaced by version, read with FINAL |
| ClickHouse | `late_events` | events the processor did not count | sink-clickhouse (late) | operators, backfill | same store as the events they belong to |
| Postgres | `tenants`, `tenant_config` | tenant registry and versioned config | admin-api | admin-api, seed | small, mutable, needs transactions (optimistic concurrency) |
| Postgres | `outbox` | config change events not published yet | admin-api (same transaction as the config) | outbox-relay | the outbox must commit with the change (S3-F4) |
| Postgres | `api_keys` | key hash -> tenant | seed-tenants | ingest-api, query-api (packages/tenant-auth) | point lookups, revocation, a foreign key to tenants |
| Postgres | `dlq_meta`, `dlq_replays` | index of dead letters, replay book | sink-clickhouse, tools/dlq-replay | tools/dlq-replay, audit | updated in place (marked replayed), unique source key |
| Postgres | `processor_checkpoint`, `processor_state` | offsets, watermark and window state per partition | processor | processor, tools/processor-reset | state and offset in ONE fenced transaction (S4-F5, ADR 0012) |
| Postgres | `pgmigrations` | migration history | tools/pg-migrate | tools/pg-migrate | |
| Postgres | `events_stage3_archive` | the Stage 1-3 `events` table, renamed by migration 0011 | nobody | nobody (history) | kept until `make pg-drop-archive`; no data was lost |
| Postgres | `tenant_limits`, `rules`, `webhook_endpoints` | Stage 5 per-tenant limits, alert rules, webhook endpoints (secrets encrypted) | admin-api | ingest-api (config cache), rule engine, notifier | config: small, mutable, committed with its `config.changed` outbox row |
| Postgres | `alerts`, `alert_transitions`, `rule_engine_offsets`, `actions` | Stage 5 alert state, transition history, the engine's input offsets, one row per action | rule engine | admin-api, notifier | a transition, its action, its outbox row and the offsets commit in ONE transaction (G22, ADR 0018) |
| Postgres | `action_log`, `endpoint_breaker_state` | Stage 5 delivery dedup and state per idempotency key; breaker mirror per instance | notifier | notifier, admin-api (endpoint health) | updated in place per attempt, unique key |
| Postgres | `webhook_security_audit` | Stage 5 blocked webhook destinations | admin-api, notifier | operators | low volume, an audit trail next to the endpoints it is about |

`tests/correctness/test/storage-inventory.e2e-spec.ts` lists the Postgres tables of the migrated test database and fails on any table outside this list. `scripts/check-no-pg-events.sh` (in `make guarantees`, so in CI) fails on any SQL that names the `events` table outside the archive migration and the historical experiment code.

The rule for a new table: Postgres when it is small, changes in place or must commit together with another Postgres write; ClickHouse when it is append-mostly and read by scanning.

## Inventory: what read or wrote Postgres `events`, and where it went (S4-F9)

| Reader / writer | What it did | Now |
| --- | --- | --- |
| `services/consumer-sink` | batch writer (`INSERT ... ON CONFLICT DO NOTHING` + `sink_offsets`), retry tiers, DLQ publisher, e2e tests | deleted. Its shared parts were already in packages (`sink-common`: parse, DLQ publisher, `dlq_meta` store; `retry`: the classifier). Its e2e helpers moved to `services/sink-clickhouse/test/process-helpers.ts`, its migration scripts to `tools/pg-migrate`. Tag `temp-stage-3-complete` keeps the code. |
| `tests/correctness` | harness (`StoreProbe`: fingerprint, counts), durability, replay, duplicates, event-time, order-property, schema, retry, dlq-replay, crash matrix | ported: `src/storage.ts` (`StorageReader`, `ClickHouseStorageReader`, read with FINAL) and the suites run `sink-clickhouse`. See "How the Stage 3 claims moved" below. |
| `tools/audit` (`make audit`) | `count(*) from events`, run rows by event id prefix, sink counters by duplicate cause | snapshot reads ClickHouse (`count() FINAL` and as stored); check J reads the committed log range back and looks every record up in `events_raw FINAL` / `dlq_meta`; check M compares Path B with the SQL reference for the run. |
| `tools/dlq-replay` | (no lookup of stored events: the pre-check only decodes) | unchanged; the replay target is still the source topic. Default database from `services/sink-clickhouse/.env`. |
| `scripts/audit.sh` | ran `tools/audit` | unchanged (the tool changed). |
| `scripts/reset.sh` | `TRUNCATE events`, deleted group `sink-postgres` | truncates the ClickHouse tables and the processor checkpoints, deletes the sink and processor groups. |
| `scripts/up.sh`, `down.sh`, Makefile (`SINK`, `consumer-start`, `migrate*`, `test-e2e`) | started / built / tested consumer-sink, ran migrations through it | consumer-sink removed; `make migrate*` runs `tools/pg-migrate`; `sink-clickhouse` is required by `make up`. |
| `services/ingest-api/test/smoke-test.spec.sh` | `select * from events` | reads `events_raw FINAL` in ClickHouse. |
| `packages/fault-injector` | `consumer:*` and `retry:*` crash points | `consumer:*` are aliases of `raw-sink:*` (`LEGACY_POINT_ALIASES`); `retry:*` are rejected with the reason; `dlq:*` are hit by sink-clickhouse's dead-letter path. |
| `infra/compose/prometheus-config.yml` | scrape job `eventpulse-consumer-sink` (:8001-8012) | removed; the Stage 2 / 3 dashboards keep reading the old series until they age out. |
| `loadtests/k6/stage-1`, `stage-2` scripts | used consumer-sink and `events` | kept as historical experiment code with a header note (run them from the tag). |
| `tools/w1-bench`, `loadtests/k6/stage-4/W1` | an `events` table in W1's own database (`pg-bench`, db `w1`) | unchanged: not the pipeline's table. |
| migration `0003 tenant_counters` | B4's hot-row counter, read by nothing since | dropped by 0011. |
| migration `0005 sink_offsets` | the Postgres sink's progress per group / partition | dropped by 0011 (only consumer-sink used it). |

## How the Stage 3 claims moved

Every Stage 3 guarantee still has passing tests, now against ClickHouse ([delivery-guarantees.md](../delivery-guarantees.md), G1 to G10). What changed with the store:

| Claim | Stage 3 (Postgres) | Stage 4 (ClickHouse) |
| --- | --- | --- |
| G2 storage idempotency | a duplicate key is refused at INSERT, the first copy wins, the row never changes | a re-inserted batch is dropped by its token; any other copy is stored and collapsed by FINAL / the merge; the later copy wins; another `type` / `occurred_at` is another row |
| G2 / G9 crash points | `consumer:*` (transaction protocol) | `raw-sink:*` (insert, then commit), `dlq:*` on the CH sink's dead-letter path |
| G6 failure handling | per-row retry tiers (5 s / 60 s / 10 min), then the DLQ; outage pauses | bad data bisected and dead-lettered at once; every other failure holds the partition and retries the same batch until it succeeds |
| G9 duplicate visibility | the sink counted every duplicate by cause (`reprocessed`, `redelivered`, `unknown`, conflicts) | the sink counts token drops; stored copies are visible as stored minus FINAL; the audit accounts for every committed record from the log |
| G5 property test | the Postgres BatchWriter, first-wins reference | the raw-sink BatchWriter: one row per key under FINAL, content is a delivered copy |

## Retiring it on a running pipeline

`make retire-pg-sink` (`scripts/retire-pg-sink.sh`) checks that the comparison report exists, refuses while `sink-postgres` or its retry group `sink-postgres-retry` has lag or an active member, deletes both groups, and applies migration 0011. The retry topics `events.retry.{1,2,3}` stay one more stage (kafka-init still creates them; Stage 5 removes them). `make migrate` / `make up` also apply 0011 (migrations run in order); the script is the path that checks the drain first.
