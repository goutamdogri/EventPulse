# EventPulse delivery guarantees (Stage 3; Stage 4: storage in ClickHouse, analytics claims G11 to G18; Stage 5: limits, config cache, alerts and webhooks, G19 to G25; Stage 6: the sharded data layer, G26 to G33)

This document says exactly what EventPulse promises about the events it accepts, under which conditions, how each promise is kept, and what it does **not** promise. It claims only what an automated test proves: every claim lists the tests that prove it (`[test: <id>]`, the id in the test's name). `tools/guarantee-check` fails the build when a claim has no test, a test id no longer exists, a referenced test failed or was skipped, the test reports are stale, or the crash matrix is stale, incomplete or shows any loss. See [How this is checked](#how-this-is-checked).

Scope:
- the ingest path (`POST /v1/events` -> `events.raw` -> `sink-clickhouse` -> ClickHouse `events_raw`), the dead-letter path and the DLQ replay tool, and tenant config change events (`admin-api` -> outbox -> `config.changed`): G1 to G10;
- (Stage 4, S4-F10) the analytics: the event-time processor (Path B: `events.raw` -> `processor` -> `aggregates.out` -> `sink-clickhouse` agg -> `agg_1m` / `agg_1h` / `agg_5m_s1m`), its side output, its checkpoints, and the query API: G11 to G18. Path A (materialized views) is a comparison path with no claims of its own ([ADR 0013](adr/0013-path-a-vs-path-b.md));
- (Stage 5) per-tenant rate limits at ingest and their failure policy, the config cache, the rule engine (`aggregates.out` -> `alerts` / `alert_transitions` -> `actions` through the outbox), the notifier (`actions.pending` -> webhooks, retry tiers, `actions.dlq`) and webhook destination safety: G19 to G25. Design: [failure policy](failure-policy.md), [cache design](cache-design.md), [rule engine](rule-engine.md), [notifier](notifier.md), [webhook security](webhook-security.md), [isolation](design/isolation.md).
- (Stage 6) the sharded data layer: read routing to the core replica, time-partitioned tables, tenant data on Postgres shards found through the directory, online tenant migration with fencing, rebalance plans, the Redis rings, and hot-tenant salting of `events.raw`: G26 to G33. Design: [sharding strategy](sharding-strategy.md), [shard directory](shard-directory.md), [Postgres notes](postgres-notes.md), [hash ring](hashring.md), [hot tenants](hot-tenants.md). Every Postgres, Redis and Kafka instance runs on one machine: the measured numbers below show behaviour, not production capacity.

**Stage 4 (S4-F9):** the Postgres events sink (`consumer-sink`, table `events`) was retired after the comparison in [reports/dashboard-query-report.md](reports/dashboard-query-report.md). G1 to G10 are restated for ClickHouse, and every one is proved again by tests against ClickHouse. Three claims changed meaning with the store, and the changes are written into the claims:
- **G2:** a duplicate is no longer refused at insert. It is dropped by the batch's dedup token, or stored as a copy that a correct query (`FINAL`) never sees and a background merge removes. When two copies differ, the later one wins, not the first.
- **G6:** the per-row retry tiers are gone. Bad data is still isolated and dead-lettered, but any other failure now holds its partition until it succeeds.
- **G9:** the sink can count only the copies ClickHouse drops by token. The audit counts the rest from the log.

The Stage 3 table is kept, read-only, as `events_stage3_archive` ([design/storage-after-stage-4.md](design/storage-after-stage-4.md)).

**In one sentence:** EventPulse delivers every acknowledged event **at least once** through Kafka and stores it so that a correct query sees it **exactly once**: one row per `(tenant_id, event_id)` under `FINAL`, because storage is idempotent on that key (dedup token per batch, plus `ReplacingMergeTree`). That is an exactly-once **effect** for queries that read `FINAL` (or after the merge), not exactly-once delivery ([where exactly-once stops](#where-exactly-once-stops)).

Reference: [API contract](api-contract.md) · [crash matrix](generated/crash-matrix.md) · [ADRs and runbooks](README.md) · [storage after Stage 4](design/storage-after-stage-4.md)

## Claims

### G1 Durability
- Claim: after a 202, the event is not lost. It is eventually stored in ClickHouse `events_raw`, even if the API, the sink and one Kafka broker are killed (SIGKILL) around it, and whatever point the API or the sink crashes at.
- Conditions:
  - The defaults: `KAFKA_ACKS=-1` (all), topic replication factor 3 with `min.insync.replicas=2`, at most one broker lost at a time.
  - ClickHouse durable: a single node, no disk loss (replication comes in Stage 5).
  - The sink is restarted and runs until lag 0.
- Mechanism:
  - The API answers 202 only after Kafka acknowledged the record on at least 2 replicas (S2-F1).
  - `sink-clickhouse` commits a batch's Kafka offset only after ClickHouse acknowledged its INSERT (S4-F1), so a crash anywhere re-reads uncommitted records instead of skipping them.
  - A 503 is NOT an acknowledgement: the client retries (same `event_id`).
  - The API's Kafka health check discards a client stuck on a dead broker's connection, so the API serves again within seconds of a broker kill (fixed in S3-F9, found by the test below).
- Proved by: [test: G1.durability] [test: G2.crash-matrix]
- Not guaranteed:
  - an event that got a 503, 500 or no answer (retry it);
  - events whose 202 was given with weaker settings (`KAFKA_ACKS=0/1`, see the API contract table);
  - loss of 2 or more replicas before the data is copied further;
  - loss of the ClickHouse node's disk (one copy until Stage 5);
  - recovery time (the crash matrix measures it, nothing bounds it).

### G2 Storage idempotency
- Claim: any number of deliveries of one `(tenant_id, event_id)` results in exactly one row as a correct query sees it (`FINAL` or an `argMax` form, as the query API reads), and in exactly one row as stored once the background merge has run. Said plainly: storage is NOT unique at insert any more (it was in Stage 3's Postgres); raw duplicates are collapsed **eventually**, on merge.
  - A batch inserted again (a retry, or the same range re-read after a crash) is dropped whole by ClickHouse and stores nothing.
- Conditions:
  - `events_raw` is a `ReplacingMergeTree` with `event_id` in its sorting key (`clickhouse/migrations/0001_events_raw.sql`).
  - Queries read `FINAL`.
  - The dedup token is on (`CH_DEDUP_TOKEN`, default true; false is debug-only, for W8), and the re-inserted batch is among the last 1000 inserts (`non_replicated_deduplication_window`).
- Mechanism: (ADR 0010)
  - Each batch carries an insert dedup token (`topic@id:partition:first-last`). After a crash, a backlog is cut into the same batches again, so the token matches and the block is dropped.
  - Any other copy (other batch boundaries, a resend, a replay) has the same sorting key, so `FINAL` collapses it at read time and the merge removes it.
  - Event ids are scoped by tenant: the tenant is part of the key.
- Proved by: [test: G2.same-chunk-twice] [test: G2.tenant-scope] [test: G2.conflict] [test: G2.crash-matrix] [test: G9.reprocessed]
- Not guaranteed:
  - What a plain query (without `FINAL`) sees before the merge: copies are counted twice until then, and ClickHouse decides when to merge.
  - Which copy wins when two copies of one key differ in content: the LATER inserted one (`inserted_at` is the version). Stage 3's Postgres kept the first.
  - Which `received_at` a resent event keeps. A resend through the API that passes its dedup (`IDEM_ENABLED=false`, Redis down with the open policy, or after `IDEM_TTL_S`) is a new request with a later `received_at`. The stored row keeps the event (`type`, `occurred_at`, payload) and the `received_at` of the copy inserted last. A replay of the SAME record (an offset reset, a DLQ replay) carries the original `received_at` (G3, G5).
  - A reused `event_id` with a different `type` or `occurred_at`: another sorting key, so it is stored as a second row. This is a client bug the API rejects within its window (G8).

### G3 Replay safety
- Claim: replaying any range of `events.raw` any number of times, or replaying dead letters with the DLQ tool, does not change what a correct query sees: the stored set and its content under `FINAL` are byte-for-byte the same.
  - Every replayed record is either dropped by its batch token (counted by the sink) or stored as a copy that the merge removes.
- Conditions: G2's conditions; the records are still in the topic (retention 24 h for `events.raw`, 7 days for `events.dlq`).
- Mechanism:
  - G2's key and token.
  - The DLQ tool re-injects the original bytes and headers, the original `received_at` included.
  - It marks a dead letter only after Kafka acknowledged it, and a re-run after a crash replays only what was not marked.
- Proved by: [test: G3.triple-replay] [test: G3.range-replay] [test: G3.replay-twice] [test: G3.replay-crash] [test: G2.crash-matrix]
- Not guaranteed: replaying data that retention already deleted; replaying with a newer sink whose parsing changed meaning (schema evolution is governed separately, G10).

### G4 Ordering
- Claim: events with the same Kafka key (the tenant, `KAFKA_KEY_MODE=tenant`) are in one partition of `events.raw`, in the order the API acknowledged them. There is no order across keys.
  - Storage does not depend on order: an event stored after newer ones (a retried batch, a replay) is stored exactly the same.
- Conditions:
  - The client sends a key's next event after the previous one's 202 (concurrent requests have no defined order).
  - The idempotent producer is on (the default), so a broker retry cannot reorder a batch.
  - The partition count of `events.raw` is not changed.
- Mechanism: key = tenant, one partition per key, idempotent producer with ordered in-flight requests. Storage is a set keyed by `(tenant_id, type, occurred_at, event_id)`; no write depends on arrival order (G5).
- Proved by: [test: G4.per-key-order] [test: G5.retry-late]
- Not guaranteed:
  - global ordering;
  - ordering of events sent concurrently;
  - order of rows in ClickHouse (they are sorted by the key; query by `occurred_at`);
  - order with `KAFKA_KEY_MODE=event`.

### G5 Late and out-of-order data
- Claim: events are stored correctly whatever their lateness or arrival order (shuffled, minutes to a day late, retried after newer events, replayed from the DLQ months later), keeping `occurred_at` exactly (UTC, milliseconds) and the original server `received_at`.
- Conditions: `occurred_at` is an RFC 3339 time with a zone, within the clock-skew bounds checked at the API against `received_at`:
  - at most `OCCURRED_AT_MAX_FUTURE_S` (300 s) ahead, or 422 `occurred_at_in_future`;
  - at most `OCCURRED_AT_MAX_PAST_DAYS` (365 days) behind, or 422 `occurred_at_too_old`;
  - without a zone: 400.
- Mechanism:
  - The set semantics of G2 (review in ADR 0008).
  - A late event lands in its own day's partition of `events_raw`.
  - `received_at` is set by the API and carried inside the record.
  - The bounds are checked only at the API, never at the sink (S3-F8).
- Proved by: [test: G5.property] [test: G5.property-pipeline] [test: G5.reorder-late] [test: G5.retry-late] [test: G5.replay-late] [test: G5.skew]
- Not guaranteed:
  - sub-millisecond precision (extra digits are truncated, documented);
  - what "late" means for aggregates (the processor's watermark and allowed lateness, S4-F3);
  - events outside the skew bounds.

### G6 Failure handling
- Claim: a failing record is never silently dropped or skipped.
  - Bad data (an undecodable record, or a row ClickHouse rejects as data) is isolated by bisecting its batch and quarantined in `events.dlq` with full metadata and one `dlq_meta` row. The rest of the batch is stored, and the dead letter can be replayed safely.
  - Every other failure (ClickHouse or the registry down or slow, an unknown error) pauses only that partition and retries the SAME batch with the SAME token until it succeeds. It is never dead-lettered, never skipped, and nothing is lost.
- Conditions:
  - The DLQ topic and `dlq_meta` (Postgres) are writable, with `SINK_DLQ_ENABLED=true` (the default; false makes a poison record block its partition).
  - The ClickHouse error classifier puts the error in the right class (`packages/clickhouse` `classifyChError`).
- Mechanism: (S4-F1; S3-F5 and S3-F6 for the DLQ path and the replay tool)
  - Three classes: permanent data errors are bisected and dead-lettered; retryable and config errors block the partition and are retried with backoff and jitter.
  - Dead letter: publish to `events.dlq`, then `dlq_meta`, then commit the offset.
  - The replay tool has a dry run, a pre-check and a loop guard.
- Proved by: [test: G6.transient-recovers] [test: G6.never-recovers] [test: G6.permanent] [test: G6.poison-in-batch] [test: G6.outage] [test: G6.replay-dry-run] [test: G6.replay-execute] [test: G6.replay-filters] [test: G6.replay-loop-guard] [test: G6.dlq-reindex] [test: G2.crash-matrix]
- Not guaranteed:
  - How long a retryable failure holds its partition: until the cause is fixed, while the lag grows. Alert on `ep_ch_sink_consumer_lag` and `ep_ch_sink_retries_total`.
  - Stage 3's per-row retry tiers (`events.retry.{1,2,3}`, bounded in-flight time) were retired with `consumer-sink`.
  - That a dead letter is published only once: a crash republishes it, and the unique source key keeps one `dlq_meta` row.
  - Keeping dead letters beyond the DLQ topic's 7-day retention, unless they are replayed or exported.

### G7 Config change events
- Claim: a tenant config change is published to `config.changed` at least once if and only if its transaction committed. A rejected or rolled-back change (412, 400, error, crash before commit) is never published. A consumer applying by version (`applyIfNewer`) ends on the latest config despite duplicates and reordering.
- Conditions: the change goes through `admin-api` (or another writer using `packages/outbox` `enqueue` in its transaction); one `outbox-relay` running (default `RELAY_MODE=single`); consumers dedup on `event_id` or apply by `version`.
- Mechanism: transactional outbox: the config row and the outbox row commit together (S3-F4); the relay publishes then marks (at-least-once), single active relay via a Postgres advisory lock, backs off while Kafka is down; full-config snapshots with a version.
- Proved by: [test: G7.commit-published] [test: G7.no-enqueue-on-reject] [test: G7.rollback-error] [test: G7.rollback-crash] [test: G7.relay-before-publish] [test: G7.relay-after-publish] [test: G7.relay-after-mark] [test: G7.single-leader] [test: G7.multi-mode] [test: G7.kafka-down] [test: G7.retention] [test: G7.latency] [test: G2.crash-matrix]
- Not guaranteed: exactly-once publishing (a relay crash republishes its last batch); ordering of `config.changed` with `RELAY_MODE=multi` (measured: 45 of 1,000 out of order); publish latency while Kafka is down.

### G8 API idempotency
- Claim: within `IDEM_TTL_S` (1 h), a request repeated with the same key (`Idempotency-Key`, or the `event_id`) gets the original result (202 with `Idempotent-Replayed: true`) and produces nothing new; the same key with a different payload gets 422; 50 concurrent identical requests produce exactly one record; keys are scoped by tenant.
- Conditions: Redis reachable; `IDEM_ENABLED=true` (default). With Redis down, `IDEM_FAILURE_POLICY=open` (default) accepts without API dedup (the sink still dedups, G2) and `closed` answers 503.
- Mechanism: an atomic Redis state machine per key (inflight, then done) with an owner token and a canonical payload hash (S3-F1).
- Proved by: [test: G8.same-key] [test: G8.key-reuse] [test: G8.concurrency] [test: G8.tenant-scope] [test: G8.redis-down-open] [test: G8.redis-down-closed]
- Not guaranteed: API dedup after `IDEM_TTL_S`, after Redis data loss, or while Redis is down with the open policy (G2 still holds in all three); a second copy when the API dies between produce and complete (the crash matrix shows it, G2 absorbs it).

### G9 Duplicate visibility
- Claim: every duplicate is visible at the layer that stopped it, and the audit reconciles a run to an unexplained difference of 0.
  - **API:** replayed, in progress, key reused.
  - **Sink:** rows ClickHouse dropped by their batch token.
  - **Storage:** copies not merged yet, visible as rows as stored minus rows under `FINAL`.
  - **Audit:** every record the sink's group committed is read back from the log and found as a stored first copy, an extra copy (conflicting content counted), or a dead letter.
- Conditions:
  - For the sink's counters: the process ran the whole run (a restarted process resets them; the audit then reports best effort).
  - For the audit: the run's committed range is still in the topic.
- Mechanism:
  - Per-layer metrics: `ep_idem_requests_total`, `ep_ch_sink_rows_deduplicated_total`, `ep_ch_sink_dedup_token_hits_total`.
  - `make audit` (S3-F3, ported in S4-F9) runs check J, `committed = first copies stored + extra copies + dead-lettered + missing`, with missing = 0. Each record is looked up by key in `events_raw FINAL` and by source offset in `dlq_meta`, so the merges cannot change the answer.
  - Check G reports where each duplicate was absorbed.
- Proved by: [test: G9.replay-api] [test: G9.redelivered] [test: G9.reprocessed] [test: G9.conflict] [test: G9.metrics-present] [test: G9.audit-resend] [test: G9.audit-redelivered]
- Not guaranteed:
  - A live count of the copies ClickHouse stores: it answers such an insert exactly like a new one. They are counted by the audit from the log, and visible as stored minus `FINAL` until the merge.
  - The Stage 3 split of sink duplicates into "reprocessed" and "redelivered".

### G10 Schema compatibility
- Claim: every value on `events.raw` is Avro with a registered schema id, and no schema change that breaks a reader or a writer can be registered: the whole history of each subject is checked under `FULL_TRANSITIVE`, in CI. A record with an unknown schema id is dead-lettered by the sink; a registry outage never is (the partition pauses).
- Conditions: schemas registered by the deploy step (`make schemas`), never by the services; the CI `schema-check` job passes.
- Mechanism: Confluent wire format, own registry client, producer looks its id up once, consumer prefetches writer schemas (S3-F7); `tools/schema-check` with compatible and incompatible fixtures.
- Proved by: [test: G10.history] [test: G10.fixtures] [test: G10.avro-e2e] [test: G10.unknown-id] [test: G10.registry-down-producer] [test: G10.registry-down-startup] [test: G10.registry-down-consumer]
- Not guaranteed: the meaning of fields across versions (compatibility is structural); payload content (the tenant payload travels as JSON text and is not schema-checked).

### G11 Event-time correctness
- Claim: for any input whose disorder is within `OUT_OF_ORDERNESS_MS + ALLOWED_LATENESS_MS`, the final Path B aggregates (count, value count, sum, min, max per tenant, type and window, for 1m, 1h and 5m sliding by 1m) equal the SQL reference over `events_raw`, whatever the arrival order and however the events are spread over partitions.
- Conditions:
  - The defaults: `OUT_OF_ORDERNESS_MS=10000`, `ALLOWED_LATENESS_MS=120000` (ADR 0011).
  - Windows in UTC; the same value function (`AGG_VALUE_FIELD`) for the processor and the reference.
  - Every partition's watermark advances (idle detection on, `WATERMARK_IDLE_DETECTION=true`), so windows fire.
  - Read with `FINAL` (or `argMax`) and summed over `src_partition`.
- Mechanism: windows assigned by event time (`packages/windowing`); per-partition state; the global watermark = the minimum of the partition watermarks; a window fires when the watermark passes its end and is kept for late updates until `end + ALLOWED_LATENESS_MS` (S4-F2, S4-F3).
- Proved by: [test: G11.golden] [test: G11.golden-engine] [test: G11.partition-merge] [test: G11.arrival-order] [test: G11.property-ooo] [test: G11.property-lateness]
- Not guaranteed: events beyond that disorder (they are quarantined, G13, not counted); windows that have not fired yet (early values, G12); timezones other than UTC.

### G12 Finality
- Claim: a window's first `is_final = 1` row is emitted when the global watermark passes the window end. Until the watermark reaches `end + ALLOWED_LATENESS_MS`, a late event within the lateness re-emits it with a higher version; after that the window is evicted and its value never changes again. Rows with `is_final = 0` (early updates) are provisional.
- Conditions: G11's; early updates on (`EARLY_EMIT=true`, at most one per window per `EARLY_EMIT_INTERVAL_MS`); a partition that stays silent leaves the watermark minimum only when idle detection is on.
- Mechanism: `version = 2 x contributions + is_final`: deterministic and monotonic, so every update and the final flag raise it, and the sink keeps the highest version (S4-F4, S4-F6). The query API's `final_only=true` returns only windows every partition has fired.
- Proved by: [test: G12.versions] [test: G12.late-update] [test: G12.lateness] [test: G12.idle-partition]
- Not guaranteed: when a window becomes final in wall-clock time (it follows event time: a stalled partition holds the watermark, W4); finality with idle detection off; that a client never sees an early value later replaced.

### G13 Late data is quarantined, not lost
- Claim: an event later than the policy (behind the watermark by more than `ALLOWED_LATENESS_MS` for every window it belongs to), or arriving after the dedup horizon as a possible duplicate, is not counted and is not lost: it is in `events.late` and in ClickHouse `late_events`, with its lateness, the windows it was rejected from and the reason. Every input event is counted in a window or in the side output.
- Conditions: G11's; the side output topic writable (backpressure pauses the partition otherwise); `events.late` retention for the topic copy.
- Mechanism: per event and window spec classification at merge time (S4-F3); the side output record is produced before the checkpoint that moves past it; the late role of `sink-clickhouse` stores it (replacing by key, so a replay keeps one row).
- Proved by: [test: G13.side-output] [test: G13.replay] [test: G13.property-beyond] [test: G13.property-not-vacuous] [test: G16.dedup-horizon]
- Not guaranteed: that a quarantined event is counted later (re-including it is a backfill, `docs/runbooks/backfill.md`); which side an event exactly at the eviction boundary lands on (it can depend on how partitions interleave).

### G14 Restart equivalence
- Claim: a processor killed (SIGKILL) at any of its crash points, at a random moment, or moved to another instance by a rebalance, ends with final aggregates equal to a run without the crash.
- Conditions: checkpoints on (`CHECKPOINT_ENABLED=true`, Postgres reachable); `events.raw` still holds the records after the last checkpoint (retention); the restarted processor has the same window configuration (`ON_CONFIG_CHANGE=refuse` otherwise).
- Mechanism: state, offsets and watermark in one checkpoint (G15); restore on assignment, then replay from the checkpoint offset; deterministic emission (same events, same versions), so a re-emitted record is identical and replaced by key (G16) (S4-F5).
- Proved by: [test: G14.crash-point] [test: G14.random-kill] [test: G14.restart] [test: G14.rebalance] [test: G14.points-covered] [test: G2.crash-matrix]
- Not guaranteed: recovery time (measured in `docs/generated/recovery-measurements.json`, logged beyond `RECOVERY_SLO_MS`); equivalence with checkpoints off (v1 rebuilds from `PROCESSOR_START`).

### G15 Checkpoint atomicity
- Claim: a partition's state and offset are visible together: a restore sees the old checkpoint or the new one, never a mix. A zombie writer (an instance that lost the partition) cannot overwrite a newer checkpoint.
- Conditions: Postgres `processor_checkpoint` and `processor_state` (migration 0009), one processor id per logical processor (`PROCESSOR_ID`).
- Mechanism: both rows written in ONE transaction, each carrying the new `checkpoint_id`, updated only where the previous id matches (fencing); a new owner bumps the id when it claims the partition (S4-F5, ADR 0012).
- Proved by: [test: G15.during-checkpoint] [test: G15.backend-killed] [test: G15.zombie-fenced] [test: G15.claim-fences] [test: G2.crash-matrix]
- Not guaranteed: anything about Postgres losing a committed transaction (disk loss).

### G16 Idempotent output
- Claim: replays of `events.raw`, backfills, duplicate emissions (a crash between produce and checkpoint) and duplicate input events do not change the Path B aggregates: for every window key the highest version wins, and equal versions carry equal content.
- Conditions: `PROCESSOR_DEDUP=true` (a duplicate input event within the dedup horizon is skipped); reads with `FINAL` or `argMax(…, version)`; the agg sink's dedup token per batch on.
- Mechanism:
  - Deterministic key `(tenant, type, window, window_start, src_partition)` and version (G12), so a re-emission is the same row.
  - `ReplacingMergeTree(version)` for `agg_*`; a retried agg batch is dropped by its token (S4-F6).
  - Processor-side dedup on `tenant|event_id` per partition, bounded like the state.
- Proved by: [test: G16.duplicate-input] [test: G16.dedup-horizon] [test: G16.replay] [test: G16.argmax] [test: G16.backfill] [test: G16.deterministic] [test: G16.outbox-backpressure] [test: G16.highest-version] [test: G16.retried-batch] [test: G16.agg-sink-crash] [test: G2.crash-matrix]
- Not guaranteed: a duplicate input event arriving after the dedup horizon is not counted twice but goes to the side output flagged `possible_duplicate` (G13); `PROCESSOR_DEDUP=false` counts duplicates (debug, W8 / W12); Path A counts every stored copy (ADR 0013).

### G17 Tenant isolation in analytics
- Claim: no query API response contains another tenant's data: aggregates (both sources, every window), top types, raw event pages and the lookup by id.
- Conditions: the API key resolves the tenant (`packages/tenant-auth`); the query API connects as the read-only ClickHouse user `query_api` with its row policy (migration 0005).
- Mechanism: two layers: every SQL file filters on the tenant from the key (a `tenant_id` parameter is ignored), AND the ClickHouse row policy restricts `query_api` to the tenant in the `SQL_tenant_id` setting, so a query that forgot the filter still sees one tenant (S4-F8).
- Proved by: [test: G17.aggregates] [test: G17.raw-events] [test: G17.param-ignored] [test: G17.auth] [test: G17.row-policy] [test: G17.read-only]
- Not guaranteed: isolation for tools that connect as the writer user (`agg-compare`, the audit, migrations: operator tools); timing side channels.

### G18 Freshness (measured, not promised)
- Claim: the target, not a guarantee: 99 % of events visible in the Path B aggregates within 5 s of the 202. The numbers below are embedded from the latest measured run, and the measurement itself is a test (every path measured, none timed out).
- Conditions: one machine (docker compose), the dev defaults (`CH_FLUSH_INTERVAL_MS=1000`, `EARLY_EMIT_INTERVAL_MS=1000`), no outage during the run.
- Mechanism: the query API's prober posts a marker as the reserved tenant `__probe` every 5 s and polls each path until it shows it (`ep_freshness_seconds{path}`); `tests/stream/test/freshness.e2e-spec.ts` runs it for 60 s and writes `docs/generated/freshness.json`; `guarantee-check embed-freshness` writes the table, and `guarantee-check check` fails if the table differs from the file.
- Proved by: [test: G18.freshness]
- Not guaranteed: any bound under load, during an outage, or with a stalled watermark (early values keep flowing, finals wait); freshness of `is_final` rows (they wait for the watermark, G12).

<!-- freshness:start (generated by guarantee-check embed-freshness from docs/generated/freshness.json; do not edit) -->
Measured 2026-12-05T15:55:00.709Z (30 probe rounds, one machine), target p99 ≤ 5 s:

| Visible in | Samples | p50 | p99 | Timeouts | Meets the target |
| --- | ---: | ---: | ---: | ---: | --- |
| Path B aggregates (processor, the default source) | 30 | 2.05 s | 2.48 s | 0 | yes |
| Path A aggregates (materialized views) | 30 | 1.10 s | 1.39 s | 0 | yes |
| raw events (`events_raw`) | 30 | 1.10 s | 1.39 s | 0 | yes |
<!-- freshness:end -->

### G19 Rate limit bound
- Claim: for any tenant and any interval of length T, the requests ingest-api accepts are at most `rate × T + burst` (direct mode, any number of nodes). With `LIMITER_MODE=lease` the bound is `rate × T + burst + nodes × LEASE_SIZE`. A denied request gets 429 with an exact `Retry-After`.
- Conditions: limiter Redis (`ep-main`) up (G21 covers it down); the tenant's limits from `tenant_limits` (or the defaults); one bucket per tenant shared by every node (Lua script, Redis `TIME`).
- Mechanism: a token bucket in one Lua script per decision: refill from Redis time, spend, store, atomically, so concurrent nodes cannot both spend the last token. Lease mode hands each node at most `LEASE_SIZE` tokens ahead, which is the extra term ([ADR 0014](adr/0014-limiter-algorithm-and-placement.md), [ADR 0015](adr/0015-redis-vs-in-process-limiter.md)).
- Proved by: [test: G19.bucket-bound] [test: G19.bucket-balance] [test: G19.retry-after-exact] [test: G19.burst] [test: G19.multi-node-direct] [test: G19.multi-node-lease]
- Not guaranteed: the bound across a Redis failover (the replica may be behind: at most one extra burst); a bound while Redis is down (G21: the policy decides); limits on anything but request count and payload size (high key cardinality within the rate is not limited).

### G20 Limit freshness
- Claim: a change of a tenant's limits, config or API keys through the admin API takes effect at ingest within the invalidation target (`CFG_INVALIDATION_TARGET_MS`, 2 s) in normal operation, and within `CFG_TTL_MS × (1 + CFG_TTL_JITTER)` (6 min with the defaults) if its `config.changed` event is lost. A revoked key is refused (401) within the same bounds.
- Conditions: the outbox relay running (G7); ingest-api's invalidation consumer assigned; the defaults `CFG_TTL_MS=300000`, `CFG_TTL_JITTER=0.2`.
- Mechanism: the admin write and its `config.changed` commit together (outbox, G7); every ingest node consumes `config.changed` and drops the L1 entry and the shared L2 entry by version; the TTL with jitter bounds a missed event, and a consumer lagging past `CFG_INVAL_MAX_GAP_MS` flushes L1 ([cache design](cache-design.md), [ADR 0017](adr/0017-cache-invalidation.md)).
- Proved by: [test: G20.invalidation-lag] [test: G20.revoke] [test: G20.lost-invalidation] [test: G20.limits-change]
- Not guaranteed: a bound while Kafka is down (entries are served until their TTL, then reloaded from Postgres); a bound under a Postgres outage (stale entries are served up to `CFG_STALE_MAX_AGE_MS`, by design).

### G21 Limiter failure behaviour
- Claim: when the limiter Redis is slow (above `LIMITER_TIMEOUT_MS`, 5 ms) or down, ingest follows `LIMITER_FAILURE_POLICY` exactly: `local` (default) enforces `rate / LIMITER_EXPECTED_NODES` and `burst / LIMITER_EXPECTED_NODES` per node in memory; `open` accepts everything; `closed` answers 503 `limiter_unavailable` with `Retry-After`, never 429. Requests stay fast (the budget, then the breaker), and decisions go back to Redis when it recovers. A Sentinel failover under load fails no request with policy `local`.
- Conditions: the defaults (5 ms budget, breaker after 5 consecutive failures or > 50 % of at least 20 calls in 10 s, a probe per second).
- Mechanism: `ResilientLimiter` in `packages/ratelimit`: command timeout without retries or offline queue, a circuit breaker, and a fallback limiter per policy; the Sentinel-aware client follows the new primary ([failure policy](failure-policy.md), [ADR 0016](adr/0016-limiter-failure-policy.md)).
- Proved by: [test: G21.open] [test: G21.closed] [test: G21.local] [test: G21.breaker] [test: G21.latency] [test: G21.cut-open] [test: G21.cut-closed] [test: G21.cut-local] [test: G21.failover]
- Not guaranteed: the global bound of G19 while falling back (`local` is per node: the actual node count may differ from `LIMITER_EXPECTED_NODES`); bucket state across the outage (local buckets are dropped on recovery, Redis buckets may come back fuller after a failover: one extra burst).

### G22 One logical action per transition
- Claim: each alert transition (FIRING, RESOLVED) of a rule is written once, with exactly one `actions` row and one outbox row; replaying `aggregates.out` from the start, or restarting the rule engine after a crash at any of its crash points, creates no new transition and no new action. Over the per-tenant action rate, actions are recorded as suppressed and summarized, never dropped silently.
- Conditions: the rule engine's evaluation state in Postgres (`alerts`, `alert_transitions`); the defaults for grace and cooldown.
- Mechanism: the alert state machine (`packages/rules`) is a pure function of the windows; a transition, its action and its outbox row are written in one transaction keyed by the deterministic idempotency key `rule_id:alert_id:transition` (`ON CONFLICT DO NOTHING`); already-evaluated windows are skipped as duplicates ([rule engine](rule-engine.md), [ADR 0018](adr/0018-rule-evaluation-and-idempotency.md)).
- Proved by: [test: G22.golden] [test: G22.replay] [test: G22.restart] [test: G22.reload] [test: G22.storm] [test: G2.crash-matrix]
- Not guaranteed: re-evaluation of a window after a late update (it is counted, `ep_rule_late_updates_total`, not evaluated again); evaluation while the processor's output is stalled (no windows, no transitions).

### G23 Notification delivery
- Claim: every action is delivered to its endpoint at least once, with a stable `Idempotency-Key`, so a receiver that dedups on it applies each action exactly once; every webhook is HMAC-signed with the endpoint's secret (both secrets during a rotation). An action that fails permanently, or transiently past the last retry tier, or is older than 24 h, ends in `actions.dlq` with its class and can be replayed; none is left pending.
- Conditions: the endpoint enabled; at most 4 attempts (main + 3 tiers); the defaults for timeouts, breaker and caps.
- Mechanism: `action_log` dedup keyed by the idempotency key, mark-then-commit; retry tiers `actions.retry.1..3` and the DLQ on Kafka; a breaker per endpoint that defers without using attempts; caps that defer, never block ([notifier](notifier.md), [ADR 0019](adr/0019-notifier-retries-breakers-bulkheads.md)).
- Proved by: [test: G23.matrix] [test: G23.disabled] [test: G23.breaker] [test: G23.dlq-replay] [test: G23.pipeline] [test: G23.restart] [test: G23.signed] [test: G2.crash-matrix]
- Not guaranteed: exactly-once delivery (a crash between the 2xx and the mark sends it again: same key); order across retries (a RESOLVED may overtake a FIRING waiting on a tier: order by `seq`); delivery to an endpoint that stays down past 24 h (DLQ, `expired`).

### G24 Webhook destination safety
- Claim: no webhook request is sent to a blocked destination (loopback, private, link-local and metadata addresses, the other reserved v4 and v6 ranges, v6 forms that embed one), whatever the URL's encoding, at registration, through a redirect, or after the host's DNS answer changed (rebinding). Every block is refused, audited (`webhook_security_audit`) and counted.
- Conditions: `WEBHOOK_ALLOW_CIDRS` empty (a dev-only allow list, refused in production).
- Mechanism: `packages/ssrf-guard`: URL rules and an explicit range table; every resolved address checked at registration; at connect time the socket's own DNS lookup checks every address and connects to one that passed (pinning); redirects followed by hand, at most 2, each re-validated ([webhook security](webhook-security.md), [ADR 0020](adr/0020-webhook-security.md)).
- Proved by: [test: G24.ip-table] [test: G24.url-table] [test: G24.resolve-all] [test: G24.pinning] [test: G24.register] [test: G24.redirect] [test: G24.rebinding]
- Not guaranteed: protection for outbound calls made by anything else than the notifier's `Deliverer`; that a public destination is benign; delivery itself (a blocked action goes to the DLQ as `ssrf_blocked`).

### G25 Isolation bound (measured)
- Claim: with limits on, while one tenant floods ingest at 50 × its rate, every other tenant's p99 latency stays within 20 % of its baseline, with no 429 and no 5xx for them (measured on one machine; the latest numbers in [docs/generated/isolation.json](generated/isolation.json) and [design/isolation.md](design/isolation.md)). In the notifier, one tenant's hung endpoint holds at most its `max_concurrency` and leaves the others' delivery latency within the test's bound.
- Conditions: one ingest node, the noisy-neighbor profile of `tests/isolation` (`make isolation-e2e`), the defaults for limits and bulkheads.
- Mechanism: the per-tenant limit is checked before the body is read, plus per-tenant bulkheads in the producer queue ([isolation](design/isolation.md)); in the notifier, caps per endpoint and tenant that defer without blocking (G23).
- Proved by: [test: G25.noisy-neighbor] [test: G25.notifier-bulkhead]
- Not guaranteed: any bound under other load shapes, on other hardware or across nodes (a measurement, not a promise); isolation of the shared dependencies' own capacity (Kafka, Postgres, Redis CPU).

### G26 Read routing freshness
- Claim: a read classed `primary` (every read-your-writes flow: the admin API's writes and the reads that follow them, the rule engine's state, the notifier's bookkeeping) is always served by the primary. A read classed `tolerant` is served by the core replica only while the replica's measured lag is at most `REPLICA_MAX_LAG_MS` (3 s) and, when the caller gives a minimum version, only if the replica's row is at least that version; otherwise by the primary. A replica that cannot be reached sends every tolerant read to the primary.
- Conditions: the lag probe running (`REPLICA_PROBE_MS`); the read's class set at its call site (the table in [Postgres notes](postgres-notes.md#read-routing), linted by `tests/sharding`).
- Mechanism: `packages/pg` `ReadRouter`: an app-side lag probe on the replication heartbeat, a per-call class, a minimum-version check on the returned row, fallbacks counted by reason (`ep_pg_read_route_total`) ([ADR 0021](adr/0021-pgbouncer-transaction-mode.md), [failover runbook](runbooks/failover.md)).
- Proved by: [test: G26.lag-and-min-version] [test: G26.replica-down]
- Not guaranteed: tolerant reads newer than `REPLICA_MAX_LAG_MS` (by design they may be that stale); replica reads on shards other than s1 (only the core has a replica); freshness across a failover before the routers learn the new primary.

### G27 Dedup survives partitioning
- Claim: the time partitioning of `alert_transitions`, `action_log`, `dlq_meta`, `outbox` and `webhook_security_audit` changes no dedup: the same transition written twice is one row, an action attempted any number of times is one `action_log` row, the same source record dead-lettered twice (even a day apart) is one `dlq_meta` row. A write for a period without a partition lands in the DEFAULT partition and never fails.
- Conditions: the partition key in every PRIMARY KEY and UNIQUE constraint (checked by the test on every shard); partition-maint creating partitions ahead (`PartitionCoverageLow` otherwise).
- Mechanism: the partition key of the dedup tables is a deterministic time derived from the record (the alert window's start, the Kafka source timestamp), never `now()`, so a retry of the same key lands in the same partition and hits the same unique index ([ADR 0022](adr/0022-partitioning-keys-and-dedup.md), [partition-maint runbook](runbooks/partition-maint.md)).
- Proved by: [test: G27.keys-in-constraints] [test: G27.transition-dedup] [test: G27.action-dedup] [test: G27.dlq-dedup] [test: G27.default-partition]
- Not guaranteed: dedup across partitions that retention already dropped (a retry older than the retention is a new row); rows kept beyond retention when partition-maint is down (the outbox grows; `PartitionMaintDown`).

### G28 A tenant migration loses and duplicates nothing
- Claim: moving a tenant from one shard to another while it is being written (by several routers) ends with every committed write on the target exactly once and nothing of the tenant on the source (after the safety period); this holds when the migrator is killed at any of its crash points and restarted, when a worker pauses past its lease and another takes over, and when the move is aborted (the source untouched, the target clean). A target that differs from the source is never cut over.
- Conditions: change capture on (`MIGRATION_CAPTURE`, the default); writers running READ COMMITTED (they all do); the migrator's workers holding their leases (a lost lease stops a worker).
- Mechanism: capture triggers log every changed key in the writing transaction; a consistent snapshot copy; a catch-up that re-reads the current source row per key (idempotent, order-safe); a row-hash verification per table before and inside the cutover's freeze; every directory write guarded by the lease token, and every target write preceded by a token check; ABORTING deletes the target twice around a settle period ([ADR 0025](adr/0025-tenant-migration-and-fencing.md), [tenant migration runbook](runbooks/tenant-migration.md)).
- Proved by: [test: G28.copy] [test: G28.writes-during] [test: G28.crash-copy] [test: G28.crash-cutover] [test: G28.full-move] [test: G28.lease-takeover] [test: G28.abort] [test: G28.verify-mismatch] [test: G2.crash-matrix]
- Not guaranteed: anything with `MIGRATION_CAPTURE=off` (writes made during the copy are lost: an experiment knob, measured in `docs/generated/migration.json`); writes that wait longer than `FREEZE_RETRY_MS` during a cutover's freeze (they fail with 503 `tenant_migrating` and the client retries); a move of a tenant that has no placement.

### G29 After the cutover no write lands on the old shard
- Claim: once the directory says a tenant lives on its new shard, no write of that tenant commits on the old shard: a router with a stale map gets `EP001` from the old shard, refreshes, and retries once on the new one (its write succeeds there); a stale read is redirected. Moving the tenant back later works the same way in the other direction.
- Conditions: fencing on (`MIGRATION_FENCING`, the default); every tenant table carrying the `ep_fence` trigger (shard migrations, schema parity tested).
- Mechanism: storage-level fences in `tenant_fence` on every shard: `freezing` during the cutover (`EP002`, retried) and `moved` after the flip (`EP001`); the router maps them to retry and refresh, so a forgotten code path or a stale router is fenced too ([ADR 0025](adr/0025-tenant-migration-and-fencing.md)).
- Proved by: [test: G29.stale-router] [test: G29.move-back]
- Not guaranteed: anything with `MIGRATION_FENCING=off` (the stale router writes to the old shard: an experiment knob, measured in `docs/generated/migration-cutover.json`); a writer that bypasses the trigger (the migrator's own `ep.fence_bypass`).

### G30 Salted tenants: ordering per bucket, aggregates unchanged
- Claim: salting a hot tenant's `events.raw` key over K buckets (`tenant:bucket`, bucket = murmur3(event_id) mod K) keeps per-key order within each bucket and loses order across buckets; the analytics are unchanged by it: for K = 1, 4, 8 and 16, Path B equals the SQL reference for every tenant, type and window, every re-sent duplicate is counted once, and the rule engine fires exactly the transitions of the unsalted run.
- Conditions: K constant for the events compared (see Not guaranteed for a K change); the processor stamping records with its published watermark.
- Mechanism: the tenant is always read from the envelope, never from the key; the processor keeps one partial per source partition and every reader (Path B, the rule engine) merges them; the published watermark lets the rule engine close a window only after every lane published its partial ([ADR 0026](adr/0026-kafka-hot-partition-mitigation.md), [hot tenants](hot-tenants.md), [processor design](design/processor.md#salted-tenants-stage-6-step-7b)).
- Proved by: [test: G30.golden-salted] [test: G30.ordering]
- Not guaranteed: order across a salted tenant's buckets (nothing depends on it: aggregates are order-insensitive, ADR 0008); processor dedup of a re-sent event across a change of K (it may land on another partition: ingest idempotency and ClickHouse dedup still catch it, Path B may count it twice); an even spread (two buckets can share a partition).

### G31 Redis resharding bound
- Claim: when a node is added to the limiter ring, a tenant that moves to it is over-admitted by at most one burst with the `immediate` strategy (its bucket starts full on the new node), and not at all with `dual-read` (its state moves on first touch) once every process routes with the new membership; a process still on the old epoch adds at most one admission per request it serves before it applies the new membership. Draining a node moves every bucket to its new owner with live traffic consistent; an invalidation during a cache reshard window removes the entry on both owners.
- Conditions: the strategy (`REDIS_RESHARD_STRATEGY`, `dual-read` by default) and its window (`RING_DUAL_READ_WINDOW_MS`); membership changes made with an epoch bump (`shard-migrator ring`).
- Mechanism: `packages/redis-ring`: routing by the `{tenant}` hash tag on a versioned ring, a previous ring kept for the window, state moved per tenant on first touch, once per process per window; the drain mover; invalidations sent to both owners in the window ([ADR 0023](adr/0023-redis-client-side-sharding.md), [Redis node runbook](runbooks/redis-add-node.md)).
- Proved by: [test: G31.immediate] [test: G31.dual-read] [test: G31.stale-epoch] [test: G31.drain] [test: G31.cache-invalidation]
- Not guaranteed: the bound when a process misses the membership change for longer than the window (`RingMembershipSkew` alerts); bucket state across a node's loss (the tenants of a dead node fall back to the failure policy, G21).

### G32 Directory down
- Claim: while the shard directory is unreachable, every service keeps routing its placed tenants from the cached map (their reads and writes go on); creating a tenant fails with 503 `directory_unavailable` and creates nothing; the map's age grows and is visible. When the directory is back, every router converges on the current map by its poll; with the directory up, a map change reaches every router through `config.changed`, and a router that missed the event converges by its poll.
- Conditions: the map loaded once before the outage; `SHARD_MAP_POLL_MS` (5 s).
- Mechanism: the whole map in memory per process (`packages/shard-router`), refreshed by `config.changed kind=shard_map` from the directory's outbox and by an epoch poll; the data plane needs only the shards ([shard directory](shard-directory.md), [ADR 0024](adr/0024-shard-directory-and-placement.md)).
- Proved by: [test: G32.cached-routing] [test: G32.create-503] [test: G32.convergence]
- Not guaranteed: routing for a tenant the process has never seen (a cache miss needs the directory); map changes (moves, new shards) during the outage; new API keys of other tenants before the outage ends.

### G33 Rebalance plans
- Claim: adding a shard moves exactly the tenants the ring with that shard gives to it (about weight / total weight of them) and no other; draining a shard moves every tenant off it and retires it; a plan whose migrator is killed midway finishes after a restart with nothing done by hand; a guard rail over its bound pauses a plan before its next batch; an aborted plan leaves every tenant on exactly one shard, the one the directory names (the moves already past their cutover are kept). Each move keeps G28 and G29.
- Conditions: one open plan at a time; a tenant-migrator running (its rebalancer leader); guard rails as configured (`REBALANCE_GUARDS`).
- Mechanism: a plan and all its migrations created in one directory transaction from one snapshot of the map, the migrations queued until the rebalancer releases them in batches; the plan's state in the directory, so a new leader continues it ([tenant migration runbook](runbooks/tenant-migration.md#rebalance), measured in [reports/stage-6-rebalance.md](reports/stage-6-rebalance.md)).
- Proved by: [test: G33.add-shard] [test: G33.interruption] [test: G33.guard-rail] [test: G33.abort]
- Not guaranteed: an even load after a rebalance (the ring evens tenant counts, not traffic: `ShardKeyBalancedLoadImbalanced`); automatic resume after a guard pause (an operator resumes); the time a plan takes (measured, not promised).

## Not guaranteed

Each of these is out of scope on purpose, with the reason:

- **Global ordering** across tenants or partitions: one partition per key is what scales (G4).
- **Exactly-once delivery** anywhere: duplicates travel and are absorbed or counted ([where exactly-once stops](#where-exactly-once-stops)).
- **API dedup beyond the Redis window, after Redis loss, or with `IDEM_FAILURE_POLICY=open` while Redis is down:** storage dedup still holds (G2); the API layer is an optimization that reduces duplicate traffic.
- **Visibility latency:** an accepted event is visible in ClickHouse *eventually*. The sink's batching (`CH_FLUSH_INTERVAL_MS`, 1 s) and the target (`ep_ch_sink_ingest_to_stored_seconds`, end to end `ep_freshness_seconds`, S4-F8) are measured objectives, not guarantees: a slow or down ClickHouse grows the lag without losing data.
- **Ordering of `config.changed` with `RELAY_MODE=multi`** (G7), and exactly-once publishing of it.
- **Durability under weaker settings** (`KAFKA_ACKS=0/1`, `min.insync.replicas=1`) or with two replicas lost at once.
- **Retention:** nothing is kept in Kafka beyond the topics' retention (24 h `events.raw`, 7 days `events.dlq`). ClickHouse `events_raw` is the system of record for events, on one node until Stage 5.
- **Path A as a source of truth:** it counts every stored copy of an event (a re-sent event twice until the raw merge, and forever in its states) and has no finality. It is the comparison path ([ADR 0013](adr/0013-path-a-vs-path-b.md)).
- **Consistent aggregates at every moment:** they are **eventually consistent**. The dashboard may show early values (`is_final = 0`), and freshness is the measured target of G18, not a bound.
- **Side-output membership at the eviction boundary:** an event exactly at `end + ALLOWED_LATENESS_MS` can be counted or quarantined depending on how partitions interleave (G13).
- **Raw queries without `FINAL`:** they can see duplicates until the merge (G2).
- **Stage 5:**
  - **Rate-limit buckets across a Redis failover:** they may reset or come back fuller (asynchronous replication): one extra burst (G19, G21).
  - **High key cardinality within the rate:** a tenant within its rate but sending many distinct keys (event types, idempotency keys) is not limited by count of keys.
  - **Late updates after a rule window was evaluated:** they are counted, not evaluated again (G22).
  - **Order of notifications:** a RESOLVED may overtake a FIRING that waits on a retry tier; receivers order by `seq` (G23).
- **Stage 6:**
  - **Cross-shard transactions:** a tenant's data is on one shard and every request is single-shard; nothing spans two shards atomically (the rule engine's offsets are written per shard and resume from the minimum).
  - **Scatter-gather completeness in `partial` mode:** cross-tenant operator reads return the shards that answered within the timeout, marked `X-EP-Partial` (`all-or-error` answers 503 instead).
  - **Order across a salted tenant's buckets**, and processor dedup across a change of a tenant's K (G30).
  - **Even load across shards or ring nodes:** placement evens tenant counts; skew is measured and alerted (`stage-6-skew` rules), not prevented.
  - **Production capacity of any measured number:** every instance runs on one machine.
- **Anything without a test in this document.**

## Where exactly-once stops

- **Kafka's idempotent producer** (on by default) removes duplicates caused by the producer's *own* retries to a broker, within one producer session. It does not help when the API crashes after producing and the client retries (a new request), or when a new producer instance sends again.
- **Kafka transactions** would make read-process-write *inside Kafka* atomic (consume, produce, commit offsets together). They cannot include the ClickHouse insert, so they would not make the sink exactly-once; EventPulse does not use them.
- **What EventPulse gives:**
  - at-least-once delivery end to end: a 202 means acknowledged by Kafka on 2 replicas, and offsets are committed only after ClickHouse acknowledged the insert;
  - plus idempotent storage on `(tenant_id, event_id)`: a token per batch, and `ReplacingMergeTree` read with `FINAL`.
- **Result:** an **exactly-once effect for queries that read `FINAL`** (and, after the merge, in the table itself), and nothing more.
- **Downstream consumers** of `events.raw`, `events.dlq` and `config.changed` see duplicates and must be idempotent themselves (dedup on `event_id`, or apply by version).
- **Analytics (S4-F10):** exactly-once holds in the processor's state and stops at its output:
  - **processor state:** exactly once, through checkpoints (state + offset together, G15) and event dedup (G16);
  - **`aggregates.out`:** at least once (a crash re-emits), made idempotent by the deterministic key and version;
  - **ClickHouse `agg_*`:** eventually unique under replacement (merge), exact under `FINAL` or `argMax`.

## Crash matrix

The generated table [generated/crash-matrix.md](generated/crash-matrix.md) (data: [generated/crash-matrix.json](generated/crash-matrix.json)) has one row per named crash point (`packages/fault-injector/src/points.ts`): API, dead-letter path, replay tool, outbox relay, admin API, (Stage 4) the raw sink, the aggregate sink and the processor, and (Stage 5) the rule engine and the notifier (for the notifier, "lost" is an action never delivered and "stored twice" an action applied twice by a receiver deduping on `Idempotency-Key`), and (Stage 6) the rule engine between two shards' commits, partition-maint, and the tenant migrator at each of its seven points (for the migrator, "lost" is a committed write missing on the target and "stored twice" a write present twice). The Postgres sink's `consumer:*` and the retry tiers' `retry:*` points were retired with them in S4-F9 (old names map to `raw-sink:*`). For each: the process is SIGKILLed at that exact point, restarted, and the pipeline is run to the end; the row records duplicates produced, records processed again, stored twice as a correct (`FINAL`) query sees it (must be 0), lost (must be 0) and recovery time. Its header carries the run date and commit. It is regenerated by every `make correctness` and is part of `[test: G2.crash-matrix]`; `guarantee-check` fails if it is older than the last change to the list of crash points, misses a point, or shows a loss or a double store.

## How this is checked

| Where | What runs | Result |
| --- | --- | --- |
| Locally, `make test-e2e` | ingest-api, sink-clickhouse (G2 storage keys) and query-api e2e suites (Kafka, Postgres and ClickHouse test databases, Redis) | `docs/generated/test-reports/{ingest-api-e2e,sink-clickhouse-e2e,query-api-e2e}.json` |
| Locally, `make stream-test`, `make stream-e2e` | the stream suites (unit and property; golden, late, emission, duplicates, replay, recovery, atomicity, freshness) and the processor's checkpoint integration tests; then the freshness numbers are embedded | `docs/generated/test-reports/{stream-unit,stream-e2e,processor-int}.json`, `docs/generated/freshness.json` |
| Locally, `make correctness` | the correctness suite against ClickHouse: crash matrix, replays, failure handling and DLQ, DLQ replay tool, outbox, event time, durability, ordering, storage inventory | `docs/generated/test-reports/correctness.json`, `docs/generated/crash-matrix.{md,json}` |
| Locally, `make stage5-unit`, `make rules-e2e`, `make isolation-e2e` (Stage 5) | the limiter properties and failure policies, the SSRF range and URL tables; tests/rules (rule engine, notifier, webhook security); tests/isolation (multi-node limits, noisy neighbor, `SHORT=1` in `make test-all`). The limiter-failure suite runs in `make test-e2e`, the rate-limit and cache-invalidation suites and the rule-engine / notifier crash points in `make correctness` | `docs/generated/test-reports/{ratelimit-unit,ssrf-guard-unit,rules-e2e,isolation-e2e}.json`, `docs/generated/isolation.json` |
| Locally, `make sharding-int`, `make migration-int` (Stage 6) | tests/sharding (read routing, partitioning, Redis rings, shard directory and routing, PgBouncer, salting) and tests/migration (copy, catch-up, crash points, leases, abort, cutover and fencing, rebalance plans); the salted golden and ordering tests run in `make stream-e2e`; `make skew-int` and `make prom-rules-test` check the skew rules (no claim) | `docs/generated/test-reports/{sharding-int,migration-int,skew-int}.json` |
| Locally or CI, `make guarantees` | `scripts/check-no-pg-events.sh` (no SQL on the retired Postgres `events` table), then `tools/guarantee-check` | fails on any problem listed at the top |
| CI, job `guarantees` | `make guarantees` on the committed files | blocks the merge |

Each stamped report records the commit and a hash of every source and test file it ran against. In CI the checker recomputes that hash from the checkout: if any source or test file changed after the suites ran (for example a test id was renamed), the report is stale and the job fails until the suites are run again and their reports committed. The infrastructure-heavy suites are not run in CI (they need the Kafka cluster, Redis, the registry, Postgres and ClickHouse); the committed reports are the evidence, and the hash makes them impossible to reuse for other code.
