# Runbook: DLQ triage and replay (S3-F6; ClickHouse sink since S4-F9)

**When:** `ep_dlq_size` is above 0 (exported by `sink-clickhouse` since S4-F9; `ep_ch_sink_dlq_total` counts new dead
letters by reason), or someone asks
"where did my events go?". **Tool:** `tools/dlq-replay` (`pnpm dlq-replay <cmd>` or `make dlq-replay ARGS="..."`).

Since S4-F9 the dead letters come from `sink-clickhouse` (role raw), the only events sink. The Stage 3 Postgres sink
(`consumer-sink`) and its retry tiers are retired; old dead letters it wrote (failed topic `events.retry.N`, class
`TRANSIENT_RECORD`, `PERMANENT_DB` with a SQLSTATE code) are still in `dlq_meta` and replay the same way: the replay
target is the source topic, and `sink-clickhouse` stores them.

Dead letters live in two places:

- **`events.dlq` (Kafka)** is the quarantine. It holds the original key, bytes and headers, plus `dlq.*` headers
  (where it came from, why it failed).
- **`dlq_meta` (Postgres)** is the index on top of it. There is one row per source record, which you can search by
  class, tenant and time, and it points at the exact DLQ record (`dlq_partition`, `dlq_offset`).

## 1. Triage: what is in the DLQ?

```bash
pnpm dlq-replay stats                       # unreplayed dead letters by class, class+code, tenant, failed topic, age
pnpm dlq-replay stats --since 2h            # only the recent ones
```

Read the class first. It tells you who has to fix something:

| Class | Typical cause | Fix before replaying |
| --- | --- | --- |
| `PERMANENT_PARSE` | bytes that are not JSON/Avro, missing fields | Usually a producer bug. Fix the producer. These records often stay poison (see step 4). |
| `PERMANENT_SCHEMA` | writer schema id unknown to the registry | Register the schema (`make schemas`, see `schema-change.md`), then replay. |
| `PERMANENT_DB` | a row ClickHouse rejects as data (code = the ClickHouse error name: `TYPE_MISMATCH`, `CANNOT_PARSE_*`, `VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE`...), isolated by bisecting its batch. Stage 3 rows: a SQLSTATE (22xxx/23xxx) from Postgres | Fix the data rule or the code that wrote the bad value, then replay. |
| `TRANSIENT_RECORD` / `UNKNOWN` | Stage 3 only: failed on every retry tier (3 attempts). `sink-clickhouse` never dead-letters these | Find out why it kept failing, then replay. |

A ClickHouse or registry outage, or any other error that is not bad data, never reaches the DLQ: `sink-clickhouse`
pauses the partition and retries the same batch until it succeeds (lag grows; see `clickhouse-sink-lag.md`).

## 2. Look at a few

```bash
pnpm dlq-replay list --error-class PERMANENT_DB --limit 20
pnpm dlq-replay show 1234                   # metadata, headers, decoded value (Avro/JSON, hex if unparseable), pre-check
```

The `precheck` field of `show` runs the sink's own parser on the bytes, so it tells you now whether the record would
pass that step again.

## 3. Fix the cause

Ship the code fix, register the schema, or correct the data. **Do not replay before the fix is live.** Otherwise the
records just come back with `replay.count` one higher, and the loop guard (`DLQ_MAX_REPLAYS`, default 3) eventually
stops them for good.

## 4. Dry run (the default)

```bash
pnpm dlq-replay replay --error-class PERMANENT_DB
```

This prints the plan and changes nothing: no record is produced and `dlq_meta` stays the same. The plan shows:

- how many records will be replayed
- how many **would fail again**: the pre-check runs the sink's parse/deserialize step. Records that fail it are
  skipped unless you pass `--include-failing`.
- how many are over the **loop guard** (replayed `DLQ_MAX_REPLAYS` times already)
- how many are **missing** from the DLQ topic (retention). `reindex` cannot bring these back either.
- a breakdown by class and tenant, 5 samples, the target topic and the rate.

The dry run is recorded in `dlq_replays` with `dry_run = true`.

Narrow the selection with filters: `--tenant`, `--event-id`, `--error-class`, `--error-code`, `--failed-topic`,
`--source-partition`, `--source-offset-from/--to`, `--since/--until` (ISO time or an age such as `2h`), `--id 1,2,3`,
`--limit`. Add `--include-replayed` to also select rows that were already replayed.

## 5. Execute

```bash
pnpm dlq-replay replay --error-class PERMANENT_DB --execute            # asks for confirmation
pnpm dlq-replay replay --error-class PERMANENT_DB --execute --yes      # scripts
pnpm dlq-replay replay --tenant acme --execute --rate 20               # gentler on a busy pipeline (default 100/s)
```

For each selected record, in order:

1. Read the exact DLQ record at (`dlq_partition`, `dlq_offset`).
2. Produce it to its `source_topic` (`events.raw`) with the **original key, value and headers**. The `dlq.*` and
   `retry.*` headers are dropped, and `replay.id`, `replay.count`, `replay.dlq_partition` and `replay.dlq_offset` are
   added. The producer is idempotent and uses `acks=all`.
3. **Only after the ack**, mark the row: `replayed_at`, `replay_count + 1`, `last_replay_id`.

The run is recorded in `dlq_replays` with its counts and status. The last executed run is also written to
`infra/compose/textfile/dlq_replay.prom`, which feeds the dashboard row *DLQ replay*. Exit code: 0 ok, 1 something
failed, 2 aborted or bad arguments.

## 6. Verify

```bash
make audit                                  # reconciliation, including the DLQ terms
pnpm dlq-replay stats                       # the replayed class should be gone
```

On the dashboard:

- `ep_ch_sink_rows_inserted_total` rises by the replayed records. A replayed record that was in fact stored already is
  a second copy: invisible to a correct query (`FINAL`), removed by the next merge. Expected and harmless.
- *Replay success rate* shows replayed / selected for the last run.

If records came back to the DLQ, `stats` shows them again as new rows, and their DLQ records carry `replay.count`.

## Why replay is safe

- **Replaying a stored event changes nothing.** `events_raw` collapses copies of one `(tenant_id, event_id)` (same
  sorting key): replaying a record that was stored meanwhile, or replaying twice (`--include-replayed`), only adds a
  copy that `FINAL` hides and the merge removes (G3).
- **A crash mid-replay loses nothing.** Some rows are marked and some are not. Run the same command again and it
  replays the unmarked rest. A record that was produced but not marked yet (crash point
  `replay:after-produce-before-mark`) is produced a second time and is absorbed the same way. Proven by
  `tests/correctness/test/dlq-replay.e2e-spec.ts` and the crash matrix.
- **A replay does not refill the DLQ.** The pre-check skips records that would fail to parse again. Records that still
  fail (forced, or `PERMANENT_DB`) come back with `replay.count`, and the loop guard stops them after
  `DLQ_MAX_REPLAYS` rounds.
- **The run is bounded.** Rate limit `--rate`, and the run stops at the first Kafka or Postgres error (status
  `failed`) instead of hammering a dead dependency. A crashed run stays `running` in `dlq_replays`, so you can see it.

## Is a replayed event stored now? (ClickHouse)

```bash
make ch-client      # then, with the event's tenant and id from `pnpm dlq-replay show <id>`:
SELECT event_id, occurred_at, received_at, inserted_at, kafka_partition, kafka_offset
  FROM events_raw FINAL WHERE tenant_id = 'acme' AND event_id = '...';
```

`inserted_at` after the replay and `received_at` unchanged (the original server time) means the replay stored it.
Without `FINAL` you may see two rows until the merge: the copy and the original.

## The retired retry topics

`events.retry.{1,2,3}` were the Postgres sink's retry tiers. Nothing produces to them since S4-F9; `make
retire-pg-sink` checked their group (`sink-postgres-retry`) was drained before deleting it. kafka-init still creates
the topics for one more stage; Stage 5 removes them. If a tier still holds records from before the retirement, they
were also stored in ClickHouse from `events.raw` (sink-clickhouse read the source topic independently).

## If `dlq_meta` is missing rows

The sink publishes to `events.dlq` before it inserts into `dlq_meta`. If the insert failed, for example because the
database went down right after the publish, or if the table was lost, rebuild the index from the topic:

```bash
pnpm dlq-replay reindex                     # or --topic <dlq topic>
```

`reindex` scans the topic without a consumer group and without commits, and inserts the missing rows. Existing rows
are not touched (`ON CONFLICT` on the source record), and a DLQ duplicate never becomes a second row. A rebuilt row
starts unreplayed, because replay state is not in the topic. Replaying it again is harmless, and the `replay.count`
header still drives the loop guard.

## Configuration

| Env | Default | Meaning |
| --- | --- | --- |
| `DLQ_REPLAY_DATABASE_URL` / `DATABASE_URL` | `services/sink-clickhouse/.env` | Postgres with `dlq_meta` |
| `KAFKA_BROKERS` | `localhost:9092,9094,9096` | |
| `DLQ_TOPIC` | `events.dlq` | topic `reindex` scans |
| `DLQ_MAX_REPLAYS` | 3 | loop guard |
| `DLQ_REPLAY_RATE` | 100 | default `--rate` (records/s, 0 = unlimited) |
| `SCHEMA_REGISTRY_URL`, `SCHEMA_SUBJECT`, `SINK_ACCEPT_JSON` | as the sink | pre-check |
| `DLQ_REPLAY_TEXTFILE` | `infra/compose/textfile/dlq_replay.prom` | `off` = do not write |
| `DLQ_REPLAY_OPERATOR` | `$USER` | `dlq_replays.operator` |

## On Kubernetes (Stage 7)

The `make` targets above talk to the compose host ports. Against the k3d cluster (or the cloud, with its context) the
same checks are:

| Compose | Kubernetes |
| --- | --- |
| make audit / make dlq-replay (host tools) | run them on the host against port-forwards (`kubectl --context k3d-eventpulse -n ep-data port-forward svc/pgbouncer 6432`, `svc/clickhouse 8123`); Kafka: from a broker pod, `kubectl --context k3d-eventpulse -n ep-data exec eventpulse-combined-0 -c kafka -- /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic events.dlq --from-beginning --max-messages 5` |
| make ch-client | `kubectl --context k3d-eventpulse -n ep-data exec -it clickhouse-0 -- clickhouse-client` |

Logs of any service: `kubectl --context k3d-eventpulse -n ep-app logs deploy/<service> --tail 200`, or Loki `{service="<service>"}` in Grafana.
