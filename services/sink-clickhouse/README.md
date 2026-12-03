# sink-clickhouse

Stage 4. One process, with roles chosen by `SINK_ROLES` (default `raw,late,agg`). Each role is its own consumer group, and they share the batching, dedup tokens, retries, bisect and DLQ described below:

| Role | Requirement | Group | Topic | Table |
| --- | --- | --- | --- | --- |
| `raw` | S4-F1 | `sink-clickhouse` | `events.raw` | `events_raw` |
| `late` | S4-F3 | `sink-clickhouse-late` | `events.late` (the processor's side output, Avro `events.late-value`) | `late_events` |
| `agg` | S4-F6 | `sink-clickhouse-agg` | `aggregates.out` (the processor's output, Avro `aggregates.out-value`) | `agg_1m`, `agg_1h`, `agg_5m_s1m` by the record's window (`AGG_TABLES`) |

The `raw-sink:*` crash points belong to the raw role, `agg-sink:after-insert-before-commit` and `agg-sink:after-commit` to the agg role.

**Role `agg` replaces, never adds.** Each record is one row of a `ReplacingMergeTree(version)` table, keyed like the record. A batch is split per table, one insert each, with the batch token suffixed by the table (`<token>#agg_1m`). Retried batches, re-emitted windows (replay, backfill) and stale versions all end with the highest version per key. Reads must use `FINAL` or `argMax` (`clickhouse/queries/path_b/`). Extra metrics: `ep_ch_sink_agg_rows_by_kind_total{kind,table}` and `ep_ch_sink_agg_visibility_lag_seconds{table}` (insert acked minus the row's `max_received_at`). See [docs/runbooks/backfill.md](../../docs/runbooks/backfill.md).

```
events.raw --(group sink-clickhouse)--> per-partition buffer --(rows | bytes | time)--> INSERT events_raw (dedup token) --> commit offset
                                              |
                                              +-- poison --> events.dlq + dlq_meta
```

## Run

```bash
cp .env.example .env            # DATABASE_URL (dlq_meta), CLICKHOUSE_PASSWORD (infra/compose/.env)
make ch-up && make ch-migrate   # from the repo root
make sink-ch-start              # foreground, :8030
make sink-ch-stats              # buffers, last token, errors, dedup hits, lag
```

`make up` starts it with the rest of the pipeline when `.env` exists.

## How it stays correct

| Situation | What happens |
| --- | --- |
| Normal | Each partition buffers records. A flush is due at `CH_BATCH_MAX_ROWS` rows, `CH_BATCH_MAX_BYTES` bytes, or after `CH_FLUSH_INTERVAL_MS`, whichever comes first. The batch is inserted with the token `<topic>@<topicId>:<partition>:<first>-<last>`, and **then** offset `last + 1` is committed. The Kafka topic id makes the token unique to this incarnation of the topic: after a delete and recreate, offsets restart at 0, and the old tokens must not match. |
| Crash before the commit | The records are re-read from the committed offset and cut into the same batches, so the re-insert carries the same token and ClickHouse drops it. A batch cut by the time trigger may be re-cut differently, and its copies are collapsed by `ReplacingMergeTree` (exact under `FINAL`). ADR 0010. |
| ClickHouse down, slow or refusing | The partition is paused. The **same** batch (same rows, same token) is retried with backoff and jitter, forever. Lag grows, ingest is unaffected, nothing is dead-lettered. `/readyz` turns 503 after `CH_UNHEALTHY_AFTER_MS`. |
| Schema or credentials wrong | Blocks like an outage (the data is fine). See the runbook, section 4. |
| Poison record (undecodable or invalid) | `events.dlq` + `dlq_meta`, acknowledged before the insert. The partition keeps flowing. |
| ClickHouse rejects a row as data | The batch is bisected (deterministic sub-tokens) until the row is found. That row is dead-lettered (`PERMANENT_DB`), the rest is stored. |
| Rebalance | A revoked partition's buffer is dropped (not committed). The next owner re-reads it. |
| SIGTERM | Flush everything buffered, commit, leave the group. |

The value columns: `value` / `has_value` come from `AGG_VALUE_FIELD` (default `value`) through `packages/windowing` `extractValue`, the same function the processor uses. Only a finite JSON number counts.

## Endpoints

`/healthz`, `/readyz`, `/metrics` (`ep_ch_sink_*`), `/debug/stats` (add `?fresh=1` to re-read dedup hits from `system.query_log` now), `/debug/faults` (with `DEBUG_FAULTS=true`).

Crash points: `raw-sink:after-fetch`, `raw-sink:before-insert`, `raw-sink:after-insert-before-commit`, `raw-sink:after-commit` (`packages/fault-injector`, crash matrix in `tests/correctness`).

## Tests

```bash
pnpm test                       # unit: buffer cuts and tokens, row mapping, writer (DLQ, bisect, blocking), config
make test-e2e-ch                # e2e against Kafka, ClickHouse eventpulse_test, Postgres test DB, Toxiproxy "ch"
```

The e2e suite covers: full mapping of 10k events; time-triggered flush; a retried, already-stored batch dropped by its token; a re-send in another batch shape (copies until a merge, exact under `FINAL` / after `OPTIMIZE`); poison to the DLQ; a ClickHouse outage (pause, lag, 503, drain, nothing lost); SIGTERM flush; and a crash at every `raw-sink:*` point (nothing lost, nothing stored twice, not even before a merge).

Docs: [ADR 0009](../../docs/adr/0009-clickhouse-raw-schema.md) (schema), [ADR 0010](../../docs/adr/0010-clickhouse-dedup.md) (dedup), [runbook](../../docs/runbooks/clickhouse-sink-lag.md).
