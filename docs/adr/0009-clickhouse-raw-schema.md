# ADR 0009: ClickHouse `events_raw`: ordering key, partitioning and column types

- **Status:** Accepted as a hypothesis (to be confirmed or replaced with numbers from W1, W5, W7 and W10)
- **Date:** 2026-11-28
- **Author:** Goutam Dogri
- **Stage:** 4 (Stream Processing and Analytics), requirement S4-F1
- **Affects:** `clickhouse/migrations/0001_events_raw.sql`, `services/sink-clickhouse`, later `services/query-api` and the Path A materialized views

## Context

From Stage 4 on, raw events go to ClickHouse (`events_raw`, written by consumer group `sink-clickhouse`). They feed the Path A materialized views (S4-F7), the SQL reference that the processor's golden tests compare against (S4-F2), the query API's raw lookups (S4-F8), and ad hoc analysis. Postgres keeps only metadata once S4-F9 retires its events sink.

In a MergeTree table, the `ORDER BY` key defines the sparse primary index (one mark per granule of about 8192 rows). Choosing it is the main performance decision. The PRD says to design it from the queries, not to guess it. These are the queries we know of, all **tenant-scoped**:

| Query | Filter |
| --- | --- |
| Dashboard aggregates, SQL reference over raw | `tenant_id`, `type` (one or several), `occurred_at` range |
| Top types over a day | `tenant_id`, `occurred_at` range, grouped by `type` |
| Raw event list (query API) | `tenant_id`, optional `type`, `occurred_at` range, ordered by `(occurred_at, event_id)` |
| Point lookup | `tenant_id`, `event_id` |

## Decision

```sql
ENGINE = ReplacingMergeTree(inserted_at)
PARTITION BY toYYYYMMDD(occurred_at)
ORDER BY (tenant_id, type, occurred_at, event_id)
SETTINGS non_replicated_deduplication_window = 1000
```

| Column | Type | Why |
| --- | --- | --- |
| `tenant_id`, `type` | `LowCardinality(String)` | Few distinct values compared with rows: dictionary encoding, small and fast to filter. W5 tests what happens when that stops being true. |
| `event_id` | `UUID` | 16 bytes instead of 36. Last in the key, so the copies of one event sort next to each other (ADR 0010). |
| `occurred_at`, `received_at` | `DateTime64(3, 'UTC')` | Millisecond event time and receipt time, always UTC. The sink converts an input with an offset. |
| `value`, `has_value` | `Float64`, `UInt8` | The numeric payload field (`AGG_VALUE_FIELD`), extracted by the same function the processor uses (`packages/windowing`), so the SQL reference and Path B agree. `has_value = 0` means the event is counted, but not in sum, min or max. |
| `payload` | `String CODEC(ZSTD(3))` | The tenant JSON, rarely read and very compressible. |
| `source` | `LowCardinality(Nullable(String))` | Avro v2 field. |
| `kafka_partition`, `kafka_offset` | `UInt16`, `UInt64` | Where the row came from (audit, backfill, dedup debugging). |
| `inserted_at` | `DateTime64(3, 'UTC') DEFAULT now64(3)` | Version column of the `ReplacingMergeTree`, and insert time for lag analysis. |

## Reasons

1. **Tenant first.** Every query is tenant-scoped (S4-F8 enforces it), so the index prunes to one tenant's range before anything else.
2. **Type second, time third.** Most dashboard queries pin a type and a time range. With `(tenant, type, occurred_at)` that is one contiguous range per type. The cost: a time-range query over *all* types of a tenant reads one range per type instead of one range, which is cheap while a tenant has few types. With `(tenant, occurred_at, type)`, a single-type query would read every type's rows in the range. W7 measures both orders.
3. **Partition by day, for lifecycle.** Dropping a day of old data is a metadata operation, and a time filter skips whole partitions. A day is coarse enough to keep the part count low at our rates. Partitions are not the performance tool: the ordering key is. Late data lands in old partitions and creates small parts there (W10).
4. **`event_id` at the end of the key** gives duplicates of an event the same sorting key, which `ReplacingMergeTree` needs to collapse them (ADR 0010). It also makes the raw list's `(occurred_at, event_id)` order a prefix-friendly sort within a type.

## Consequences

- A point lookup by `event_id` alone cannot use the index (it would scan). The query API always has the tenant (from the API key), which narrows the scan to that tenant's range. W1 measures how slow this still is, because it is a case where Postgres wins.
- A query that does not filter on `tenant_id` scans the whole table. That is deliberate: no such query should exist (W7 shows what it costs).
- Changing the ordering key later means a new table plus a backfill (`INSERT ... SELECT`), or a projection. It cannot be changed in place.
- These choices are **hypotheses**. W1, W5, W7 and W10 will confirm or replace them, and this ADR will be updated with the measured `read_rows`, latency and part counts.
