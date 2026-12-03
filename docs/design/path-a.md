# Path A: aggregates from ClickHouse materialized views (S4-F7)

Path A computes the Stage 4 aggregates (count, sum, min and max of the numeric payload field, per tenant and type, over 1-minute and 1-hour tumbling windows and a 5-minute window sliding by 1 minute) **inside ClickHouse**, with materialized views over `events_raw`. It exists to be compared with Path B, the event-time processor (S4-F2 to S4-F6). [ADR 0013](../adr/0013-path-a-vs-path-b.md) decided that the dashboard trusts Path B; Path A is the comparison path.

```
sink-clickhouse --INSERT block--> events_raw --(trigger, per inserted block)--> agg_1m_mv --> agg_1m_mv_target (AggregatingMergeTree)
                                            \-----------------------------------> agg_1h_mv --> agg_1h_mv_target
query time:  -Merge per (tenant, type, window)          5m/1m sliding = the 1m states fanned out to 5 windows, then -Merge
```

DDL: [`clickhouse/migrations/0002_path_a.sql`](../../clickhouse/migrations/0002_path_a.sql). Queries: [`clickhouse/queries/path_a/`](../../clickhouse/queries/path_a). The oracle both paths are checked against: [`clickhouse/queries/reference/windows.sql`](../../clickhouse/queries/reference/windows.sql).

## How it works

- A materialized view is an **insert trigger**. Each block the raw sink inserts into `events_raw` is grouped by `(tenant_id, type, window_start)` into partial aggregate **states** (`countState`, `sumIfState`, ...), which go into the target table.
- The target is an `AggregatingMergeTree`. One window can have several state rows (one per insert that touched it) until background merges combine them. **Every read must `-Merge` grouped by the key** (`countMerge`, `sumIfMerge`, ...). Reading the state columns as values is always wrong.
- **Sliding windows are not stored.** States merge associatively, so a 5-minute window starting at `s` is the merge of the 1-minute states of `s, s+1m, ..., s+4m`. `path_a/sliding.sql` fans each 1m row out to the 5 windows that contain it (`arrayJoin`) and merges. The 5x state multiplier of a sliding window is paid at read time, over the small 1m table, instead of at write time.
- `value` / `has_value` come from the raw sink (`AGG_VALUE_FIELD`, `packages/windowing` `extractValue`). `cnt` counts every event, while `sum`, `min` and `max` cover only events with a numeric value. `min` and `max` are `NULL` for a window without one.

## What Path A gives you

| Property | Path A |
| --- | --- |
| Freshness | Aggregates are queryable as soon as the raw insert is acknowledged. There is no extra hop. |
| Late data | **Always accepted.** A late event, however late, updates its window. There is no watermark, no allowed lateness and no side output. |
| Finality | **None.** A window is never "closed". Any old window can change when an old event arrives. |
| Out-of-order arrival | Irrelevant: counting is additive. |
| Code | Two `CREATE MATERIALIZED VIEW` statements and three queries. Nothing to operate. |

## What Path A does not do

1. **It double counts an event that reaches `events_raw` twice in different batches**, such as a client re-send that passed the API, a DLQ replay, or an offset reset (backfill). The view sees every inserted **block**, before `ReplacingMergeTree` collapses the copies in `events_raw`. The reference (`FINAL`) counts the event once and Path A counts it twice, forever. A view cannot deduplicate: it never sees the merged table. Asserted by `tests/stream/test/path-a.e2e-spec.ts` ("RE-SENT in another batch").
2. **A batch retried with the same dedup token must not be counted twice, but by default it is.** ClickHouse drops the retried block from `events_raw` and still runs the views on it. Measured on 25.8: a retried batch of 2 events gave `cnt = 4`. The fix needs both of these:
   - `deduplicate_blocks_in_dependent_materialized_views = 1` on the insert. `packages/clickhouse` `insertBatch` sets it whenever it sends a dedup token, so the raw sink always does.
   - `non_replicated_deduplication_window` on each target table (in `0002`).

   The view's dedup id is derived from the **source insert**, not from the aggregated content. So two different batches that happen to aggregate to identical rows are both kept. Both cases are asserted ("RETRIED with the same dedup token", "two different batches that aggregate to identical rows").
3. **It only sees inserts made after the view exists.** Older rows need a one-off backfill: `make path-a-backfill`. The backfill copies the `events_raw` rows whose `inserted_at` is before the view's creation time, records itself in `path_a_backfills`, and refuses a second run, because a second copy would double every backfilled window. Rows inserted in the very instant the view was created may be missed or counted twice, so run it before traffic. **Never "backfill" Path A by re-inserting into `events_raw`**: that is point 1.
4. **No per-tenant limits, no lateness policy, no versioned output.** The processor (Path B) adds these.

## Checking it

```bash
make agg-compare ARGS="compare --tenant T --from 2026-11-28T10:00 --to 2026-11-28T11:00 --window 5m"   # reference vs path-a
make agg-compare ARGS="compare --tenant T --from ... --to ... --window 1h --json"                       # machine-readable
make stream                                                                                             # the e2e suite
```

`agg-compare` exits 0 when both sources are equal for every window, 1 when one differs (missing, extra, or a different count / sum / min / max), 2 on a ClickHouse error or a source that is not available yet (`path-b` until S4-F6), and 64 on bad usage. Path A's query cost is visible in `system.query_log` (`clickhouse/queries/diagnostics/query-cost.sql`).

## Known edges for the experiments

- **W3 (late events):** Path A and Path B will disagree on closed windows. Path A includes everything, while Path B drops events beyond its lateness into a side output. That disagreement is the expected result, not a bug.
- **W8 (duplicates):** Path A over-counts by exactly the number of re-sent events that reached raw in other batches.
- **W12 (reprocessing):** resetting the raw sink's offsets re-inserts history in new batches, so Path A doubles it. Path A is not safe to reprocess. Its fix would be a rebuild: truncate the targets, then backfill from `events_raw FINAL`.
