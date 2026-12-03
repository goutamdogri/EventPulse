# ADR 0013: Path B (the event-time processor) is authoritative for the dashboard; Path A stays a comparison path

- **Status:** Accepted for Stage 4. To revisit with the numbers of experiments W3 (late events) and W8 (duplicates), and if the processor's operational cost shows.
- **Date:** 2026-12-03
- **Author:** Goutam Dogri
- **Stage:** 4 (Stream Processing and Analytics), requirement S4-F10 (the PRD's "Path A vs Path B" decision)
- **Affects:** `services/query-api` (default `source`), `docs/delivery-guarantees.md` (G11 to G18 are about Path B), `docs/design/path-a.md`, `docs/design/processor.md`

## Context

Stage 4 built the dashboard's aggregates twice, on purpose, so the two could be compared:

- **Path A** (S4-F7): ClickHouse materialized views on `events_raw` into `AggregatingMergeTree` targets (`agg_1m_mv_target`, `agg_1h_mv_target`). The 5 m sliding window is merged from the 1 m states at query time.
- **Path B** (S4-F2 to S4-F6): the event-time processor. Windows by `occurred_at`, a watermark with allowed lateness, a side output for events beyond it, dedup of input events, deterministic versioned output into `ReplacingMergeTree(version)` tables (`agg_1m`, `agg_1h`, `agg_5m_s1m`), and checkpoints.

The query API (S4-F8) serves both (`source=processor`, the default, and `source=mv`). This ADR decides which one the dashboard trusts, from the data the tests and the bench produced.

## The evidence

| Property | Path A (views) | Path B (processor) | Evidence |
| --- | --- | --- | --- |
| Equals the SQL reference on clean data | yes, exactly | yes, exactly | `tests/stream/test/path-a.e2e-spec.ts`, `golden.e2e-spec.ts` (G11) |
| An event stored twice (client resend past the API, DLQ replay, offset reset of the raw sink) | **counted twice, forever**: a view sees inserted blocks, never the merged table | counted once (processor dedup, G16) | `path-a.e2e-spec.ts` "RE-SENT in another batch"; `tests/stream/test/duplicates.e2e-spec.ts` "10% re-produced: Path B equals the reference, Path A over-counts by exactly the duplicates" |
| A retried raw batch (same dedup token) | counted once (`deduplicate_blocks_in_dependent_materialized_views`) | counted once | `path-a.e2e-spec.ts`, `agg-sink.e2e-spec.ts` |
| Late events | always added to their old window, however late; no notion of "late" | within `ALLOWED_LATENESS_MS` (2 min): re-emitted with a higher version; beyond: side output (`late_events`), not counted (G12, G13) | `path-a.e2e-spec.ts` "a late event ... updates its old window"; `late.e2e-spec.ts` |
| Finality | none: a window can change at any time | `is_final` once the watermark passes the end, immutable after `end + lateness` (G12) | `emission.e2e-spec.ts` |
| Reprocessing / backfill | unsafe: re-inserting history doubles it; the fix is truncate + rebuild from `events_raw FINAL` | safe: same key and version, replaced (G16); `make processor-backfill` | `replay.e2e-spec.ts`, `backfill.e2e-spec.ts` |
| Crash safety | inherits the raw sink's (G2) | restart equivalence at every crash point (G14), atomic checkpoints (G15) | `recovery.e2e-spec.ts`, crash matrix |
| Freshness, p50 / p99 (S4-F8 prober, 60 s run of 2026-12-03, embedded in G18) | 1.12 s / 1.37 s | 2.06 s / 2.28 s (early updates every 1 s) | `docs/generated/freshness.json` |
| Query cost, 100M raw rows, heaviest tenant (step 8 bench, `docs/generated/query-bench.json`, p50 / p95) | 1m 24 h: 133.9 / 146.7 ms; 1h 30 d: 55.5 / 59.0 ms; 5m sliding 24 h: 147.6 / 159.0 ms | 1m 24 h: 112.4 / 143.0 ms; 1h 30 d: 60.6 / 66.7 ms; 5m sliding 24 h: 106.5 / 118.0 ms | both inside the 200 ms target; Path A reads about 6x (1m) and 4x (sliding) more rows |
| Code and operations | two views and two tables, no service | a service with state, checkpoints in Postgres, a side output, an agg sink role, a backfill tool, runbooks | `services/processor`, `docs/runbooks/processor-recovery.md`, `backfill.md` |

## Options

1. **Path B authoritative** (the query API's default `source=processor`), Path A kept as an independent cross-check (`source=mv`, `agg-compare`, audit check M).
2. **Path A authoritative**, Path B dropped: no service to run, about 0.9 s fresher, but wrong under any duplicate that reaches raw, no finality, and unsafe to reprocess.
3. **Hybrid:** Path A for early / approximate values of open windows, Path B for windows that are final. Freshness for the newest minute, correctness for the rest.

## Decision

**Option 1.** The dashboard reads Path B. The query API's default stays `source=processor`; `final_only=true` gives only final windows.

- Correctness decides. A duplicate that reaches `events_raw` is not rare in this system: it happens whenever API dedup is bypassed (its window, Redis down with the open policy), on every DLQ replay of an event that was stored meanwhile, and on any raw-sink offset reset. Path A counts each of those twice forever, and nothing downstream can see it. Path B counts them once.
- Late data needs a policy the dashboard can explain: "final after the window end + 2 min, then fixed; later events are quarantined and can be backfilled". Path A changes old windows silently.
- The costs Path B adds were paid in steps 3 to 7, and they are tested (G11 to G16, the crash matrix).
- Freshness: Path B meets the 5 s target with room (p99 2.3 s). The 0.9 s Path A gains does not pay for the over-counts.
- Query cost is a tie inside the 200 ms target (Path B is faster on the 1 m and sliding windows, Path A on 1 h).

Option 3 was rejected for now: it doubles the read path, and a dashboard that switches sources per window shows a jump when a window turns final (Path A's value with duplicates, then Path B's without). Revisit it only if a sub-second "live" view is asked for.

**Path A stays**, as a comparison path with no claims of its own: `source=mv` in the query API, `agg-compare` and the audit's check M use it, and it is the baseline for W3 and W8. Its known weaknesses are written in `docs/design/path-a.md` and in "Not guaranteed".

## Consequences

- `docs/delivery-guarantees.md`: the analytics claims G11 to G18 are about Path B; Path A is in "Not guaranteed".
- `services/query-api`: no change (the default was already `source=processor`); `docs/api-contract.md` says why.
- Operations: the processor is on the critical path of the dashboard. A stopped processor freezes the dashboard's newest windows (freshness alert `ep_freshness_seconds{path="processor"}`, runbook `processor-recovery.md`), while raw and Path A keep flowing.
- Experiments: W3 and W8 measure the disagreement between the two paths; their numbers are appended here when they exist.

## Experiment results

*(Appended after W3 and W8.)*
