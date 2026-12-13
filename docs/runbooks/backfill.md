# Runbook: backfill or reprocess Path B (S4-F6)

**When:**

- Path B rows of a range are wrong or missing: a bad processor deploy, a sink outage that dead-lettered records, rows deleted by mistake.
- `make agg-compare-all TENANT=<t> FROM=<iso> TO=<iso>` says `SOME DIFFERENT` for a settled range.
- A processor fix should be applied to past windows (for example a corrected value field).

**Why it is safe:** the processor's output is idempotent by construction. Every record has a deterministic key (`tenant|type|window|window_start|src_partition`) and version (`2 × contributions + is_final`), and the agg sink **replaces** rows by version (`ReplacingMergeTree(version)`). Reprocessing the same events produces the same keys, versions and numbers, and the rows replace themselves. Nothing is added twice. See [docs/design/processor.md](../design/processor.md), "Idempotent emission".

> **Never "backfill" Path A by re-inserting rows into `events_raw`.** The Path A materialized views **add** every inserted block. Re-inserted rows are counted again (raw `FINAL` collapses them, the views do not). Path A has its own one-off tool (`make path-a-backfill`) for rows that predate the views, and nothing else.

## 1. Look

```bash
make agg-compare-all TENANT=acme FROM=2026-11-28T10:00 TO=2026-11-28T11:00      # reference vs path-b, every window spec
make agg-compare ARGS="compare --tenant acme --from 2026-11-28T10:00 --to 2026-11-28T11:00 --window 1m --right path-b"
make proc-stats                                                                  # is the live processor healthy and caught up?
```

| What compare shows | Likely cause | Do |
| --- | --- | --- |
| `missing in path-b` for whole windows | rows lost, or the agg sink dead-lettered them (`ep_ch_sink_dlq_total{role="agg"}`) | fix the cause, then 2 |
| `value` diffs, Path B **higher** | duplicates counted twice: is `PROCESSOR_DEDUP=false`? A copy past the horizon shows in `late_events` with `possible_duplicate = 1` and was **not** counted | check the env, then 2 |
| `value` diffs, Path B **lower** | events that were late beyond the lateness (in `late_events`) or refused by the key bound (`state_limit`) | expected by policy; a backfill gives the same answer unless the policy changes |
| differences only in open windows | not settled yet: compare again later | nothing |

## 2. Backfill a range

```bash
make processor-backfill FROM=2026-11-28T10:00 TO=2026-11-28T11:00 ARGS=--dry-run   # the plan and the env it will use
make processor-backfill FROM=2026-11-28T10:00 TO=2026-11-28T11:00
```

What it does (`tools/processor-reset`):

1. It refuses a range that is not settled: `TO + largest window + ALLOWED_LATENESS_MS + OUT_OF_ORDERNESS_MS` must be in the past (`--force` overrides; its windows may still change afterwards, and the live processor's later versions win anyway).
2. It starts a **temporary processor** in its own group `processor-backfill-<from>-<to>-<ts>`, next to the live one, which keeps running. Every partition starts at the first record produced at or after `FROM − (largest window + lateness + out-of-orderness)`, so the windows that straddle `FROM` and the watermark are rebuilt before the range begins.
3. It publishes **only** records of windows whose start is in `[FROM, TO)` (finals and late updates; no early records) to `aggregates.out`, plus side output for events in the range.
4. It exits once its watermark passes `TO + largest window + lateness`, or, when the stream is quiet, after a flush to exactly that watermark. Then it deletes its consumer group.

The live processor and the agg sink need no change. While it runs, the agg sink's lag grows by the backfill's records and recovers on its own (`ep_ch_sink_consumer_lag{role="agg"}`).

**Limits (v1):**

- The source must still hold the range: `events.raw` keeps 24 h (`retention.ms`). Older ranges cannot be backfilled from Kafka. Re-ingest them through the API instead.
- Start positions come from Kafka record timestamps (produce time), not event time. An event produced long after its event time was late for the live processor too, and the backfill classifies it the same way unless it starts earlier: add `ARGS="--margin-ms 3600000"`.
- With several source partitions, which events count as late depends on how partitions interleave (docs/design/processor.md, "Determinism and the cross-partition caveat"). A backfill can therefore count a few events that the live run sent to the side output. Its rows then carry a higher version and replace the live ones, which is closer to the reference, never a double count.

## 3. Full reprocess

v1 keeps state only in memory and rebuilds every assigned partition from the earliest offset. **Restarting the processor reprocesses the whole retained log**, and the output replaces itself:

```bash
make down && make up     # or restart only the processor (scripts/down.sh / up.sh)
```

Step 7 (checkpoints) adds `processor-reset reset`, which deletes the processor's checkpoint rows to force the same thing.

## 4. Verify

```bash
make agg-compare-all TENANT=acme FROM=2026-11-28T10:00 TO=2026-11-28T11:00     # ALL EQUAL
make agg-compare-all TENANT=acme FROM=2026-11-28T10:00 TO=2026-11-28T11:00 ARGS="--form argmax"
```

`ep_ch_sink_agg_rows_by_kind_total{kind="final"}` rose by about the number of windows in the range. Plain row counts of `agg_*` rose too (versions not merged yet). **Correct reads always use `FINAL` or `argMax`**, so that growth is never visible in a number.

## On Kubernetes (Stage 7)

The `make` targets above talk to the compose host ports. Against the k3d cluster (or the cloud, with its context) the
same checks are:

| Compose | Kubernetes |
| --- | --- |
| make up / make down (the processor) | `kubectl --context k3d-eventpulse -n ep-app scale deploy/processor --replicas=0` (stop), `--replicas=1` (start) |
| make proc-stats | `kubectl --context k3d-eventpulse -n ep-app port-forward deploy/processor 8040` then `curl localhost:8040/debug/stats` |
| make agg-compare / processor-backfill (host tools) | run them on the host against port-forwards: `kubectl --context k3d-eventpulse -n ep-data port-forward svc/clickhouse 8123` and `svc/pgbouncer 6432` |

Logs of any service: `kubectl --context k3d-eventpulse -n ep-app logs deploy/<service> --tail 200`, or Loki `{service="<service>"}` in Grafana.
