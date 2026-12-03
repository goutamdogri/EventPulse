# audit (S2-F7, extended for S3-F3, moved to ClickHouse in S4-F9)

One command that reconciles a load run across the whole pipeline: **requests sent (k6) vs acknowledged (202) vs the API's acked counter vs new Kafka records vs events in ClickHouse `events_raw`**, plus every record the sink committed accounted for, duplicates, DLQ, retention, lag, and (S4-F9) the processor's aggregates against the SQL reference.

```bash
make up                                         # whole pipeline, one command
make audit RATE=500 DURATION=30s                # load + audit (= scripts/audit.sh run)
make audit RATE=500 RESEND=0.1                  # resend 10% of accepted events with the same Idempotency-Key
make audit AGG=off                              # without check M (no processor running)
scripts/audit.sh run -- <your command>          # audit around any command (gets RUN_ID, SUMMARY_PATH, API_KEY)
scripts/audit.sh start [RUN_ID] / end <RUN_ID>  # the two halves, e.g. to rerun "end" after a drain
make down
```

How it works:
- **Deltas, not resets.**
  - `start` snapshots the Kafka end and start offsets of `events.raw` and `events.dlq`, and the committed offsets of `sink-clickhouse`.
  - It also records `events_raw` row counts (under `FINAL` and as stored), the `dlq_meta` and outbox counts (Postgres), and the `/debug/stats` of the API and the sink (`:8030`).
  - `end` takes the same snapshot after waiting for the group to drain (`AUDIT_DRAIN_TIMEOUT_S`, 120 s). Runs can follow each other with no reset.
- **Run-scoped event ids.** `loadtests/k6/stage-2/ingest-kafka.js` makes every `event_id` start with the 8-hex run id, so the run's events are counted exactly (`startsWith(toString(event_id), '<run>-')` under `FINAL`), and DLQ records of the run are recognized by their event id.
- **The committed range, read back (check J).** Every record the group committed between the two snapshots is read again from `events.raw` and decoded the way the sink decodes it. It is then looked up:
  - by `(tenant_id, event_id)` in `events_raw FINAL`;
  - by source partition and offset in `dlq_meta`.

  The answer does not depend on when ClickHouse merges copies: a key is either stored or not.
- **Read-only.** It never writes to Kafka, ClickHouse or Postgres.

Checks (rules in `src/checks.ts`; unit tests in `src/checks.spec.ts`). **Accepted** = distinct events that got a 202 (k6 `unique_202`). A resend with the same key gets the original result (replayed 202) and is not a second event.

| | Rule | If violated |
| --- | --- | --- |
| A | sent ≥ 202s (k6) | harness bug, **critical** |
| B | 202s == Δ API `acked` counter + Δ replayed 202s (API not restarted) | lost responses / other traffic / counting bug, **critical** |
| C | Δ Kafka end offsets ≥ accepted | **acknowledged but not in the log**, critical |
| D | Δ Kafka end offsets − accepted | extra copies in the log (resends past API dedup, failed batches, injected records): reported |
| E | distinct run events under `FINAL` == accepted − DLQ'd run events | below, once drained: **acknowledged but missing from ClickHouse**, critical. Below while not drained: "not final". Above: 503 but stored, reported |
| F | sink processes: rows written, dead letters, rows dropped by their batch token | reported (a restarted sink resets its counters: best effort) |
| G | duplicates absorbed, by layer: extra copies in the committed log (conflicting content counted), rows dropped by token, the run's copies not merged yet | reported, never hidden |
| H | log start offset moved | retention deleted data: reported |
| I | group lag at the end == 0 | NOT DRAINED |
| J | **unexplained difference**: committed = first copies stored + extra copies + dead-lettered + missing, and missing == 0 | drained and missing > 0: **critical** (committed but neither stored nor dead-lettered), with a sample. Not drained: finding. Range not readable (retention, `AUDIT_SCAN_MAX`): skipped |
| K | API idempotency: new, replayed, 409, 422, fail_open, fail_closed | reported; any fail_open / fail_closed is a finding (Redis degraded) |
| L | outbox lag at the end | a row older than 60 s is a finding |
| M | Path B (`agg_1m`, `agg_1h`, `agg_5m_s1m`) == the SQL reference over `events_raw`, for the run's tenants and hours, polled up to `AUDIT_AGG_TIMEOUT_S` | finding (processor behind or stopped, or a Path B bug: `make agg-compare-all`) |

Exit code: **0** reconciled, **1** a critical check failed, **2** not drained. Files: `loadtests/results/<RUN_ID>/` (`audit-start.json`, `audit-end.json`, `k6-summary.json`, `audit-result.json`, `audit-report.txt`).

Limits to keep in mind:
- B, D and M assume this run is the only traffic for its tenant during the audit window (M compares whole hours of the tenant).
- M compares Path B with ALL stored events. Events the processor dropped as too late (beyond `ALLOWED_LATENESS_MS`, sent to `events.late`) are in the reference but not in Path B by design, so a run with very late events, or hours the processor did not run for, shows as different. `make agg-compare-all` lists the windows.
- Sink counters reset when the sink restarts; the audit notices (uptime) and marks F and G best-effort. C, E and J decide loss (Kafka offsets, ClickHouse, the log), never the counters.
- Stage 3's sink-side duplicate split (reprocessed / redelivered / unknown) is gone with the Postgres sink. ClickHouse answers an insert of a copy exactly like a new one, so G counts copies from the log instead.

Config (env): `AUDIT_TOPIC`, `AUDIT_DLQ_TOPIC`, `AUDIT_GROUP` (default `sink-clickhouse`), `AUDIT_DATABASE_URL` (default: `DATABASE_URL`, else `services/sink-clickhouse/.env`), `CLICKHOUSE_*` (default: `services/sink-clickhouse/.env`), `SCHEMA_REGISTRY_URL`, `API_STATS_URL`, `SINK_STATS_URLS` (default `http://localhost:8030/debug/stats`), `AUDIT_DRAIN_TIMEOUT_S`, `AUDIT_SCAN_MAX` (2,000,000), `AUDIT_AGG` (`on` / `off`), `AUDIT_AGG_TIMEOUT_S` (90), `AUDIT_AGG_WINDOWS` (`1m,1h,5m_s1m`), `AUDIT_RESULTS_DIR`, `KAFKA_BROKERS`. For k6: `RATE`, `DURATION`, `BASE_URL`, `API_KEY` (default: first key in `services/ingest-api/.env`), `PAYLOAD_BYTES`, `RETRY_503_FRACTION`, `IDEM_HEADER` (default true), `RESEND_FRACTION`.
