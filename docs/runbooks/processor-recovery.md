# Runbook: processor recovery and checkpoints (S4-F5)

**When:**

- The processor restarts slowly, or `/readyz` (:8040) stays 503 after a restart.
- `ep_processor_checkpoints_total{outcome="error"}` or `{outcome="fenced"}` is rising, or `ep_processor_checkpoint_duration_seconds` p99 climbs.
- The processor exits with `FATAL` in its log: a corrupt checkpoint, or a refused config change.
- You changed `PROCESSOR_WINDOWS`, `ALLOWED_LATENESS_MS` or `AGG_VALUE_FIELD`.

**How it works (short):** per partition, every `CHECKPOINT_INTERVAL_MS` (5 s), the processor writes its state blob (`processor_state`) and the offset it reflects (`processor_checkpoint`) in **one** Postgres transaction, fenced on the previous `checkpoint_id`. On assignment it restores the pair and resumes at that offset. Kafka group offsets are for lag only. Details: [docs/design/processor.md](../design/processor.md), "Checkpoint protocol". Decision: [ADR 0012](../adr/0012-checkpoint-store-postgres.md).

## 1. Look

```bash
make processor-checkpoints        # per partition: checkpoint id, offset, watermark, idle, owner, age, size; INCONSISTENT if the pair differs
make proc-stats                   # per partition: checkpoint {id, count, lastAt, lastError, fenced, restoredFrom, recovery}
curl -s localhost:8040/metrics | grep -E 'ep_processor_(checkpoints_total|checkpoint_duration|checkpoint_size|restore_total|recovery_duration|replayed_events|restoring)'
```

| Signal | Meaning | Go to |
| --- | --- | --- |
| `restore_total{outcome="restored"}` per assigned partition, `recovery_duration_seconds` small | normal restart | nothing |
| `restoring_partitions` > 0 for long, `/readyz` 503 | Postgres slow or down during assignment | 2 |
| `checkpoints_total{outcome="error"}` rising, `lastError` in proc-stats | Postgres down or refusing writes in steady state: processing goes on, the replay after a crash grows | 2 |
| `checkpoints_total{outcome="fenced"}` > 0, log `FENCED` | another instance owns the partition now (a zombie after a rebalance, or two deployments with the same `PROCESSOR_ID`) | 3 |
| exit 1, `FATAL ... another window config` | `ON_CONFIG_CHANGE=refuse` met a checkpoint written under other windows / lateness / value field | 4 |
| exit 1, `FATAL ... checkpoint_id X vs state Y`, or `corrupt checkpoint body` | the pair of rows disagrees (should be impossible: one transaction) | 5 |
| log `checkpoint offset ... is below the log start` | retention deleted records that were never processed | 6 |

## 2. Postgres down or slow

- **At assignment,** a partition cannot be restored without its checkpoint. The processor exits 1, to be restarted by its supervisor, and does not run from a guessed position. Bring Postgres back (`docker ps --filter name=ep-postgres`) and restart the processor. Nothing is lost: the source records are in Kafka.
- **In steady state,** checkpoints fail and are retried on every tick. Merging and emission continue. The cost is a longer replay after a crash, and staler shared watermarks in a multi-instance group.
- Slow checkpoints (`checkpoint_duration_seconds`): check `ep_processor_checkpoint_size_bytes`. A blob past ~10–50 MB per partition is the limit named in ADR 0012. Lower the state (key cardinality, `PROCESSOR_MAX_KEYS_PER_PARTITION`, a smaller lateness), or raise `CHECKPOINT_INTERVAL_MS`, which means more replay.

## 3. Fenced partitions

A fenced lane stops processing that partition and pauses it. The instance that holds the newer checkpoint carries on.

```bash
make processor-checkpoints        # the owner column shows who wrote last (host:pid:start)
```

- **After a rebalance** this is the intended outcome: the zombie stops. Restart the zombie instance (or let its session time out) so that its assignment is cleaned up.
- **Two deployments with the same `PROCESSOR_ID`** fence each other back and forth. Give each logical processor its own id. The backfill tool already runs without checkpoints.

## 4. A refused config change (windows, lateness, value field)

The checkpoint describes windows that no longer exist under the new config. Restoring it would mix two definitions, so the processor refuses. Choose:

| Goal | Do |
| --- | --- |
| Roll back the config | restore the old env and restart |
| Adopt the new config from now on, rebuilding the state from the retained log | stop the processor, `make processor-reset` (deletes its checkpoints), start it: every partition rebuilds from `PROCESSOR_START` (earliest). Path B replaces itself (same keys, new numbers where the definition changed) |
| Same, without deleting first | set `ON_CONFIG_CHANGE=reset` for one start, then remove it |
| Recompute a past range under the new config | after the restart, `make processor-backfill FROM=.. TO=..` ([backfill.md](backfill.md)) |

Windows of a spec that was **removed** stay in their Path B table at their last version. Delete them there if they should go.

## 5. A corrupt checkpoint

Both rows are written in one transaction, so a mismatch means manual edits, a restore of only one table, or a bug.

```bash
make processor-checkpoints ARGS=--json > /tmp/checkpoints-before-reset.json   # keep the evidence
```

Then stop the processor and `make processor-reset`, and start it. It rebuilds from the earliest retained offset, which is correct as long as retention still holds the data (see 6). Open an issue with the saved rows.

## 6. Retention ran ahead of the checkpoint

If a processor was down longer than `events.raw` retention (24 h), the records between its checkpoint and the new log start are gone. The processor logs it and continues from the log start. Those events are missing from Path B. Repair from `events_raw` (Path A and the reference still have them), or re-ingest. Prevent it with an alert on `ep_processor_consumer_lag` and on processor downtime well under the retention.

## 7. Force a full reprocess

```bash
# stop the processor first: Ctrl-C on `make proc-start`, or `make down` for the whole pipeline
make processor-reset              # refuses if a checkpoint was written in the last 15 s (ARGS=--force)
make proc-start                   # rebuilds every partition from PROCESSOR_START; the output replaces itself
```

## Settings

`CHECKPOINT_ENABLED` (true), `CHECKPOINT_INTERVAL_MS` (5000), `CHECKPOINT_EVERY_EVENTS` (50000), `REVOKE_CHECKPOINT_TIMEOUT_MS` (5000), `ON_CONFIG_CHANGE` (refuse), `RECOVERY_SLO_MS` (60000), `WATERMARK_SHARE_INTERVAL_MS` (2000), `PROCESSOR_ID` (the checkpoint namespace), `PROCESSOR_START` (where a partition without a checkpoint begins).

## On Kubernetes (Stage 7)

The `make` targets above talk to the compose host ports. Against the k3d cluster (or the cloud, with its context) the
same checks are:

| Compose | Kubernetes |
| --- | --- |
| make proc-stats / processor-checkpoints | `kubectl --context k3d-eventpulse -n ep-app port-forward deploy/processor 8040` then `curl localhost:8040/debug/stats` |
| make down / proc-start | `kubectl --context k3d-eventpulse -n ep-app scale deploy/processor --replicas=0` / `--replicas=1` |
| make processor-reset (host tool) | scale the processor to 0 first, then run it on the host against `kubectl --context k3d-eventpulse -n ep-data port-forward svc/pgbouncer 6432` |

Logs of any service: `kubectl --context k3d-eventpulse -n ep-app logs deploy/<service> --tail 200`, or Loki `{service="<service>"}` in Grafana.
