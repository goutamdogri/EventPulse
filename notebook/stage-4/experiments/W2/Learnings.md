# W2 Learnings: checkpoints, replay and recovery of a stateful stream processor

A stream processor with windows is **stateful**: to know the count of a 1-hour window it has to remember every event of that hour (or at least the running count, sum, min and max, plus the ids it has already counted). That memory lives in the process. If the process dies, the memory is gone, but the events are still in Kafka. So recovery always means two things: get the state back, and know exactly which events that state already includes. A **checkpoint** stores both together: the state as it was after event offset N, and the number N. After a crash the processor loads the last checkpoint and reads Kafka again from N. Everything after N is processed a second time (the **replay**), and because the state says "I include everything below N and nothing after", nothing is counted twice.

The cycle in EventPulse's processor, for one partition:

1. A batch of events arrives from Kafka. The processor merges it into the window state in memory. This step is synchronous, so between two batches the state matches exactly "all offsets below `position`".
2. After every batch (and on the 1 s early tick) it builds output records for the windows that changed and publishes them to the aggregate topic. Publishing does not wait for checkpoints.
3. Every `CHECKPOINT_INTERVAL_MS` it takes a snapshot between two batches, serializes it to JSON, gzips it, and writes it together with `position` in **one Postgres transaction**.
4. The process crashes at some step.
5. A new process joins the consumer group. When the partition is assigned to it, it loads the checkpoint pair, checks that the two rows agree, **claims** the partition (raises the checkpoint id so a zombie of the old process would be refused), rebuilds the engine, and asks Kafka to start at the stored offset.
6. It re-reads everything from that offset to the end of the log (the replay) and catches up. Output records it builds again during the replay go to the aggregate topic a second time.
7. The sink stores each record as one row that **replaces** an older row with the same key and a lower or equal version. So a record published twice leaves the table as if it was published once.

See also: [Postgres checkpoints](../../../stage-1/learning/Postgres/6.%20postgres-checkpoints.md) (a different "checkpoint", see Pitfalls), [delivery semantics](../../../stage-3/learning/delivery-semantics/1.%20delivery-semantics-at-most-at-least-exactly-once.md), [Kafka transactions and exactly-once](../../../stage-3/learning/delivery-semantics/3.%20kafka-transactions-and-exactly-once-semantics.md), [idempotency fundamentals](../../../stage-3/learning/idempotency/1.%20idempotency-fundamentals.md), and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### State and offsets must be saved atomically

"Atomically" means both are saved or neither. Suppose they were saved separately:
- **Offset saved, state not**: after a crash the processor starts after events whose effect it lost. Those events are never counted (data loss).
- **State saved, offset not**: the processor starts at an older offset and merges events that the state already contains. They are counted twice.

Writing both in one database transaction removes both cases. Postgres either commits the transaction completely or rolls it back, including when the client process dies with the transaction open. Example: the state row is updated, then the process dies before the checkpoint row is updated. The transaction never committed, so Postgres throws the change away and the old pair is what the next owner reads.

### Exactly-once state is not exactly-once output

The checkpoint makes the *state* exactly-once: after recovery every event is in it once. The *output* is a different matter. Records that were published after the last checkpoint and before the crash get published again during the replay, because the processor cannot know they already left. In general a processor that writes to an outside system (here ClickHouse through Kafka) has two choices: make the write and the checkpoint one transaction across both systems (hard, and ClickHouse is not part of a Kafka transaction anyway), or accept **at-least-once output** and make it harmless at the receiver. EventPulse does the second. The output is at least once by design and "effectively once" because of how it is shaped (the next three concepts).

### Deterministic key and version

Every output record has a key that is a pure function of the window: `tenant|type|window|window_start|src_partition`. Its version is `2 x contributions + (fired ? 1 : 0)`, where contributions = accepted events in the window. Example: a window with 3 events while open has version 6; when it fires (the watermark passed its end) it becomes version 7. If the same events are replayed, the same window gets the same key, the same version and the same content. So two records with one (key, version) never disagree, and the receiver never has to choose between two different answers.

### Replace by version (ReplacingMergeTree)

The aggregate tables are `ReplacingMergeTree(version)` in ClickHouse: rows with the same sorting key are merged in the background, keeping the one with the highest version. Until that merge happens, both rows exist on disk, so every read must collapse them itself (`FINAL` or `argMax(..., version)`). A duplicate record is therefore not wrong data, but it is extra work: one more row written, one more row to collapse.

### Which output records are deterministic

- **Final** records (built at the moment a window fires) are identical on every run over the same input in one partition. A final duplicated by a replay has exactly the same (key, version).
- **Early** records follow the wall-clock tick (one per changed window per `EARLY_EMIT_INTERVAL_MS`). During a replay the batches arrive much faster than in real time, so the tick falls at different points of the stream and many replayed early records carry versions the first run never published. Those are not duplicates by (key, version), just additional intermediate versions that the table replaces.
- **Late updates** coalesce whatever late events arrived between two collections, so their set also depends on timing.

### Pending records live in the checkpoint

A record that has been built but not yet acknowledged by Kafka sits in the engine's *pending* store, and the pending store is part of the checkpoint. So if the process dies right after a checkpoint and before publishing, the record is not lost: the restored engine still has it and publishes it.

### Fencing and the claim

After a rebalance the old owner of a partition may still be alive for a while (a "zombie": paused by GC, or cut off from Kafka). If it wrote a checkpoint after the new owner restored, it would overwrite newer state with older state. To prevent that, every checkpoint write is conditional on the checkpoint id it last saw (`... WHERE checkpoint_id = $prev`), and the new owner first raises the id (the claim). The zombie's next write touches 0 rows: it is **fenced** and stops. In W2 only one processor runs at a time, so fencing should never trigger.

### Consumer group session timeout

A Kafka consumer proves it is alive with heartbeats. If the group coordinator gets none for `session.timeout.ms`, it removes the member and gives its partitions to the others. A process killed with SIGKILL sends no "leave group" message, so its partition stays assigned to the dead member until the session times out. A new process that starts at once still has to wait that long before it gets the partition. This wait has nothing to do with checkpoints, but it is usually the biggest part of the time the stream is not being processed. (A clean shutdown with SIGTERM leaves the group, and then the rebalance is immediate.)

### Replay work and backlog

After a restart the processor has to read two things before it is "live" again:
- **Replay**: events from the checkpoint offset to where the old process had got. This is work that was already done once. On average it is about half an interval of events, if the crash happens at a random moment: with `I` = interval and `R` = event rate, between 0 and `I x R`, mean `I x R / 2`.
- **Backlog**: events that arrived while no process was consuming (the downtime): `downtime x R`.

Recovery time is roughly `restore + (replay + backlog) / catch-up rate`, where the catch-up rate is how fast the processor can merge events when it does not have to wait for them.

### The checkpoint interval trade-off

A shorter interval means less replay after a crash (and fewer duplicate records), but more checkpoints. In this processor every checkpoint rewrites the whole state blob (not only the changes), so the write cost is `blob size / interval` bytes per second, and the CPU cost is serialize + gzip of the whole state every interval. Example: a 2 MB blob every 500 ms is 4 MB/s of writes to Postgres; every 15 s it is 0.13 MB/s. Systems with large state (Flink with RocksDB, Kafka Streams) avoid this with **incremental** checkpoints or a changelog topic, which write only what changed.

### What makes the state big here

The state has two parts: the open windows (small: a few numbers per tenant, type and window) and the **dedup index**, the `tenant|event_id` of every merged event still inside the horizon (largest window + allowed lateness = 1 h 2 min of event time). The dedup index is what lets the processor skip a re-sent event. Its size grows with the number of events inside the horizon, so it usually dominates the blob.

## Signals and what they mean

- **Checkpoints by outcome** (counter): `ok` should rise at about one per interval per partition. `fenced` means another owner wrote since; `error` means the Postgres write failed. Both should be 0 when only one processor runs. Cumulative: look at its rate.
- **Checkpoint bytes written** (counter) and **last blob size** (gauge): the counter's rate is the write cost of the protocol; the gauge shows how big the state is right now. A blob that keeps growing means the state keeps growing (more ids in the dedup index).
- **Checkpoint duration** (histogram): serialize + gzip + the transaction for one checkpoint. Its sum per second is the fraction of time the processor spends checkpointing. Since serialize and gzip run on the event loop, a long checkpoint also delays everything else.
- **Restore outcomes** (counter): `fresh` = no checkpoint existed (a new processor id), `restored` = a checkpoint was loaded, `refused` = it was written with another window config, `corrupt` = the two rows disagreed, `fenced` = another instance claimed first. Only `fresh` and `restored` are healthy.
- **Restore duration** (histogram): load + decode + claim + rebuild, without reading any event. It grows with the blob size.
- **Recovery duration** (histogram): from the assignment until the partition reached the log end that existed at the restore. Restore plus catch-up.
- **Replayed events** (counter): offsets between the checkpoint and the log end at the restore. It includes the backlog of the downtime, not only work done twice.
- **Consumer lag** (gauge): how far the processor is behind the log end. Near 0 when live, a jump after a restart, then back to 0 when recovered.
- **Emits by kind** (counter): records acknowledged by the aggregate topic. A burst right after a restart is the replay publishing again.
- **Duplicate emissions** (counted from the topic, not a metric): records whose (key, version) already appeared on the topic earlier. These are what the replacing sink absorbs.
- **Differences against the run that never crashed**: windows whose final numbers differ. This is the real correctness test, and it should be zero.
- **Process up** and **events merged / s**: the gap and the catch-up spike in one picture.

## Pitfalls

- **Two meanings of "checkpoint"**: Postgres has its own checkpoints (flushing dirty pages to disk, Stage 1 notes). The processor's checkpoint is an application-level snapshot stored as a row in Postgres. They are unrelated, although the second one causes WAL writes that the first one later flushes.
- **More than one partition breaks exact equality** even with a perfect protocol: after a restart the partitions catch up at different speeds, the global watermark (their minimum) lags the fastest one, and an event that a live run called "too late" can be accepted during the catch-up. That is why the crash comparisons use a single partition.
- **The downtime hides the protocol.** If I compare only "time until results are correct again", the session timeout (seconds) dominates the restore (milliseconds). The restore, the catch-up and the downtime have to be measured separately.
- **"Replayed" is not "done twice".** The replayed counter includes the backlog produced while nobody was consuming. To see the protocol's share I have to subtract `downtime x rate`, or compare crash points that die at different distances from the last checkpoint.
- **Early records are not deterministic**, so counting "records on the topic" between a crash run and the baseline compares wall-clock timing as much as the protocol. Only finals and the last record of each window are reproducible.
- **A crash point that is never reached**: some points only fire when there is something to do (unsent records at checkpoint time, late records to publish). A run where the armed point never fired measured nothing and must not be counted as a crash.
- **Measuring disturbs the subject**: scraping `/metrics` and `/debug/stats` costs the processor a little event-loop time, and Prometheus scraping every few seconds can miss a short downtime entirely (the `up` series).
- **Event time runs faster than wall time here** (1 hour of events in 1 minute). The window and dedup sizes depend on event time, the checkpoint interval on wall time. So the state at a given checkpoint is much larger than it would be at the same real event rate in production.
- **The rows stay in ClickHouse until merged**: reading the aggregate tables without `FINAL` or `argMax` would count every duplicate record as extra data.
