# W9 Learnings: Kafka is the buffer that keeps a ClickHouse failure from spreading

EventPulse writes to ClickHouse from a consumer (`sink-clickhouse`), never from the request path. Ingest writes events to Kafka and is done; the sink reads them and inserts batches into ClickHouse, and only after ClickHouse confirms a batch does it commit the Kafka offsets. So when ClickHouse is slow or down, nothing upstream waits for it: the events simply stay in Kafka, and the sink's **consumer lag** (how far its committed offset is behind the end of the log) grows. When ClickHouse comes back, the sink works through the backlog: the **drain**. The failure stays on one side of the analytics boundary, and the cost is freshness, not data.

What happens, step by step, when ClickHouse fails:

1. A batch insert fails (connection refused, a timeout, an error). The sink does not commit, does not skip and does not dead-letter: the error is retryable.
2. It pauses that partition and retries the **same batch with the same dedup token** after a backoff that doubles each time, with jitter, up to a cap (500 ms .. 30 s).
3. While it waits, it stops fetching more than its buffer bound, so its memory stays bounded; the rest stays in Kafka.
4. After `CH_UNHEALTHY_AFTER_MS` of failures `/readyz` turns false, so an orchestrator or an alert can see it.
5. When ClickHouse answers again, the next retry succeeds, and the following batches are full (10,000 rows), so the sink stores rows much faster than they arrive until the lag is back to normal.
6. Meanwhile the processor reads the same topic in its own consumer group and computes Path B as usual: it does not need ClickHouse at all (only its output is stored there, by the sink's agg role, which lags the same way).

See also: [W6 Learnings](../W6/Learnings.md) for batch sizes and parts, [W8 Learnings](../W8/Learnings.md) for insert deduplication and tokens, and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### Consumer lag

Log end offset minus the group's committed offset, per partition. It is the number of records written to Kafka but not yet processed (here: not yet stored in ClickHouse). It grows at the input rate when the consumer is stopped, and its size divided by the spare throughput gives the drain time.

### Backpressure vs buffering

Backpressure slows the producer down when the consumer cannot keep up. EventPulse does not do that across the analytics boundary: it buffers in Kafka instead, and the producer never feels ClickHouse. The buffer is as large as the topic's retention, so the real limit is how long ClickHouse may be down before events expire from Kafka.

### Failure isolation

A failure in one component should not take others down with it. The test is whether the components that do not need ClickHouse (ingest, the processor) keep their throughput and latency while it is broken.

### Exponential backoff with jitter

Wait `base x 2^attempt`, capped, between retries; jitter spreads the waits so many clients do not retry at the same instant. The price shows after recovery: with a 30 s cap the next retry can be up to 30 s after ClickHouse is back, so **time to the first insert** can be longer than the drain itself.

### Atomic insert of a block

ClickHouse writes an inserted block as a new part: it becomes visible all at once, when the part is committed, or not at all. A batch whose data stopped arriving halfway, or whose server died, leaves nothing behind. An insert of up to `max_insert_block_size` rows into one partition is one block.

### Lost acknowledgement

The dangerous case for at-least-once is not "the insert failed" but "the insert succeeded and the answer was lost". The client must retry, and the retry is a duplicate. The dedup token makes that retry harmless: ClickHouse recognises the block and writes nothing.

### Drain rate

How fast the sink stores rows once it can: full batches, one insert in flight per partition. The drain time is roughly lag / (drain rate - input rate).

## Signals and what they mean

- **ep_ch_sink_consumer_lag rising at the input rate**: the sink stores nothing (ClickHouse down, every attempt failing).
- **Lag rising slower than the input rate**: the sink stores some of it (slow, bandwidth- or CPU-limited ClickHouse).
- **ep_ch_sink_retries_total**: failed attempts; the gaps between them show the backoff.
- **ep_ch_sink_dedup_token_hits_total**: a retry of a batch ClickHouse had already written (a lost answer), dropped by the token.
- **ep_ch_sink_paused_partitions / clickhouse_up / readyz**: the sink's view of the failure.
- **ep_processor_events_total and the producer's rate flat**: the failure did not cross the boundary.
- **missing offsets = 0, duplicated rows = 0** after the drain: at-least-once plus the token gave exactly-once storage.
- **Duplicated offsets in contiguous runs**: a whole batch stored twice (a retry the token did not catch), never part of one.

## Pitfalls

- **Recovery is not the drain.** After a long outage most of the "recovery time" may be the backoff waiting for its next attempt, not the work.
- **Kafka retention is the real outage budget.** If ClickHouse is down longer than the topic keeps data, events are lost.
- **A slow ClickHouse can look healthy.** With big latency but enough throughput, inserts succeed and readiness stays true, while freshness quietly gets worse: watch the lag, not just errors.
- **Killing ClickHouse is not a power cut.** `docker kill` kills the process, but the host's page cache keeps what it wrote, so data that ClickHouse had committed survives even without fsync. A machine crash could lose recent parts (`fsync_after_insert` is off by default).
- **Retries with a different batch boundary bypass the token.** If the sink restarted during the outage and cut its batches differently, the copies would only be collapsed later by ReplacingMergeTree (W8).
- **The shared container.** A real outage affects every reader too: query-api and dashboards fail while the sink waits.
