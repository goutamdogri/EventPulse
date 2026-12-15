# C12 Learnings: a poison message inside a batch

The sink does not write events one by one. It writes a **chunk** of up to 500 rows in one database transaction, because one transaction has a fixed cost (get a connection, BEGIN, the INSERT, the offset bookkeeping, COMMIT with a disk flush) and sharing that cost over 500 rows is what makes the sink fast. The price of batching is that a transaction is all or nothing: if one row in it is bad, Postgres rolls back all 500. So one **poison message** (a record that will fail every time, whatever we do) is not only its own problem, it takes its 499 healthy neighbours down with it. What the sink does after that decides everything:

1. The sink reads a batch from Kafka and cuts it into chunks of `SINK_MAX_ROWS` rows.
2. It writes one chunk in one transaction. One bad row makes the whole transaction fail.
3. The error is classified. A permanent data error (here `22P05`, PERMANENT_DB) means "this row will never pass". A database that is down is a different class and is never isolated (it blocks, C9).
4. **Naive:** the chunk is not resolved, the Kafka client reads the same batch again and the same transaction fails again. The partition never moves past the bad row; the healthy rows are re-read and re-sent forever and never stored.
5. **Isolation:** the sink splits the failed chunk to find the bad rows and writes the rest. Two ways: **bisect** (write each half; split only the halves that fail) or **per-row** (one transaction per row of the failed chunk).
6. Each row that fails on its own goes to the dead-letter queue (with the metadata to replay it later); the good rows are stored; the offset of the whole chunk is committed.

See also: `notebook/stage-3/learning/retries-and-dead-letters/1. transient-vs-permanent-failures.md`, `4. dead-letter-queue-design.md`, the Stage 2 note `notebook/stage-2/s2-f4-poison-before-fix.md` (the blocked partition before the fix), and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

**Poison message.** A message that fails every time it is processed, because of what it contains, not because of the environment. Retrying it never helps. Example: a JSON payload with a `\u0000` inside, which Postgres `jsonb` refuses with SQLSTATE `22P05` (untranslatable character). The opposite is a transient error (deadlock, timeout), which may pass on the next try.

**Why batching helps.** If one transaction costs a fixed part `c0` plus `c1` per row, a chunk of n rows costs `c0 + n x c1`. Per row that is `c0 / n + c1`. With `c0` about 2 ms and n = 500, the fixed part per row is 4 µs; with n = 1 it is the whole 2 ms. So batching matters most when `c0` is large compared with `c1`, which is the case when every COMMIT waits for a disk flush (`synchronous_commit = on`).

**All or nothing.** A transaction is atomic: either every row in it is committed or none. That is what we want for correctness (the `sink_offsets` row and the events move together), and it is exactly why one poison row blocks 499 good ones.

**Head-of-line blocking.** Kafka keeps order inside a partition, and the consumer commits one offset per partition ("everything before this is done"). It cannot skip one message and commit the ones after it. So if a chunk is never resolved, nothing behind it on that partition can be committed either. The whole partition is stuck behind one record.

**Hot retry loop.** When the batch handler throws, the Kafka client seeks back to the last committed offset and hands over the same batch again, immediately. There is no backoff, so it loops as fast as it can fail: every loop re-reads and re-parses the chunk and opens a transaction that is rolled back. Stage 2 measured about 28 loops per second for a parse error. It costs CPU and database work and produces nothing.

**Bisection (binary search for bad rows).** Write the first half and the second half as two transactions. A half that commits is done. A half that fails is split again, until a failing part is one row, which is then the bad row. With one bad row in n, the failing part halves at each level, so there are about log2(n) levels with 2 transactions each: for n = 500, log2(500) = 9 levels, 1 + 2 x 9 = 19 transactions. With k bad rows spread out, about `2 x k x log2(n / k)` transactions, up to `2n - 1` when every row is bad (every node of the tree is written).

**Per-row fallback.** After the chunk fails, write every row on its own: always n transactions (+1 for the failed chunk), whatever the number of bad rows. It is simple and its cost does not depend on k, but it pays the fixed cost `c0` n times. It wins only when there are so many bad rows that bisection writes almost the whole tree.

**Batch efficiency vs failure isolation.** This is the trade-off: big chunks make the healthy case cheap, but make one failure expensive (more rows rolled back, more levels to bisect, longer per-row fallback). Small chunks isolate failures cheaply and make every healthy row expensive. The poison density (bad rows per chunk) decides which strategy is cheaper.

**Dead-letter queue (DLQ).** A separate topic where records that cannot be processed are parked with metadata (original topic, partition, offset, error class and message, attempts). Sending the bad row there is what lets the offset move past it without losing it.

## Signals and what they mean

- **Write transactions by result** (`ep_sink_write_attempts_total{consumer,result}`, cumulative counter). Every transaction the sink tried, committed or rolled back. Healthy: one per chunk, all ok. A poisoned chunk adds failed ones (bisection levels) and extra ok ones (the halves and single rows). The rate of failed transactions with no stored rows is the naive loop.
- **Rows inside transactions by result** (`ep_sink_write_attempt_rows_total`, cumulative). Rows that were part of a transaction. Rows in failed transactions are thrown away work.
- **Isolation time** (`ep_sink_isolation_seconds`, histogram, one observation per poisoned chunk). From the first failed write of a chunk to every row's fate being known. This is the "time to isolate" of the experiment. Read quantiles from the buckets; the count is the number of isolations.
- **Transactions per isolation** (`ep_sink_isolation_writes`, histogram). How many transactions one isolation took, the failed whole-chunk write included. Its mean (sum / count) is the number to compare with 19 (bisect, one bad row) and 501 (per-row).
- **Good vs bad rows of isolated chunks** (`ep_sink_isolation_rows_total{result}`, cumulative). good = saved by isolation; bad = sent to the DLQ.
- **Chunk failures by reason** (`ep_consumer_chunk_failures_total{reason}`, cumulative). A chunk attempt that threw and will be read again. `poison_blocked` is the naive loop; after isolation it should stay 0.
- **Consumer lag** (`ep_consumer_lag`, instantaneous gauge). Records the group still has to read. During a drain it falls; its slope is the drain speed. Flat = stuck.
- **Consumed messages** (`ep_consumer_messages_consumed_total`, cumulative). Messages of completed chunks: inserted + duplicates + dead letters. It only grows when a chunk is resolved, so it is real progress.
- **One transaction's duration** (`ep_consumer_db_write_seconds`, histogram, committed transactions only). For a one-row transaction this is close to the fixed cost `c0`.

## Pitfalls

- **The poison here is injected, not real.** The fault injector throws `22P05` before the INSERT is sent, so Postgres never processes the rows of a failed transaction: a failed transaction costs only BEGIN and ROLLBACK. A real bad row makes Postgres do the work up to the bad row and then abort, so real failed transactions cost more, and bisection (which has many failed transactions) would look worse than here. The injected error does fail every transaction that contains a marked row, which is the mechanism being studied.
- **Rows "in a failed transaction" are an accounting number.** With the injected error they were never sent to Postgres; they were built and thrown away by the sink.
- **Chunk alignment.** Poison spacing per chunk only holds if chunks are full and consecutive: one partition, a full backlog, `CONSUMER_MAX_BATCH_SIZE = SINK_MAX_ROWS`. With live traffic and several partitions, chunks are smaller and the number of bad rows per chunk varies.
- **Naive never ends.** It must be time-boxed and judged by the rate of failed transactions and rows stored, not by a drain time.
- **Retry tiers off changes the cost.** With `RETRY_TOPICS_ENABLED=false`, a row that fails alone is retried in-process with sleeps before the DLQ, which would add hundreds of ms per bad row and hide the isolation cost.
- **Measuring the drain.** Polling the consumer group in Kafka takes about 2 s per call; the drain is timed from the sink's own counter instead. A short drain (clean, a few seconds) still has a relative error of a few tenths of a second.
- **One partition is not the production setup.** It makes the comparison clean but exaggerates head-of-line blocking: with 6 partitions naive would block only the partitions that hold a poison (in this backlog, all of them anyway).
- **k6 is not under test here.** It only fills the backlog; dropped iterations still matter because they make the backlog short.
