# C14 Learnings: what a guarantee costs

Every correctness mechanism in Stage 3 is some extra work done on every event, or on every change. "Correctness tax" is the name for that work, seen as lost throughput, added latency, or memory and disk that is now occupied. The part that took me a while to see is that the mechanisms are not all on the same path, so each one can only be measured in the process that does the work.

One event goes through this:

1. **ingest-api** receives the request, asks Redis "have I seen this key?" (dedup), encodes the event as Avro, produces it to Kafka, waits for the ack, tells Redis "this key is done", answers 202.
2. **Kafka** holds the record. The client is already gone.
3. **consumer-sink** reads the record, decodes the Avro, and inserts a batch into Postgres in one transaction. The unique key is checked here, while inserting.
4. **A config change** takes a different road: admin-api updates `tenant_config` and inserts an outbox row in the same transaction. The **outbox-relay** publishes that row later. An event never touches the outbox.

So a load test against `POST /v1/events` can see Redis and Avro encoding. It cannot see the unique key (that happens after the 202) and it cannot see the outbox (that is another request entirely).

See also: the C4 and C5 notes for Redis dedup, C8 for the outbox, C10 and C11 for schemas and the registry, K1 for the step test. Hypothesis and predictions: [Explanation.md](Explanation.md).

## Concepts

**Capacity as CPU time per request.** If one process has a fixed amount of CPU and it is the bottleneck, then max throughput is roughly `CPU available / CPU per request`. The useful consequence: adding cost `c` to a request that already costs `b` multiplies throughput by `b / (b + c)`. Example: a request that costs 200 µs and gains 50 µs goes to 200/250 = 80 % of the old throughput. The same 50 µs on a 2 ms request would be a 2.5 % loss. A mechanism has no price by itself, only a price relative to what was already being paid.

**Knee and plateau.** The knee is the highest offered rate the server still serves properly (keeps up, p99 under a limit). The plateau is how much it still completes when I offer more than it can take. The knee depends on p99, which is noisy, and it moves in whole steps of my rate grid. The plateau is a smoother number for comparing two arms. I want both.

**Latency below saturation vs at saturation.** Far below the knee, extra latency is about the extra work itself (a Redis round trip is a fraction of a millisecond). Near the knee, extra CPU makes queues longer, and queueing time grows much faster than the work that caused it. So "what does it add to p99" has to be asked at one fixed rate that both arms handle comfortably.

**A network round trip inside a request.** Redis dedup is two commands: acquire the key before producing, complete it after. Each one costs waiting time (latency) and also CPU in Node (serialise the command, parse the reply, schedule the callback). On a saturated single-threaded server the CPU part is the one that lowers throughput.

**B-tree insert with random keys.** A unique constraint in Postgres is a B-tree index. Every insert has to walk the tree to check the key is not there, then add it. With random UUIDs each insert lands on a different leaf page, so once the index is bigger than what stays hot in memory, inserts touch cold pages. Random inserts also split pages in half, so pages end up around 70 % full. Arithmetic for the size: an index entry holding a short tenant id and a 16-byte uuid is about 45 bytes with headers, and 45 bytes / 0.7 is about 65 bytes, so a million rows need something like 65 MB.

**Batching amortises fixed costs, not per-row costs.** The sink commits 500 rows per transaction, so the fsync of the commit is shared by 500 rows. The index insert is not shared: it happens once per row. That is why a unique key can matter for a batched writer.

**Serialisation cost.** Avro drops the field names from the bytes (the schema knows them), so records get smaller, and it validates values against the schema, so encoding costs more CPU than `JSON.stringify`. ADR 0005 has the micro-benchmark: about 1 µs more per event on each side. A micro-benchmark says what the function costs; only a system test says whether that is visible.

**Schema id caching.** An Avro record carries a 4-byte schema id. The producer looks its id up once at startup and the consumer fetches each unknown id once and caches it. So the registry cost is proportional to (processes x schema versions), not to events. A process that handles a million events with one schema makes about as many registry calls as a process that handles ten.

**Memory per key.** A Redis key costs much more than the characters in it: the key string, the value, the hash table entry, the expiry entry and allocator rounding. ADR 0004 estimates 276 bytes. The total at any moment is `bytes per key x events/s x TTL`, because every event leaves a key behind for the whole TTL. At 1,000 events/s and a 1 hour TTL that is 3.6 million keys, about 1 GB.

**Transactional outbox cost.** The outbox turns "update one row" into "update one row, insert another row, send a NOTIFY" in one transaction. That is extra statements (each a round trip to Postgres while holding a pool connection and a row lock) and extra WAL (the write-ahead log), but still one commit. `NOTIFY` has a detail I did not know: Postgres takes a global lock while committing a transaction that has notified, so such commits queue behind each other. With a pool of 5 connections, max PUT rate is roughly `5 / time a connection is held`.

## Signals and what they mean

- **Accepted rate** (202s per second). Counts events the API took responsibility for. Follows the offered rate until the API saturates, then flattens.
- **p99 latency.** The slowest 1 % boundary. Sensitive to one GC pause or one slow fsync, so a single run's p99 is weak evidence.
- **Dropped iterations.** Requests k6 wanted to start and could not, because all its virtual users were busy. Above the knee this is normal. Below the knee it means the generator is the problem.
- **CPU busy per pinned CPU group.** Says who is the bottleneck. If the k6 group is full, I measured k6.
- **Idempotency results** (cumulative counter, take a difference). `new` = a key was created. It is the proof that dedup was on in an arm and off in another. `fail_open` = Redis failed and the request went on without dedup.
- **Rows inserted** (cumulative). Its rate during a drain is the sink's capacity, because the input is all there already and the sink never waits for events.
- **Index size** (instantaneous). Bytes on disk of the index itself, separate from the table.
- **Redis used memory** (instantaneous, whole instance). Only a before/after difference on an otherwise quiet Redis says what the keys cost.
- **Unpublished outbox rows** (instantaneous). Grows when changes are written faster than the relay publishes them. It is a delay, not a loss.

## Pitfalls

- Measuring a mechanism on a path it is not on. The unique key and the outbox both show "no cost" in an HTTP test of the event endpoint, and that would be a false result.
- An arm that is not what its name says. A Redis outage with fail-open would give a fast "dedup on" run. The idempotency counters have to be checked.
- Order effects. A laptop gets hot over three hours. If all runs of one arm came last, throttling would look like a cost of that mechanism, so arms have to be interleaved.
- Leftover state. A drain into a table that already holds the previous arm's rows pays for a bigger index. Every drain has to start from empty tables.
- Comparing p99 at different accepted rates. An arm that sheds or drops more can show a better p99.
- Differences smaller than the spread between repeats of the same arm are not differences. K1's repeats moved by several percent with nothing changed.
- Everything shares one laptop: Redis shares CPUs with monitoring in part A, so the Redis price includes some contention that a separate Redis machine would not have.
