# C11 Learnings: the schema registry as a hidden dependency, warm and cold processes, and the outage policy

With Avro on the wire, Kafka moves bytes that only make sense together with a schema, and the schemas live in one more service: the schema registry. Most of the time nobody notices it, because every client caches what it got from the registry and stops asking. That is exactly why it is a **hidden dependency**: it is not on the path of each event, but it is on the path of every process that **starts**, and of every process that meets a schema it **has not seen yet**. Whether an outage of the registry costs nothing, costs time, or loses data depends on the state each process is in when the registry disappears, and on what each one does when a registry call fails. The path in EventPulse, from the registry's point of view:

1. **Deploy.** `tools/schema-check register` (`make schemas`) registers the schema versions under their subject. This is the only writer of schemas: the services never register.
2. **API start.** ingest-api looks up the id of its compiled-in writer schema (one call). Until it has the id, `/readyz` is 503 and `POST /v1/events` answers 503 `schema_unavailable`; the lookup is retried in the background with a growing wait (250 ms x 2^attempt, at most `SCHEMA_INIT_RETRY_MAX_MS`).
3. **API steady state.** Encoding is synchronous with the cached id: zero registry calls per event.
4. **Sink start.** consumer-sink knows only its reader schema. Its cache of writer schemas is empty.
5. **First record with a new id.** Before parsing a chunk, the sink fetches the writer schema of every id in the chunk it does not have yet (one call per id), builds the resolver and caches it.
6. **Registry call fails** (connection refused, timeout, 5xx): the sink treats it as transient and blocking. It pauses that partition for `SINK_PAUSE_MS`, does not commit the offset, and reads the same chunk again after the pause. Nothing is parsed, classified or dead-lettered.
7. **Sink steady state.** Every id it meets is cached: zero registry calls per record.
8. **Recovery.** The next retry after the registry is back succeeds; the paused partitions continue from their last committed offset; the API that was waiting gets its id on its next attempt and turns ready.

See also: `notebook/stage-3/learning/schema-management/2. schema-registry-subjects-versions-and-ids.md` (section 10, caching, and section 11, the C11 failure analysis), `4. enforcing-schema-compatibility-in-ci-policy.md` (the alerts and the runbook row for `registry_unavailable`), `docs/runbooks/schema-change.md`, `docs/adr/0005-avro-vs-protobuf.md`. Hypothesis and predictions: [Explanation.md](Explanation.md).

## Concepts

**Schema registry and what it stores.** A small HTTP service (Confluent Schema Registry here) that maps subjects and versions to schemas and gives every distinct schema text a global integer id. It keeps no data of its own on disk: everything is in a compacted Kafka topic, `_schemas`. When it restarts it reads that topic back, so the ids it hands out after a restart are the same as before. That matters for a cache: an id cached before an outage is still right after it.

**The wire format and why the id is enough.** Every Avro record on `events.raw` starts with a magic byte 0 and a 4-byte schema id. The record body has no field names, so without the writer schema behind that id it cannot be read at all. A consumer cannot "skip the registry" for an id it has never seen; the bytes are meaningless until it gets the schema.

**Warm and cold processes.** A warm process has already cached what it needs (the producer's own id, the consumer's writer schemas for the ids in the topic). A cold one has not: a freshly started pod, a restart, a scale-out, a new consumer group, or a process that meets a new id (a producer somewhere deployed a new schema version). A registry outage only hurts the cold part of the system. The awkward part is that "cold" happens exactly at the moments an operator is already busy: deploys, restarts, scaling.

| Process state when the registry goes away | Keeps working | Fails |
|---|---|---|
| Warm producer | every event with its cached schema | nothing, until it restarts |
| Cold producer | nothing for Avro | its startup lookup (it stays not ready) |
| Warm consumer | every record whose writer id it cached | the first record with a new id, and everything behind it on that partition |
| Cold consumer | nothing | every record, even old ones |
| Deploy step | | registering anything |

**Head-of-line blocking in a partition.** A Kafka partition is read in order and the offset is committed in order. If one record in a chunk cannot be handled, the records behind it cannot be committed either, even if they would be easy. So a handful of records with a new id can stop a whole partition, and with keys spread over all partitions, a few records stop all of them. This is the price of order plus "never skip".

**Transient vs permanent, applied to the registry.** The classifier (Stage 3 step 5) has two worlds: a permanent error means the record itself is bad (retrying never helps: dead-letter it); a transient error means the world around it is bad (retry later). A registry that does not answer is the second kind: the record is fine, the registry is not. `RegistryUnavailableError` (network error, timeout, 5xx) is transient and systemic. `UnknownSchemaIdError` is different: the registry answered and said "this id does not exist", which is permanent for that record. Mixing the two up is the dangerous mistake: treating an outage as "unknown id" would send good records to the DLQ.

**Pause instead of retrying in a loop.** On a registry failure the sink pauses the partition (KafkaJS `pause`) for a fixed time and the client seeks back, so the same chunk is read again after the resume. During the pause the consumer stays in its group (heartbeats continue), so there is no rebalance. With 3 partitions and a 5 s pause, a blocked sink makes at most about 3 / 5 s = 0.6 registry calls per second, instead of hammering a registry that is trying to come back.

**Dead vs hung dependency.** A stopped service usually refuses connections at once, so a client fails in about a millisecond and the process stays responsive. A hung service (or a network black hole) accepts the connection and never answers, so every call waits for the client's timeout (2 s here, `SCHEMA_REGISTRY_TIMEOUT_MS`). The failure is the same, but its cost in time is different: a hung dependency makes every retry slow and makes startup slow, and without a timeout it would block forever.

**Readiness vs liveness.** Liveness (`/healthz`) means "the process works, do not kill it". Readiness (`/readyz`) means "send me traffic". ingest-api puts the writer schema into readiness: a cold API is alive but not ready, so a load balancer would not send it events it cannot serialize. consumer-sink's readiness only means "joined my group"; it says nothing about whether it can decode. A cold sink during a registry outage is "ready" but does nothing useful.

**Startup with backoff.** The API's startup lookup waits 250 ms x 2^attempt between tries, capped at `SCHEMA_INIT_RETRY_MAX_MS` (5 s): 0.5, 1, 2, 4, 5, 5, 5 ... s. So after the registry comes back, a cold API is ready within at most the cap plus one call (5 s + a few ms), or 5 s + 2 s if the registry was hung and the last attempt was still waiting for its timeout.

**Toxiproxy.** A TCP proxy with an HTTP control API, used in this stage to put faults between a service and its dependency without touching either. Here every service reaches the registry at localhost:18081, which toxiproxy forwards to the real registry on :8081. Disabling the proxy closes the connections and refuses new ones (like a stopped registry). A `timeout` toxic with timeout 0 lets connections open but swallows everything sent, so nothing ever answers (like a hung registry). The registry itself stays up, so the test harness can still use it on :8081.

## Signals and what they mean

- **Consumer lag** (`ep_consumer_lag`, instantaneous, summed over partitions): records written to the topic and not yet committed by this group. It grows at the input rate while a consumer is blocked and falls when it catches up. Healthy: near 0. Lag growing while nothing is dead-lettered is the "lose time, not data" signature.
- **Registry requests** (`ep_schema_registry_requests_total{op,result}`, cumulative, take a rate): `lookup` is the API's startup call, `get_by_id` is a sink fetching a writer schema. Healthy: a few at startup, then nothing. Errors during an outage show who actually needed the registry.
- **Chunk failures for the registry** (`ep_consumer_chunk_failures_total{reason="registry_unavailable"}`, cumulative): one per chunk that had to be paused because a writer schema could not be fetched. Non-zero only during an outage, and only for a sink that needed something new.
- **Paused partitions** (`ep_consumer_paused`, instantaneous): partitions of this member waiting out a pause (a DB or registry failure).
- **Writer schemas cached** (`ep_schema_writer_ids_cached`, instantaneous): 0 means a cold consumer. It never goes down for a known id (the cache has no expiry for found schemas).
- **Writer ready** (`ep_schema_writer_ready`, instantaneous): 1 once the API knows its writer id. A warm API never goes back to 0.
- **Dead letters** (`ep_dlq_published_total`, cumulative): records moved to the DLQ. For a registry outage this must stay 0: any value is a classification bug.
- **Registry latency** (`ep_schema_registry_latency_seconds`, histogram): a few ms normally; about 1 ms for a refused call; exactly the client timeout for a hung one.
- **HTTP 503 from the API** (`ep_http_503_total{reason}` and the client's response codes): `schema_unavailable` comes only from an API that never got its id.
- **Rows and duplicates** (`ep_sink_rows_inserted_total`, `ep_sink_duplicates_total`, and the row count in Postgres): two sinks writing the same keys produce one insert and one duplicate per event. In the end rows must equal the accepted events, with no event_id twice.

## Pitfalls

- **"Nothing failed" is not "nothing happened".** A blocked sink logs warnings and builds lag, but the DLQ, the error counters and the API all look fine. Lag and paused partitions are the signals to watch.
- **The toxiproxy port is not the registry port.** Only processes configured with the proxy URL see the outage. A service started with the default URL (:8081) would ignore a `down` or `hang` outage completely, and the trial would look like "caches saved everything".
- **Cold readiness lies for consumers.** A sink that joined its group is "ready" by its probe even if it cannot decode anything. Do not read a green readiness as "working".
- **Keep-alive connections.** HTTP clients reuse connections. Disabling the proxy closes the existing ones, so this is not a problem for `down`, but a fault that only blocks NEW connections would leave old ones working and hide the outage.
- **Registry restart time is part of a real stop.** After `docker start` the JVM starts and the registry reads `_schemas` back before it answers; the outage seen by the clients is longer than the time the container was stopped.
- **Same ids after a restart.** If a restarted registry gave different ids (for example a lost `_schemas` topic), every cached id would be wrong or unknown. That is a different and much worse failure than an outage.
- **The monitor is a registry client too.** A once-per-second `GET /subjects` through the proxy is extra traffic for the registry, which is negligible, but it means the registry request count of the services, not the registry's own access log, is the signal.
- **Do not judge a trial with dropped k6 iterations** or with a k6 core above about 70 % busy: the event count and the row audit would be off.
