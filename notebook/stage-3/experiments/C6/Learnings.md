# C6 Learnings: what "the same request" means, and why the hash has to be canonical

An idempotency key says "this request is a repeat of an earlier one". But a key alone cannot tell a real repeat (a client retry) from a bug (a client that reuses one key for two different events). So the API stores, next to the key, a fingerprint of the request: a hash of its content. When a key comes back, the API compares the fingerprints. Same fingerprint: it is a repeat, answer with the original result and produce nothing. Different fingerprint: it is a different request under a used key, refuse it with 422. The hard part is the word "same". Two requests can be the same event and still be different bytes (other key order, other whitespace, `10.0` instead of `10`), and they can also be different events that end up as the same bytes after parsing. What happens to one request with a key that was seen before:

1. The body is parsed (JSON text -> JavaScript values) and validated against the DTO. Unknown top-level fields are dropped (`whitelist: true`); the `payload` object is kept as it is.
2. `occurred_at` is normalized to a UTC instant with milliseconds. The key is the `Idempotency-Key` header if there is one, otherwise the `event_id` in lower case.
3. The API builds the **canonical form** of the event (`tenant_id`, `event_id` lower-cased, `type`, `occurred_at`, `schema_version`, `payload`): keys sorted, strings in Unicode NFC, numbers in their shortest form, no whitespace. The fingerprint is sha256 of that text.
4. One Lua script on Redis tries to create the key. If the key exists, it returns the stored state and fingerprint.
5. Different fingerprint, whatever the state: 422 `idempotency_key_reused`, nothing produced. Same fingerprint and the first request is still running (`inflight`): 409 with `Retry-After`. Same fingerprint and done: 202 with `Idempotent-Replayed: true`, nothing produced.
6. Without the API check (`IDEM_ENABLED=false`), both requests are produced to Kafka. The sink then has the last word: the primary key `(tenant_id, event_id)` keeps the first row, and the sink compares the `content_hash` of each duplicate (computed with the same canonical function) with the stored one; a different hash is counted as a **conflicting duplicate**, never written over the stored row.

See also: `notebook/stage-3/learning/idempotency/1. idempotency-fundamentals.md`, `notebook/stage-3/learning/idempotency/2. idempotency-key-design.md`, `notebook/stage-3/learning/idempotency/4. natural-vs-synthetic-keys.md`, `docs/api-contract.md` (the semantics table and "Same payload"), `docs/adr/0003-dedup-placement.md`, and C1 to C5's `Learnings.md` for the replay side of the same state machine. Hypothesis and predictions: [Explanation.md](Explanation.md).

## Concepts

**Idempotency key vs request fingerprint.** The key identifies the operation ("event 1234 of tenant t1"); the fingerprint describes what the client asked for under that key. A server that keeps only the key cannot see a reused key: it would answer "already done" to a request it never saw, and the client would believe its second event was stored. That is silent data loss, and it looks like success. The fingerprint turns it into a loud error (422).

**Canonical form.** One agreed way to write a value, so that values that mean the same thing are written as the same bytes. Here: object keys sorted by code point, no whitespace, numbers as JavaScript prints them, strings in NFC. Example: `{"b":1,"a":2}` and `{ "a": 2.0, "b": 1 }` both become `{"a":2,"b":1}`. Hashing the raw body instead would make every harmless difference (a client library that orders keys differently on retry) look like a reused key.

**What canonicalisation must NOT merge.** Some differences look cosmetic but are data. Array order is data (`["a","b"]` is not `["b","a"]`, while key order in an object is not). A string `"10"` is not the number `10`. A field set to `null` is not the same as a missing field. A canonical form that merged these would replay a request that is really different, which is the same silent loss as having no fingerprint.

**JSON numbers vs JavaScript numbers.** JSON itself puts no limit on numbers, but `JSON.parse` turns every number into a 64-bit float (IEEE 754 double). A double holds every integer exactly only up to 2^53 = 9,007,199,254,740,992. Above that it cannot hold every integer: 2^53 + 1 is parsed as 2^53. So two different numbers in the text can become the same value before any hash is computed, and the original digits are gone for good. This also means such a number can never be stored as sent, whatever the dedup does. Clients that need big ids (Twitter-style 64-bit ids) send them as strings for this reason.

**Unicode normalization (NFC vs NFD).** The same visible text can be different code points. "é" can be one code point (U+00E9, the NFC form) or `e` followed by a combining accent (U+0301, the NFD form). They look identical and compare unequal byte by byte. NFC normalization rewrites both to the composed form before hashing. A JSON escape (`"café"`) is a third way to write the same thing; it disappears when the JSON is parsed.

**Instants vs their text.** `2026-01-01T10:00:00+02:00` and `2026-01-01T08:00:00.000Z` are the same instant. The API compares `occurred_at` as an instant with millisecond precision, so offsets do not matter and digits below the millisecond are cut off (truncated, not rounded). A UUID is also case-insensitive (`ABC...` and `abc...` are the same id), so the event_id is lower-cased in both the key and the hash.

**Scope of the key: header vs body.** With an `Idempotency-Key` header, the key is whatever the client put there, and the fingerprint covers the whole event including its `event_id`. So the same header with two different event_ids is a reused key (422), even though the two events would never collide in storage. Without the header, the key is the event_id itself, and a reuse is "same event_id, different content".

**Partition key and letter case.** The Kafka partition of a record is chosen from a hash of its key bytes. Here the key is the event_id exactly as sent. The upper-case and lower-case forms of one UUID are different bytes, so they can land on different partitions, and Kafka keeps order only inside one partition. Postgres stores the event_id as `uuid`, so both forms become one row there.

**Conflicting duplicate.** A copy that the sink's primary key stops (same `(tenant_id, event_id)`) but whose content hash differs from the stored row. It means the same key was used for two different events: a producer bug, or a canonical form that is too strict. The sink keeps the first row it committed ("first writer wins") and counts the conflict.

**Race between two different requests with one key.** When A and B arrive at the same moment, the `SET NX` in the Lua script decides who gets the key: exactly one of them creates it. The other one sees the key in state `inflight` with a different fingerprint. The state machine checks the fingerprint before the state, so it answers 422, not 409: there is nothing to wait for, because B can never become a repeat of A.

## Signals and what they mean

- **Outcome of the second request** (per pair, tagged by case): `replayed` = the API treated B as A; `rejected` = 422; `accepted_again` = B was produced as a new event; `a_won` / `b_won` = which side of a race got the key. One case should always give one outcome; a case split between two outcomes would mean the decision depends on timing.
- **`ep_idem_requests_total{result}`** (cumulative counter, take the difference over a pass): `new`, `replayed`, `payload_mismatch` (the 422s), `in_progress` (the 409s), `disabled` (IDEM off), `fail_open` / `fail_closed` (Redis could not be used: a pass with these says nothing about fingerprints).
- **Records in Kafka per case**: one per pair if the API stopped every B, two if it did not. The API's `ep_kafka_messages_acked_total` gives the total; the per-case split needs the keys of the topic.
- **`ep_sink_duplicates_total`** and **`ep_sink_conflicting_duplicates_total`** (cumulative): duplicates are copies of a stored key; conflicts are the subset with a different hash. With the API check on, both should stay at zero in a correctness test: nothing reaches the sink twice.
- **Rows per case, and which content was stored**: one row per event_id. Where B's content is visible in the row (a field value, an array order, a type), it shows whether the stored row is A's or B's.
- **Latency of the second request**: a replay or a 422 is one Redis round trip and no Kafka write, so it should be much cheaper than a produce (which waits for the Kafka ack with acks=all).

## Pitfalls

- **Building B with `JSON.stringify` hides the difference.** Number forms (`10.0`), escapes (`é`) and some big numbers exist only as text; serialising a JavaScript object rewrites them. Those cases have to be built by editing A's text, and a test should fail loudly if the edit did not happen.
- **A case can fail before the idempotency check.** If B does not pass DTO validation (bad UUID, `occurred_at` out of the skew bounds), the API answers 400 or 422 for another reason and no key is used. A 422 is only "key reused" if the reason (or `payload_mismatch`) says so.
- **A Redis failure looks like a canonicalisation result.** With fail-open, B would be produced without any check and look like `accepted_again`. Fail-closed turns it into a visible 503, and `fail_open` / `fail_closed` must be zero for a pass to count.
- **The race outcome depends on timing.** Which of A and B wins is up to the network and the event loop; only "exactly one wins" is a property of the design. A small number of race pairs can also hide a rare 409 or double accept, so the race needs enough pairs.
- **Byte equality in the database is not event equality.** `jsonb` reorders keys and drops whitespace, `uuid` drops letter case. A row cannot show most of the cosmetic differences, so "which body was stored" is only answerable for the cases whose difference survives parsing.
- **Counting Kafka records with a consumer group moves offsets and leaves groups behind.** Reading each partition by assignment, up to its end offset, gives an exact count without side effects.
- **k6 stat panels over `$__range` mix passes** if the time range covers more than one pass. Zoom to one pass first.
