# C2 Learnings: event time, arrival order and lateness

An event has two times. **Event time** is when the thing happened on the client (`occurred_at`). **Processing time** is when the system saw it (`received_at` at the API, `stored_at` at the sink). In a perfect world they are close and in the same order. In a real one they are not: a phone is offline for an hour and then uploads its backlog, a client batches events and sends them in whatever order its buffer holds, a record waits on a retry tier while newer ones go past, Kafka partitions are read in parallel so records from different partitions interleave. So events arrive **out of order** (arrival order differs from event-time order) and **late** (long after they happened). The path of one late event through EventPulse:

1. The client sends `POST /v1/events` with `occurred_at` from its own clock.
2. The API normalizes `occurred_at` to UTC milliseconds, sets `received_at` from its own clock, and checks the skew bounds (not more than 300 s in the future, not more than 365 days old). Inside the bounds, the event is accepted however late it is.
3. The record goes to Kafka with both times inside it. The partition is chosen by the key, not by time.
4. A sink inserts it with `ON CONFLICT (tenant_id, event_id) DO NOTHING`. The insert does not look at any other row and does not compare times, so it does not matter which events came before.
5. The row keeps `occurred_at` and `received_at` exactly as the API set them, and gets `stored_at` from the sink. Queries can choose which time they use.

See also: `docs/api-contract.md` ("Time fields"), `docs/delivery-guarantees.md` (G4 ordering, G5 late and out-of-order data). Hypothesis and predictions: [Explanation.md](Explanation.md).

## Concepts

**Event time vs processing time.** Event time answers "when did it happen", processing time answers "when did we hear about it". A business question ("how many readings per minute yesterday") is almost always about event time. A system-health question ("how many requests per minute did the API handle") is about processing time. Mixing them up gives an answer that looks fine and is wrong. Example: an event that happened at 10:00:50 and arrived at 10:01:30 belongs to minute 10:00 in event time and to minute 10:01 in processing time.

**Lateness.** `received_at - occurred_at`. It is a property of one event, not of the order. An event can be late and still arrive in order (if everything before it was even later), and an event can arrive out of order with very little lateness. In C2 the on-time events are already up to about 200 s old when they arrive, because the whole dataset happened before the pass started; the "late" ones are an extra 1 min, 1 h or 24 h older.

**Out of order.** Event A happened before event B, but B arrived first. How out of order a stream is can be described by how far behind the newest event seen so far a new arrival is (in event time). A fully shuffled stream of 100 s of data has arrivals up to 100 s behind; a stream with a 24 h late event has one arrival 24 h behind.

**Set semantics.** A write is order-insensitive when the final state depends only on the set of events, not on the order they arrive. "Insert if the key is not there yet" is a set operation: any order of the same distinct events ends with the same rows. Two things break it: an update that depends on what is already stored ("last write wins" on a column, a running counter that is updated in place), and conflicting duplicates (same key, different content), where the first one to be committed wins. EventPulse's sink has only the second case, and only for a producer bug.

**Order-sensitive computation.** A query or a streaming job whose answer depends on arrival order. Typical ones:
- bucketing by `received_at` instead of `occurred_at` (puts late events in the wrong bucket),
- "last value per key" taken from the last row that arrived (a late event overwrites a newer value),
- "first seen" times, sessions cut by arrival gaps, running totals emitted as they go.

The data can be perfect and the answer still wrong.

**Tumbling window.** Fixed, non-overlapping time buckets (every minute, every hour). A per-minute count is a tumbling window of 1 minute. The question for a streaming system is when a window's count is final and can be emitted.

**Watermark.** A streaming system's guess of "event time has reached T: I do not expect more events older than T". A simple watermark is the newest `occurred_at` seen so far, minus an **allowed lateness** A. When the watermark passes the end of a window, the window is closed and emitted. An event that arrives later than that for its window is dropped, or sent to a side output, or used to correct the window, depending on the policy. A larger A loses fewer events but delays every result by A. This is exactly the trade-off Stage 4 has to choose. Example: with A = 1 min, an event that arrives when the newest event seen so far is 90 s newer than it is dropped; with A = 1 h it is kept, but every window is emitted an hour late.

**Clock skew bounds.** The client's clock can be wrong (a phone set to 1970, a device whose clock is 5 minutes fast). The API accepts `occurred_at` only within 300 s ahead of and 365 days behind `received_at`. These bounds do not limit lateness in any useful sense (365 days is huge). They only stop broken clocks from putting rows in absurd places. Late data inside the bounds is stored, because whether it should still count is a decision for the query layer, not for storage.

**Fingerprint of a dataset.** A hash of all rows in a fixed order (here: the event index, `occurred_at` relative to the start, the payload, sorted by index). Two datasets with the same fingerprint are the same, byte for byte, in those columns. It turns "compare 100,000 rows" into "compare one string", and works across runs that used different event-id prefixes. It deliberately leaves out `received_at` and `stored_at`, which are supposed to differ between runs.

## Signals and what they mean

- **Stored rows vs the expected dataset** (SQL). Missing, extra, wrong `occurred_at`, wrong payload, all counted against the dataset rebuilt from the same formulas. Healthy: all 0, and the same fingerprint in every variant. Anything else means storage depends on arrival, which would break G5.
- **`ep_event_lateness_seconds`** (API histogram, cumulative). One observation per accepted event, the value `received_at - occurred_at`, clamped at 0 for clocks ahead. Buckets from 1 s to 30 days, so it shows the shape (seconds vs hours vs days) but not exact values. To read a share: rate of one bucket divided by the rate of the count.
- **`ep_sink_lateness_seconds`** (sink histogram). The same quantity per newly stored row. It should follow the API one: both read the same two times that travel in the record.
- **`ep_event_freshness_seconds`** (sink histogram). `stored_at - received_at`: how long the pipeline took. It has nothing to do with lateness: a 24 h late event should be stored as fast as an on-time one.
- **`ep_event_rejected_total{reason}`** (API counter, cumulative). Events refused with 422 by the skew bounds. Healthy for C2: 0. One rejection means a missing row.
- **`ep_event_ahead_total`** (API counter). Accepted events with `occurred_at` after `received_at`. Healthy for C2: 0.
- **Watermark drops** (SQL, per allowed lateness). How many events a watermark-based job would have dropped, given the arrival order that really happened. It goes down as the allowed lateness goes up. 0 means arrival order was good enough for that allowed lateness.
- **Misbucketed events** (SQL). Events whose processing-time minute differs from their event-time minute. It grows with lateness, not with disorder.
- **Wrong "last value" keys** (SQL). Keys where the last arrival is not the newest event. 0 only when arrival order matches event-time order for the last events of each key.
- **k6 `c2_sent{late_class}`** (k6 counter). Events really sent per class. It must add up to the dataset size, or the stored data cannot match.

## Pitfalls

- **Lateness is not disorder.** A query that is wrong because of lateness (bucketing by `received_at`) is wrong even with a perfectly ordered stream. Do not blame the shuffle for it.
- **The sort order of the "ordered" control.** "Ordered" means sorted by `occurred_at`, so the 24 h late events are sent first. Sorting by index instead would make the late events arrive out of order and the control would not be a control.
- **Ties in `received_at`.** At 1000 req/s, several events can get the same millisecond. Any "arrival order" taken from `received_at` has ties, and how they are broken is arbitrary. The watermark query only lets an event see rows at least 1 ms older for this reason.
- **Event ids and timestamps must be reproducible.** If `occurred_at` were taken from the clock when the request is sent, the dataset would be different in every variant and there would be nothing to compare. The dataset is built from the index and one base time.
- **Shuffling across many VUs.** k6 runs iterations on many VUs at once, so even "ordered" arrives with a little jitter (a few ms). That shows up as a few watermark drops with 0 allowed lateness, and is not a bug in the API.
- **Kafka partitions reorder too.** With key = event_id, events go to 6 partitions that are read in parallel. The order rows are stored in (`stored_at`) is not the order they were received. `received_at` is the arrival order at the API, and that is the one the naive queries use.
- **Backdated `occurred_at` vs really sending late.** Setting `occurred_at` 24 h back produces real 24 h lateness as the system measures it (`received_at - occurred_at`), but the event still arrives in the same minute as its peers. Only a real wait (the held pass) makes late events physically arrive after newer data is already stored. A real 1 h or 24 h wait is not practical in a test, so those classes exist only as backdated.
- **Histogram buckets are coarse.** A p50 of "between 60 and 300 s" is all `ep_event_lateness_seconds` can say. Exact per-class numbers come from the stored rows.
- **The verdict needs lag 0.** Running the comparison before the sink has stored everything shows "missing" rows that are only in flight.
