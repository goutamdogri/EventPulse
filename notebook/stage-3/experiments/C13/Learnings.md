# C13 Learnings: client clocks, skew bounds and the role of received_at

An event has two times. `occurred_at` is when the thing happened, by the **client's** clock. `received_at` is when the API got it, by the **server's** clock. Every time-based query (last hour, per day, newest event, retention) is written against one of them. The server clock is one clock I control and keep in sync. The client clocks are thousands of clocks I do not control: a phone with a dead battery boots in 1970, an IoT box resets to 2000, a test script hard-codes 2099, a time-zone bug adds 24 hours. If those values are stored as they are, they end up in the same table as the good ones and every query over `occurred_at` has to live with them.

The path of one skewed event through EventPulse:

1. The client sends `occurred_at` with a zone. The API normalizes it to UTC and milliseconds (S3-F8). It does not "correct" the value: there is no way to know what the right time was.
2. The API sets `received_at` from its own clock and compares the two. If `occurred_at` is more than 300 s after `received_at`, or more than 365 days before it, the event gets a 422 and nothing else happens: no idempotency key, no Kafka record, no row.
3. Otherwise the event is produced to Kafka with both times (Avro `timestamp-millis`, a 64-bit count of milliseconds since 1970).
4. The sink stores whatever the record says. It has no bounds of its own, on purpose: a replay of old data, or a record that waited on a retry tier, must still be stored later.
5. Later, an analytics table (ClickHouse in a later stage) puts each row in a partition chosen from a time column, and drops old partitions by a TTL on a time column. Which column is chosen decides where the skewed rows go.

See also: `docs/api-contract.md` ("Time fields", "Clock-skew bounds (422)"), `docs/delivery-guarantees.md` (G5 late and out-of-order data), [C2 Learnings](../C2/Learnings.md) (lateness and arrival order). Hypothesis and predictions: [Explanation.md](Explanation.md).

## Concepts

**Clock skew.** The difference between two clocks at the same instant. A client clock "ahead" by 30 s says 12:00:30 when the server says 12:00:00. Skew is different from **lateness**: a late event is one whose `occurred_at` is correct but which arrives later (offline phone, retry). From the server, both look the same: `received_at - occurred_at` is large, or negative. The server cannot tell "correct but late" from "wrong clock", which is why the bounds are generous in the past (late is legitimate) and tight in the future (an event cannot arrive before it happened).

**Negative lateness.** `received_at - occurred_at < 0` means the event claims to be from the future. Small negative values (seconds) are normal clock drift, even with NTP (Network Time Protocol, which keeps clocks within milliseconds when it works). Large negative values are a broken clock. EventPulse accepts up to 300 s ahead and counts those events in `ep_event_ahead_total`.

**Common broken clock values.** 1970-01-01T00:00:00Z is Unix time 0: a device whose clock was never set reports it. 2000-01-01 is the default of many real-time-clock chips after the battery dies. A whole day off is a time-zone bug (a local time sent as UTC, or the offset applied twice). A whole year off is a wrong year field. These are the classes the experiment sends.

**Validation bounds (the C13 policy).** Two limits checked at the API against `received_at`: `OCCURRED_AT_MAX_FUTURE_S` (300) and `OCCURRED_AT_MAX_PAST_DAYS` (365), both inclusive. Why at the API and not at the sink: the API knows the moment of arrival, and a rejection there can still reach the client as a 422 it can act on. The sink sees the record minutes or days later (retry, replay), so comparing with "now" there would reject good data. Why 365 days and not 1 day: late events are a promise (G5, stored regardless of lateness); the past bound only stops values that cannot be real.

**422 vs 400.** A 400 is a malformed request (no zone, not a date). A 422 is a well-formed request whose content is not acceptable. The skew rejection is a 422 with a `reason`, and it uses no idempotency key, so the client can fix its clock and send the same `event_id` again.

**received_at as the trusted time.** `received_at` comes from one clock and only moves forward (up to small server clock corrections). That makes it the safe column for anything operational: "what arrived in the last hour", ingest-rate charts, partitioning, retention. `occurred_at` is the right column for the meaning of the data ("what happened on Monday"), but only as good as the client clocks.

**Partitioning by a time column.** A large table is split into partitions (parts of the table stored separately), one per month or day of some time column. ClickHouse `PARTITION BY toYYYYMM(occurred_at)` makes one partition per month of event time. Every distinct month in the data creates a partition: one event from 1970 creates a 1970-01 partition that holds a single row. Many tiny partitions cost files, merges and metadata. Partitioning by `received_at` puts all rows of today in today's partition, whatever their `occurred_at`.

**TTL (time to live) on a time column.** `TTL occurred_at + INTERVAL 90 DAY` tells ClickHouse to delete a row 90 days after its event time. A row with `occurred_at` in 1970 is already expired when it is written, so it is deleted at the next merge: data lost silently. A row from 2099 is never deleted. The same TTL on `received_at` keeps every row exactly 90 days after it arrived.

**Time-based queries that break.** "Last hour" written as `occurred_at >= now() - 1 h` has no upper bound, so every event from the future is counted as recent, today and every day until 2099. "Newest event" (`max(occurred_at)`) becomes 2099 for that tenant. A chart from `min` to `max` of `occurred_at` spans 1970 to 2099: 129 years of empty buckets with today's data squeezed into one pixel. A histogram of lateness with a top bucket of 30 days cannot tell 31 days from 56 years.

**Avro `timestamp-millis`.** A `long` (64-bit signed) of milliseconds since 1970-01-01 UTC. It holds every year in this experiment (1970 is 0, 2099 is about 4.07 x 10^12). So the wire format is not a limit here; only the policy is.

## Signals and what they mean

- `ep_event_rejected_total{reason="future"|"too_old"}` (API, counter, take a difference): events turned away by the bounds. In a healthy system near 0. A steady non-zero rate from one tenant means a client with a broken clock. A sudden jump for all tenants more likely means the **server** clock moved.
- `ep_event_ahead_total` (API, counter): accepted events with `occurred_at` after `received_at`. A few is normal drift. Many means clients ahead of the server, or the server behind.
- `ep_event_lateness_seconds` (API, histogram, buckets 1 s to 30 days): `received_at - occurred_at` of accepted events. Negative values are counted as 0, and anything over 30 days lands in `+Inf`. A quantile that sits exactly on 2,592,000 s (30 days) is not a measurement: it is the top edge of the buckets, and it means "more than 1 % (for p99) is older than 30 days, by an unknown amount".
- `ep_sink_lateness_seconds` (sink, histogram, same buckets): the same quantity from stored rows. It should follow the API one. A difference would mean a time field changed on the way.
- `ep_idem_requests_total{result="new"}` (API, counter): accepted new events. With the bounds on, accepted + rejected = sent.
- Stored rows per class and `occurred_at` exactness (SQL): the ground truth. The Prometheus signals above have no class label; only the stored rows can say which kind of skew got through.
- Distinct months / days of `occurred_at` (SQL): the number of partitions a time-partitioned table would create. 1 or 2 is healthy for a short run; more means skewed rows scattered across time.

## Pitfalls

- **Treating "late" and "skewed" as the same problem.** A tight past bound (say 1 day) would also reject real late events from an offline device, which G5 promises to store. The bounds are deliberately asymmetric.
- **Checking the bound against "now" anywhere but the API.** A replayed event from a year ago is still valid if it was valid when received. Only `received_at` is the right reference.
- **Margins around the bound.** The test client computes `occurred_at` from its own clock and the server compares with its own clock a few ms later. A test exactly at 300 s is flaky; exact edges belong to unit tests with a fixed clock.
- **The histogram ceiling.** A p99 of "30 days" hides everything older. Also the clamping of negative values to 0 means future events look perfectly on time in the lateness histogram.
- **A dashboard anchored on `max(occurred_at)`.** One event from 2099 moves the right edge of the chart, the "last seen" of the tenant and any "since newest event" logic for good, because the row stays.
- **Rows left behind.** Test rows with 1970 and 2099 timestamps stay in `events` after the experiment and can confuse later queries without a tenant filter.
- **The server clock.** Everything here assumes the server clock is right. If the server itself is off, the bounds reject good clients. NTP state belongs in the run's environment record.
- **ClickHouse is modelled, not measured.** Postgres `events` is not partitioned. Partition placement is computed with the same rule ClickHouse would use; real part counts and merge behaviour come later.
