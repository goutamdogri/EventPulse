# W11 Learnings: an instant has one UTC time, a wall clock has many

An event happened at one **instant**. That instant can be written in many ways: `2026-11-28T00:00:00Z`, `2026-11-28T05:30:00+05:30` and `2026-11-27T16:00:00-08:00` are the same moment. A **wall-clock time** without an offset (`2026-11-28 00:00:00`) is not an instant at all: it means a different moment in every time zone, and in a zone with daylight saving time some wall-clock times happen twice and some never happen. EventPulse therefore turns every incoming time into an instant once, at the API (epoch milliseconds, shown as `...Z`), and does all windowing on those numbers: a 1h window is `[floor(ms / 3,600,000) x 3,600,000, + 3,600,000)`, with no time zone anywhere. Showing a window in someone's local time is done at the very end, for display. W11 feeds events around the places where time zones cause trouble and checks both halves of that claim: that UTC windowing gets them right, and that the shortcuts it avoids really get them wrong.

What happens to an event's time, step by step:

1. The client sends `occurred_at` with a zone: `Z` or `±hh:mm`. A time without one is rejected (400), because JavaScript would read it in the API host's local zone.
2. The API parses it into an instant and stores the normalized UTC form (`...Z`, milliseconds, truncated).
3. Kafka carries epoch milliseconds (Avro `timestamp-millis`); ClickHouse stores `DateTime64(3, 'UTC')`.
4. The processor assigns windows by integer division of the epoch milliseconds. Path A's views do the same with `toStartOfMinute` / `toStartOfHour` on UTC values.
5. A dashboard that wants local time converts window boundaries for display, or asks for windows aligned to the local zone, which only works if the local zone's offset is a whole multiple of the window size.

See also: [W3 Learnings](../W3/Learnings.md) for event time, watermarks and lateness, and [Explanation.md](Explanation.md) for the hypothesis and predictions.

## Concepts

### Instant vs wall-clock time

An instant is a point on the global timeline (epoch milliseconds). A wall-clock time is what a clock on a wall in some place shows. Converting a wall-clock time to an instant needs the zone, and for a zone with DST, sometimes a choice (ambiguous times) or an invention (times that do not exist).

### UTC offset and time zone

An offset (`+05:30`) is a fixed difference from UTC at one moment. A time zone (`Europe/Berlin`) is a set of rules that says which offset applies when: Berlin is `+01:00` in winter and `+02:00` in summer. An `occurred_at` with an offset is unambiguous; a zone name alone with a wall-clock time is not.

### Daylight saving time switches

Spring forward: the local clock jumps from 02:00 to 03:00, so 02:00 to 02:59 never happens and the local day has 23 hours. Fall back: the clock goes from 03:00 back to 02:00 (Berlin), so 02:00 to 02:59 happens twice and the day has 25 hours. In UTC nothing happens: every day has 24 hours.

### Half-hour and quarter-hour offsets

India is `+05:30`, Nepal `+05:45`. Local midnight there falls in the middle of a UTC hour. A UTC 1h window that contains local midnight belongs half to one local day and half to the next, so local days cannot be built exactly from UTC 1h windows; they need windows that divide the offset (15 min, or 1 min).

### Half-open windows

Every window is `[start, end)`: an event exactly at the boundary belongs to the new window, one millisecond before it to the old one. Boundary events at `-1 ms`, `0` and `+1 ms` test exactly that.

### Naive parsing

Reading `2026-11-28T05:30:00+05:30` as if it were `2026-11-28T05:30:00Z` (dropping the offset), or parsing a string without a zone in the host's local zone. The result is an instant shifted by the offset: a different window, often a different day.

### Time zone database

The rules for every zone (`tzdata`), updated several times a year when countries change their rules. Node (through ICU) and ClickHouse each ship a copy; local-time computations are only consistent if both have the same rules for the dates involved.

## Signals and what they mean

- **b_mismatch / a_mismatch = 0**: Path B and Path A assign every event to the window the epoch milliseconds say.
- **diffs_ref_b / diffs_ref_a = 0**: the two paths agree with the SQL reference.
- **naive_wrong_1h**: how many events a parser that ignores offsets would put in another hour (every event not written in `Z`).
- **utc_hours_in_day 23 / 25**: a DST day in local time.
- **labels_two_utc_hours = 1**: the fall-back hour; a "per local hour" chart that groups by the local label adds two hours together.
- **misattributed > 0 with diff = 0**: a local-day total built from UTC 1h windows that is right only because errors at both ends cancel.
- **ch_local_mismatch = 0**: ClickHouse's and Node's time zone rules agree for these days.

## Pitfalls

- **A string without a zone is a different instant on every server.** Reject it rather than guess.
- **Local days are not 24 hours.** "Events per day" in a DST zone has a 23-hour and a 25-hour day each year; per-hour averages over a local day need the real length.
- **Grouping by a local hour label merges the repeated hour.** Two different UTC hours become one row on the fall-back night.
- **Half-hour zones break hour-based rollups.** Building India's daily totals from UTC 1h windows moves the events of the first and last half hour to the wrong day; the totals can still look right if the errors cancel.
- **A non-existent wall time is still accepted with an offset.** `02:30+01:00` on the spring-forward night in Berlin is a perfectly good instant (01:30Z); the offset, not the zone, decides.
- **The offset of the repeated hour matters.** `02:30+02:00` and `02:30+01:00` on the fall-back night are an hour apart; a client that drops the offset loses which one it was.
