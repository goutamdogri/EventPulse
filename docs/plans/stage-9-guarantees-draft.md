# Stage 9 guarantees G34-G39 (draft, waiting for their test runs)

The plan's rule is that a guarantee is written into [delivery-guarantees.md](../delivery-guarantees.md) **only from
passing tests**. These six claims are written; their proving tests exist and carry the ids below in their titles; but
the suites have not run since (step 11 was done without the stack, see
[stage-9-deferred-runs.md](stage-9-deferred-runs.md)). They live here, outside the checked document, so
`make guarantees` does not check claims nobody ran.

**To promote them** (deferred run D11.3): run `make realtime-int-test` and `make realtime-e2e` (they write the stamped
reports `realtime-int` and `realtime-e2e`), fix what fails, then move the six sections below into
`docs/delivery-guarantees.md` after G33, add `'realtime-int', 'realtime-e2e'` to `REQUIRED_SUITES` in
`tools/guarantee-check/src/cli-config.ts`, add the realtime row to "How this is checked", and run `make guarantees`.
A claim whose test fails is not promoted until it passes, or is narrowed to what the tests show.

| Id | Suite | Test |
| --- | --- | --- |
| G34.replay | realtime-int | auth: valid ticket -> hello; the same ticket again -> 401 replayed |
| G34.forged | realtime-int | auth: expired, foreign-key and tampered tickets -> 401 |
| G34.tenant-field | realtime-int | auth: a tenant field in a frame -> error forbidden |
| G34.datapath | realtime-int | datapath: another tenant subscribed to the same type never sees this tenant's series |
| G34.resume | realtime-int | resume: another tenant presenting the session -> tenant_mismatch |
| G34.alerts | realtime-int | alerts: tenant isolation on the channel and the API |
| G35.throttle | realtime-int | throttle: 2,000 records/s -> <= 41 frames per subscriber in 10 s, final view = state |
| G35.flood | realtime-int | flood: 100x input for 30 s, <= 4 frames/s, final views equal the store |
| G36.bounded | realtime-int | backpressure: a WS client that stops reading: buffer bounded, closed 4009, RSS bounded |
| G36.isolation | realtime-int | backpressure: 50 healthy clients keep 4 Hz while a stalled one exists |
| G36.sse | realtime-int | backpressure: SSE stalled reader, the same policy |
| G37.gap | realtime-int | resume: a lost update -> gap seen, resync, snapshot, equal to the state |
| G37.base | realtime-int | resume: the client always ends equal to the state, never applying on a wrong base |
| G37.resume | realtime-int | resume: network drop, resume, no gap or duplicate |
| G37.query-api | realtime-e2e | pipeline: ingested events over WS agree with the Query API |
| G38.commit | realtime-int | alerts: PENDING then FIRING reach the subscriber as they commit |
| G38.api | realtime-int | alerts: RESOLVED; /v1/alerts and /v1/alerts/history agree with the channel |
| G38.restart | realtime-int | alerts: a fresh gateway lists the firing alert in its first snapshot |
| G39.stalled | realtime-int | status: processor stopped -> stalled over WS and SSE; resumed -> live |
| G39.offline | realtime-e2e | status: gateway frozen -> offline after 2 x heartbeat; reconnect -> live |

---

### G34 No cross-tenant data on the realtime path
- Claim: a realtime connection only ever receives data of the tenant its ticket names: aggregates, alerts, usage, resumed frames and snapshots. A ticket is accepted once (replayed, expired, unknown-key and tampered tickets are refused with 401), and no client frame can choose a tenant.
- Conditions: `TICKET_SINGLE_USE=true` and `TICKET_REPLAY_POLICY=closed` (the defaults); the ticket key ring shared by query-api and the gateways only.
- Mechanism: the tenant is taken from the HMAC-signed ticket at the handshake and is the only input of every routing key (group, snapshot cache, resume store); a frame with any tenant-looking field is `error forbidden`; single use is a Redis `SET NX` on the ticket id; a resume of another tenant's session is `tenant_mismatch` ([realtime-protocol.md §3](../realtime-protocol.md#3-authentication-and-limits), ADR 0034).
- Proved by: [test: G34.replay] [test: G34.forged] [test: G34.tenant-field] [test: G34.datapath] [test: G34.resume] [test: G34.alerts]
- Not guaranteed: anything with `TICKET_SINGLE_USE=false` or the open replay policy while Redis is down (a ticket may then be used twice, by the same tenant); a leaked ticket used within its 30 s lifetime before its owner.

### G35 Bounded update rate per subscription, whatever the input rate
- Claim: a subscription receives at most its rate (`GW_RATE_HZ`, 4, or the client's lower `max_hz`) of update frames per second however fast its input changes, every frame carries the latest value of each changed key (latest wins), and when the input stops the client's view equals the gateway's state.
- Conditions: `GW_RATE_HZ` > 0 (0 is the unthrottled experiment knob); the event loop not stalled beyond a tick (a late tick sends once, never twice).
- Mechanism: the GroupScheduler: one dirty map per group of identical subscriptions, a phase grid per group, one flush per slot; changes of a key already dirty overwrite it (conflation); bounded frames split big changes over the next slots without breaking seq ([realtime-protocol.md §7](../realtime-protocol.md#7-throttling-and-conflation), ADR 0035).
- Proved by: [test: G35.throttle] [test: G35.flood]
- Not guaranteed: every intermediate value reaching the client (conflation drops them on purpose: a dashboard, not an audit log); a regular spacing of frames (a late tick can make two frames close together); data age under input above the gateway's read capacity (about 65,000 records/s per instance, [perf-budget.md](../perf-budget.md)).

### G36 Slow-client isolation and bounded per-connection buffers
- Claim: a client that reads slowly or not at all does not slow other clients (they keep their rate and send delay), and its server-side buffer stays bounded: it is paused (updates conflated into pending state), then closed with 4009 after the grace; the gateway's memory stays bounded. A slow but alive client gets one merged update per subscription when it catches up, equal to the state.
- Conditions: `GW_BACKPRESSURE=on` (the default); the buffer thresholds and the hard cap as configured.
- Mechanism: per-connection buffered bytes checked before each send: above HIGH the connection is paused and its subscriptions queue pending state (latest per key, bounded by `GW_PENDING_MAX_CELLS`, beyond it a fresh snapshot replaces it); past the grace or the hard cap it is closed; the scheduler never waits on a socket ([realtime-protocol.md §8](../realtime-protocol.md#8-backpressure)).
- Proved by: [test: G36.bounded] [test: G36.isolation] [test: G36.sse]
- Not guaranteed: anything with `GW_BACKPRESSURE=off` (the experiment knob: the buffer grows past the cap); a client kept on a congested network beyond the grace (it is closed and must reconnect).

### G37 Gap detection and resync: never applied on a wrong base
- Claim: every frame of a subscription carries a seq that grows by exactly 1; a client that sees a gap never applies the next update, asks for a resync and gets a snapshot; a resumed subscription replays the missed frames verbatim with no gap or duplicate, or says why not and sends a snapshot; after a quiet period the client's view equals the state, and the state equals the Query API.
- Conditions: the client follows the protocol (packages/realtime-protocol `SeqTracker`); resume within `GW_RESUME_TTL_MS` on the same gateway process for a replay (otherwise a snapshot).
- Mechanism: seq per subscription, a ring of the last frames per subscription (bounded in frames and bytes), the resume decision table, resync rate limit per subscription ([realtime-protocol.md §6](../realtime-protocol.md#6-sequencing-resume-and-resync)).
- Proved by: [test: G37.gap] [test: G37.base] [test: G37.resume] [test: G37.query-api]
- Not guaranteed: a replay after a gateway restart or on another instance (the client gets a snapshot, `other_instance`); equality with the Query API while windows are still open (both are eventually consistent views of `aggregates.out`).

### G38 Alerts on the realtime path are exactly the committed transitions
- Claim: the `alerts` channel shows an alert state only after the rule engine committed that transition, shows every committed transition's latest state per rule, agrees with `GET /v1/alerts` and `/v1/alerts/history`, and a gateway started afresh lists every firing alert in its first snapshot.
- Conditions: the outbox relay running; `GW_ALERTS=on` (the default).
- Mechanism: the rule engine writes the `alerts.changed` record in the transaction that commits the transition (shard outbox); the topic is compacted per rule and read from the beginning at start (readiness `alerts_warmup`); a record older than the one held is ignored, so relay duplicates never move an alert back ([realtime-protocol.md §4.5](../realtime-protocol.md#45-the-alerts-channel-stage-9-step-7-s9-f7), [rule-engine.md](../rule-engine.md#alerts-changed-stage-9)).
- Proved by: [test: G38.commit] [test: G38.api] [test: G38.restart]
- Not guaranteed: every intermediate transition reaching a client (latest per rule, conflated); the time between commit and display (the relay's and the gateway's lag).

### G39 Stale data is never presented as live
- Claim: when the pipeline stops producing (processor down, the gateway's reader behind) every connected client is told `stalled` (or `degraded`) within the status interval, heartbeats continue, and the client derives "stale" from the data age; when the gateway itself stops, the client derives `offline` after two missed heartbeats and reconnects; recovery returns `live` on the same connections.
- Conditions: the query-api freshness prober on (`FRESHNESS_PROBE`, the default; without it the status is `unknown`, never `live`); the client implements the derivation of [realtime-protocol.md §9.2](../realtime-protocol.md#92-what-the-client-derives) (the dashboard plan).
- Mechanism: pipeline status from probe watermarks, own lag and freshness, broadcast as `status` frames and on heartbeats; `dts` (data timestamps) on every update; offline from the heartbeat timer, not from the socket ([realtime-protocol.md §9](../realtime-protocol.md#9-status-and-data-age)).
- Proved by: [test: G39.stalled] [test: G39.offline]
- Not guaranteed: what a client that ignores `status` frames shows; staleness inside one status interval (the data may be up to `GW_STATUS_INTERVAL_MS` older than the indicator says).
