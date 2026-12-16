# R14 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

What does the client's retry rule after a 429 do to the platform during an overload? The limiter caps what a tenant
gets in, but the server still has to receive and refuse whatever the client sends. R14 drives the same demand spike
through four client behaviors and compares the offered load, how long the 429s last after the spike, what the client
delivered, and what a neighbor tenant felt. The result decides what the EventPulse SDK must do: honor `Retry-After`,
add jitter, cap retries. It also shows which of those three actually carries the weight.

## Hypothesis

Clients that ignore `Retry-After` and retry immediately amplify the load: many times more requests than events,
overload lasting long after the spike, and a slower node for everyone. Honoring `Retry-After` with jitter, and capping
retries, drains the overload.

## Predictions (written before the run)

Setup numbers:
- limit L = 200/s with a burst of 200;
- demand 150 events/s, then 600/s for 30 s, then 150/s for 50 s;
- 27 000 events per run (9 000 at the base rate + 18 000 in the spike).

**Capped clients during the spike** (`immediate-cap`, `honor`, `honor-jitter`; at most 4 requests per event). In the
saturated steady state the offered rate r satisfies r = 600 × (1 + p + p² + p³), where p = 1 − 200/r is the chance a
request is refused. Solving gives r ≈ 2 075 req/s and p ≈ 0.90. That is about **3.5× the demand** during the spike,
and about **2.6× over the whole run** (≈ 9 000 + 62 000 requests for 27 000 events). Events given up ≈ 600 × p⁴ ≈
400/s during the spike, about 12 000 per run. Delivered ≈ 15 000 per run (base demand + 200/s + the burst).

1. **The cap, not the pacing, sets the amplification.** The three capped clients offer about the same ~2 000 req/s
   in the spike (within 10 %), because in a saturated steady state the waiting only shifts retries in time.
2. **Pacing sets how long the 429s last.**
   - `immediate-cap` gives up within milliseconds, so the 429s stop within about 1 s of the spike's end (the ramp-down
     stage): `settle_s` ≈ 1.
   - `honor` retries at +1, +2 and +3 s, so its 429s go on for about 3 s: `settle_s` ≈ 3.
   - `honor-jitter` retries up to 3 × (1 + U[0,1)) s later, so its 429s go on for about 4–6 s.
   - The honoring clients deliver slightly more of the late spike events, because they retry into the recovery
     phase's spare capacity.
3. **`honor` vs `honor-jitter` in the spike**: almost the same. Refusals here are spread evenly over time, so a +1 s
   shift does not create a herd. Jitter should matter only right after the burst is used up (the first second of the
   spike), visible as a sharper 429 peak 1 s later for `honor`.
4. **`immediate` (no cap, 30 s deadline): a retry storm.**
   - The backlog grows by about 400 events/s, and each backlogged event loops on the server as fast as it answers.
     The offered rate rises to what the node can refuse: **≥ 10 000 req/s, amplification ≥ 10×**.
   - The node's 2 cpus saturate, and Redis commands rise by the same factor.
   - The 4 000 VUs are exhausted about 10 s into the spike, after which k6 drops iterations.
   - After the spike, the spare 50/s cannot drain a backlog of thousands, and new events join it. The 429s stop only
     when the backlog ages out at the 30 s deadline: `settle_s` ≈ 30 or more (a metastable tail).
5. **Neighbor**: p99 stays near its idle value (a few ms) for the capped clients. With `immediate` it rises by an
   order of magnitude while the node is saturated, but with no failures, because its own limit is never hit.

## Setup (planned)

| Item | Value |
| --- | --- |
| Server | one ingest-api on :8001 (cpus 0,6), `LIMITER_MODE=direct`, token bucket, `LIMITER_FAILURE_POLICY=local`; Redis `ep-redis` |
| Tenants | `r14_t` 200/s burst 200 (the clients); `r14_n` 1000/s (the neighbor, 50 req/s, no retries) |
| Demand | 150 → 600 (30 s) → 150 (50 s) events/s; 10 s warm-up; same `event_id` on every retry |
| Clients | `immediate` (no wait, until 30 s old), `immediate-cap` (no wait, 3 retries), `honor` (Retry-After, 3 retries), `honor-jitter` (Retry-After + U[0,1 s), 3 retries) |
| Sysctls | none changed |
| Generator | k6 `ramping-arrival-rate` (clients, up to 4 000 VUs) + `constant-arrival-rate` (neighbor) on cpus 1,2,3,7,8,9 |
| Matrix | 4 clients × 3 repeats = 12 runs of 90 s, rotated order; about 21 min |
| Dashboard | [R14 - Client behavior after 429](../../../../infra/observability/dashboards/stage-5/R14%20-%20Client%20behavior%20after%20429.json) |
| Versions | filled in after the run from env.txt |

## Method (planned)

1. Seed both tenants through admin-api. Then, per run:
   1. Start a fresh node.
   2. Delete the tenants' limiter keys.
   3. Run k6 for 90 s.
   4. Read the lap JSON (k6 counters) and Prometheus (peak node and Redis CPU).
   5. Stop the node.
2. Headline: per client, the median of 3 repeats of `amplif`, `spike_req_s`, `settle_s`, `delivered`, `gave_up` and
   `nb_p99_ms`.
3. Discard criteria, decided now:
   - `resp_other` > 1 % of requests (the node failed, not the limiter);
   - a limiter fallback during the run;
   - dropped iterations in a capped-client run (k6 did not send the demand);
   - for `immediate`, k6 cpus at 100 % (then its numbers are a lower bound, and are reported as such, not discarded).

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
