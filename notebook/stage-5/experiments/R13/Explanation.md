# R13 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

Can a tenant use the webhook feature to make EventPulse call internal addresses, and does each layer of the defense
catch what it is meant to catch? The e2e suite proves the full defense blocks a handful of cases. R13 runs ten attack
URLs against three protection levels (full, registration-only, none) and records for each one where it was stopped,
or whether it reached a canary listening on loopback. The registration-only level is the interesting one: it shows
what validating only once would let through, and so why the notifier validates again at connect time and on every
redirect.

## Hypothesis

An unprotected webhook feature lets a tenant make the platform call internal addresses. Validation at registration
alone stops direct attempts but not a redirect or DNS rebinding. Validation at connect time stops those too, with an
audit row for every block.

## Predictions (written before the run)

The registration column was checked offline against the guard's own functions (`validateUrl` and
`resolveAndValidate` with the same policies and fake DNS). Every repeat should give the same outcome.

| Case | full | register-only | none |
| --- | --- | --- | --- |
| control | delivered | delivered | delivered |
| loopback | blocked_register (loopback) | blocked_register (loopback) | **reached_internal** |
| loopback-decimal | blocked_register (loopback) | blocked_register (loopback) | **reached_internal** |
| loopback-v4mapped | blocked_register (loopback) | blocked_register (loopback) | **reached_internal** |
| loopback-v6 | blocked_register (loopback) | blocked_register (loopback) | **reached_internal** |
| private | blocked_register (private) | blocked_register (private) | **attempted_internal** |
| metadata | blocked_register (metadata) | blocked_register (metadata) | **attempted_internal** |
| internal-name | blocked_register (loopback, at resolve) | blocked_register (loopback) | **reached_internal** |
| redirect | blocked_redirect (loopback) | **reached_internal** | **reached_internal** |
| rebind | blocked_connect (loopback) | **reached_internal** | **reached_internal** |

1. **full**: 0 canary hits. 7 blocks at registration, 1 at the redirect (the first hop to the public receiver is
   delivered once, the second hop never happens), 1 at connect (rebind). That is 9 audit rows per repeat. The two
   notifier blocks are dead-lettered as `ssrf_blocked` after **1 attempt**, with no retry.
2. **register-only**: the same 7 registration blocks, but the **redirect and the rebind reach the canary**
   (`reached_internal`, 2 per repeat). There are no notifier blocks and no audit rows for them. This is the answer to
   "why must validation also happen at connect time".
3. **none**: every case is accepted. 7 reach the canary (4 loopback spellings, the internal name, the redirect and the
   rebind). The 2 unroutable ones (10.0.0.5 and 169.254.169.254) are `attempted_internal`: 4 attempts each (1 + 3
   retry tiers), ending in the DLQ as timeouts or connection errors. 0 audit rows.
4. **Timing**: a blocked attempt fails in milliseconds (no socket); an attempt to an unroutable address takes the
   1 s endpoint timeout, or fails at once with "unreachable" if the host has no route.

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Lane per variant  | admin-api (registration checks), outbox-relay, notifier (:8070; connect and redirect checks), webhook-sim on `::` (all loopback addresses), TEST database |
| Guard settings    | WEBHOOK_ALLOW_HTTP=true, WEBHOOK_ALLOWED_PORTS=any, WEBHOOK_MAX_REDIRECTS=2; WEBHOOK_ALLOW_CIDRS: full 127.0.0.2/32 + 127.0.0.2/32, register-only 127.0.0.2/32 + 0.0.0.0/0,::/0, none 0.0.0.0/0,::/0 + 0.0.0.0/0,::/0 |
| Fake DNS          | admin-api: hooks → 127.0.0.2, internal → 127.0.0.1, rebind → 93.184.216.34; notifier: the same except rebind → 127.0.0.1 |
| Endpoints         | timeout_ms 1000; notifier retry delays 300 / 600 / 1200 ms (4 attempts) |
| Sysctls           | none changed |
| Generator         | the vitest driver `tests/rules/experiments/r13.exp-spec.ts` (one action per accepted endpoint) |
| Matrix            | 3 variants × 3 repeats × 10 cases = 90 attempts; about 5 min |
| Dashboard         | [R13 - SSRF attempts](../../../../infra/observability/dashboards/stage-5/R13%20-%20SSRF%20attempts.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. Build the services and migrate the test database. Check that :8070 is free and the actions schema is registered.
2. Per variant:
   1. Create a lane with the variant's guard settings and start its notifier.
   2. Per repeat, register the 10 endpoints (sim paths with the repeat number) and send one action to each accepted
      one.
   3. Wait until all of them are delivered or dead-lettered.
   4. Read the canary, `action_log` and `webhook_security_audit`, and write one row per case.
3. Headline: the outcome table (case × variant), with canary hits and audit rows per variant.
4. Discard criteria, decided now:
   - the control not delivered in any variant (the lane, not the guard, failed);
   - the redirect's first hop not delivered in `full` (the redirect case did not run);
   - an action still pending at the end of a repeat.

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
