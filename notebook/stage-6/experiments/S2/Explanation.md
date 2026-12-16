# S2 Experiment explanations

Status: PRE-RUN. Written 2026-12-16 before any measured run. The sections after the marker are appended after the experiment.

## Purpose

I want to see, with numbers, which application patterns break when a client talks to Postgres through PgBouncer in
transaction mode, how they break (an error, a wrong answer, state leaking to another client, a stalled pool), and
which PgBouncer settings or code changes avoid each one. Stage 6 routes every service through PgBouncer in
transaction mode (S6-F3, ADR 0021) and keeps a small session pool only for leader locks and LISTEN, and a lint test
forbids session `SET`, session advisory locks and temp tables in request code. Once I have seen each pitfall happen
and not happen, I can explain why those rules exist, and decide for new code which pattern is safe in which pool.

## Hypothesis

Anything that lives in a Postgres session misbehaves when the session is shared per transaction, because the state
stays on the server connection while the client moves on to another one. Named prepared statements fail or run the
wrong text unless PgBouncer tracks them (`max_prepared_statements > 0`); a session `SET` leaks to whoever gets that
server connection next and is missing for its owner; a session advisory lock is unlocked on the wrong connection,
stays held forever, and lets two workers be leader at once, while a transaction-scoped advisory lock stays correct;
and clients left idle in a transaction pin server connections until the pool starves, which only
`idle_transaction_timeout` (or the code) can stop. Session mode and direct connections show none of this.

## Predictions (written before the run)

Common numbers: transaction pool 2, so the 8 clients (6 workers) share 2 server connections; every run starts with a
fresh PgBouncer; session pool 10 (no queueing in session mode).

1. **prepared, tx-mp0 (tracking off): broken.** After the first few operations both server connections have an
   `ep_probe`, prepared by whichever client got there first, with one of the two texts. From then on: a client that
   believes it prepared the statement sends only Bind/Execute and gets whatever text that connection has, so about
   half of its operations land on a connection with the other text, a wrong answer without an error; a client whose
   first Parse failed with `42P05` sends Parse again every time and fails every time, because both connections
   already have the name. I expect at least 30 % of all operations to be broken (wrong results plus `42P05`, a few
   `26000` at the start), with at least one wrong result. I do not know the exact mix.
2. **prepared, tx-mp200, session, direct: correct.** 0 errors, 0 wrong results. With tracking on PgBouncer prepares
   each of the 2 texts at most once per server connection: server parses about 2 texts x 2 connections = 4 per run,
   client parses = 8 (one per client connection).
3. **set, tx: state leaks.** After the 4 setters ran, each of the 2 server connections carries the `ep.owner` of the
   last setter that landed on it, and one of them carries client 0's `statement_timeout = 25ms`. Readers see a foreign
   owner on almost every operation that is not cancelled; a setter sees its own value only when it lands on the
   connection whose last setter was itself (about 1 in 4 to 1 in 2). About half of all operations land on the
   timeout connection, and their 30 ms `pg_sleep` is cancelled (`57014`) by a timeout they never set. So
   leaked_pct >= 50 % and cancel_leaked >= 30 % of the non-client-0 operations.
4. **set, tx-reset-always: no leak, everything lost.** `DISCARD ALL` after every transaction: readers never see a
   foreign value (reader_foreign = 0) and nobody is cancelled (cancel_leaked = 0), but setters lose their own value
   after the first transaction: setter_lost close to 100 %.
5. **set, session and direct: correct.** No foreign or lost values; client 0 is cancelled on every operation by its
   own timeout (cancel_self = its operations), nobody else is.
6. **advisory, tx-session-lock: two leaders and a leaked lock.** The unlock lands on the other server connection about
   half the time and returns false, so unlock_false is about 50 % of the unlocks; after the first false unlock the lock
   stays on one server connection, and every worker whose `pg_try_advisory_lock` lands on that connection gets `true`
   (re-entrant), also while another worker is still "leader". max_leaders >= 2, overlaps >= 10 % of the acquisitions,
   and after all workers disconnected at least 1 advisory lock is still held (on a pooled server connection).
7. **advisory, tx-xact-lock, session-mode, direct: correct.** max_leaders = 1, unlock_false = 0, 0 locks left after
   disconnect (session pool: `DISCARD ALL` on disconnect; direct: the backend exits). Acquisitions per run at most
   20 s / 50 ms = 400; I expect 300-400 in all three (the 10 ms retry sleep and round trips cost a little).
8. **idle_tx, stuck0 and stuck2 (off or 10 s): no visible effect.** 400 `SELECT 1` per second at well under 1 ms each
   need about 400 x 0.5 ms = 0.2 server connections; 3 free connections are plenty. p99 under 5 ms, 0 errors.
   With the 10 s timeout the 2 stuck clients are killed (stuck_killed = 2), off they commit at 50 s (stuck_committed = 2).
9. **idle_tx, stuck5-off: starvation with errors.** From 10 s to 50 s all 5 server connections are pinned. Every normal
   client waits 15 s (query_wait_timeout), gets an error, reconnects, waits another 15 s, gets another error, then
   waits about 10 s more until the stuck clients commit at 50 s: about 2 errors x 20 clients = 40 errors, a maximum
   latency near 15 s, and about 40 s x 20 slots/s x 20 clients = 16,000 skipped slots of 24,000, so ok_pct about 33 %.
10. **idle_tx, stuck5-t10: a shorter starvation, no errors.** PgBouncer kills the 5 stuck clients about 10 s after they
    went idle (stuck_killed = 5, stuck_committed = 0); normal clients wait about 10 s, which is under the 15 s
    query_wait_timeout: 0 errors, max latency about 10-11 s, about 10 s x 20 x 20 = 4,000 skipped slots, ok_pct about 83 %.
11. **What should not change.** The session and direct variants are correct in every case; no Lock waits in
    pg_stat_activity (all advisory calls are `try`); CPU stays low everywhere (this is not a load test).

## Setup (planned)

| Item              | Value |
| ----------------- | ----- |
| Server            | `ep-pg-s1` (postgres:15, cpuset 1,7,2,8, 2 cpus) and `ep-pgbouncer-s1` (PgBouncer 1.26.1, cpuset 0,6, 1 cpu), recreated before every run with: pool 2 (idle_tx 5), session pool 10, max_prepared_statements 200/0, server_reset_query_always 0/1, idle_transaction_timeout 30 (idle_tx: 0 or 10), query_wait_timeout 15 |
| Sysctls           | none |
| Route / generator | `driver.mjs` (Node 24, node-postgres 8) on cpus 3,9,4,10, connecting to the container IPs; an observer connection directly to Postgres |
| Matrix            | prepared 4 variants, set 4, advisory 4 (20 s each), idle_tx 5 (60 s each); 3 repeats, variants rotated per repeat; 51 runs, about 39 min; no probe runs |
| Dashboard         | [S2 - Transaction pooling pitfalls.json](../../../../infra/observability/dashboards/stage-6/S2%20-%20Transaction%20pooling%20pitfalls.json) |
| Versions          | filled in after the run from env.txt |

## Method (planned)

1. Start the monitoring containers; `./run.sh` starts `ep-pg-s1`, `ep-pgbouncer-s1` and its exporter and the
   pg-activity exporter, and records env.txt.
2. Every run: recreate PgBouncer with the variant's settings, wait 3 s, run the driver for the run's duration (it
   classifies every operation and writes the live textfile), then read the PgBouncer and Postgres numbers for the run
   window from Prometheus and append one row to `summary-<case>.tsv` with `analyze.py jsonrow`.
3. A variant is "correct" only if all 3 repeats have 0 broken outcomes; "broken" if every repeat shows the failure.
   Rates (broken_pct, leaked_pct, ok_pct) are reported as the median and range of the 3 repeats.
4. Discard rules, decided now: a run whose driver crashed or wrote no result; a run where `up{job="pgbouncer-s1"}`
   was 0 for more than one scrape inside the window (PgBouncer columns missing, the driver columns still count); an
   idle_tx run with skipped slots in the stuck0 variant (the driver itself could not keep the schedule).

<!-- ===== END OF PRE-RUN CONTENT. Everything below is appended after the experiment. ===== -->
