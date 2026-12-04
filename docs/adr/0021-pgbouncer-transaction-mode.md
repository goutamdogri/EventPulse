# ADR 0021: PgBouncer in transaction mode for all request traffic; a separate session pool for locks and LISTEN

- **Status:** Accepted for Stage 6.
- **Date:** 2026-12-04
- **Author:** Goutam Dogri
- **Stage:** 6, requirement S6-F3 (step 1)
- **Affects:** `infra/compose/pgbouncer/` (new), `packages/pg` (new), every service's Postgres pool, `packages/outbox`
  (relay leader lock and LISTEN), `services/rule-engine` (leader lock), `tools/pg-migrate` (direct URL),
  [Postgres notes](../postgres-notes.md)

## Context

Every service process opened its own `pg.Pool` straight to Postgres. Postgres runs one backend process per
connection; it works best with a modest number of active connections, and Stage 6 multiplies processes (more API
nodes, a relay per shard, the migrator, partition maintenance). Doubling the services would double the server
connections, most of them idle most of the time.

A pooler multiplexes many client connections onto few server connections. How much it can share depends on its mode,
and the more it shares, the more session state it breaks. The codebase uses three session features: a session
advisory lock for single-leader election (outbox relay, rule engine), `LISTEN` (relay wake-up), and a
`statement_timeout` sent as a startup parameter (admin-api).

## Options

1. **Session pooling.** A client keeps one server connection for its whole connection lifetime. Everything works, but
   nothing is shared: an idle pooled client still holds a server connection, so it barely improves on no pooler.
2. **Transaction pooling everywhere.** A server connection belongs to a client only for one transaction. Best reuse.
   It breaks session advisory locks (the lock stays on a server connection other clients then get), `LISTEN`
   (notifications go to whichever connection did the LISTEN, which is no longer the client's), session `SET` (leaks to
   the next client), temp tables, `WITH HOLD` cursors and startup parameters. Named prepared statements used to
   break too; PgBouncer >= 1.21 tracks them at the protocol level (`max_prepared_statements`).
3. **Statement pooling.** Even multi-statement transactions break. Not usable for this code.
4. **Transaction pooling for request traffic, plus a session-mode entry per database** (`<db>_session`, small
   `pool_size`) used only by the few connections that need a session. The cost is a second, tiny pool per database.

## Decision

Option 4.

- PgBouncer 1.26 (`edoburu/pgbouncer`) in front of every Postgres (core/s1, directory, shards 2-4), dev and test
  databases. `pool_mode = transaction` by default; `<db>_session` entries with `pool_mode = session`.
- `packages/pg` is the only place a pool is built (`createPool`). It never sends startup parameters; per-transaction
  timeouts use `SET LOCAL` (`withTx({ statementTimeoutMs })`); single statements get a client-side `query_timeout`;
  PgBouncer's `query_timeout = 30 s` is the server-side backstop.
- The session URL (`DATABASE_URL_SESSION`) is derived from `DATABASE_URL` when it points at PgBouncer (`<db>` ->
  `<db>_session`) and used only for the relay's leader lock and LISTEN and the rule engine's leader lock.
- `server_reset_query = DISCARD ALL` for session pools: when a session client dies, its advisory locks and LISTENs are
  released before the server connection is reused. Without it a crashed leader would keep the lock forever.
- Migrations and admin tools connect to Postgres directly (`DATABASE_URL_DIRECT`): node-pg-migrate holds a session
  advisory lock for the whole run.
- Startup parameters other than `extra_float_digits` are refused, not ignored, so a client relying on one fails
  loudly.
- A lint test (`tests/sharding/test/pgbouncer-lint.spec.ts`) keeps the incompatible patterns out of the code.

## Consequences

- Server connections to the core Postgres are bounded by the pool sizes (52 + reserves for dev + test entries)
  regardless of how many service processes run.
- The admin API's 5 s limit on reads is now enforced by the client (`query_timeout`): the client stops waiting, but
  the server keeps running the statement until PgBouncer's 30 s `query_timeout`. Writes keep a real server-side limit
  (`SET LOCAL statement_timeout` in the transaction).
- A session-pool client holds a server connection for as long as it lives (2 per relay, 1 per rule engine). That is
  the price of the leader locks; it does not grow with request load.
- PgBouncer is single-threaded and is now on every request path: one core is its ceiling (S1 measures it), and it is
  a single point of failure on this machine (Stage 7 runs it per node or as a sidecar).
- Named prepared statements work through PgBouncer (tested), but nothing in the code needs them today.
