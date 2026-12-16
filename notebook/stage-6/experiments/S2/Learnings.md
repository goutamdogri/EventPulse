# S2 Learnings: session state and transaction pooling

A Postgres connection is more than a pipe for queries: it is a *session*, and the server keeps state on it. Settings
changed with `SET`, prepared statements, session advisory locks, `LISTEN` registrations, temporary tables and an open
transaction all belong to the server-side session (the backend process), not to the program on the other end. As
long as one client owns one backend, the two are the same thing and nobody notices. A pooler in transaction mode
breaks that: the client keeps its connection to PgBouncer, but between transactions its server connection is handed
to someone else, and the session state stays behind on the server connection.

The cycle, step by step:

1. Client A sends a statement. PgBouncer (transaction mode) takes a free server connection X and forwards it.
2. The statement changes session state on X (a `SET`, a `PREPARE`, `pg_advisory_lock`). The statement ends; with no
   transaction open, PgBouncer gives X back to the pool.
3. Client B's next statement gets X. It now runs with A's setting, can use A's prepared statement, and owns A's lock.
4. Client A's next statement gets server connection Y, where its setting, statement or lock does not exist.
5. Nothing tells the clients. Some cases fail with an error; some silently do the wrong thing.

The reverse problem: if a client keeps a transaction open and goes idle, it keeps its server connection the whole
time. A few such clients can take every server connection of the pool, and everyone else waits.

See also: [S1 Learnings](../S1/Learnings.md) (connections, processes and pooling),
`notebook/stage-1/learning/Postgres/5. postgres-locks.md`, `docs/adr/0021-pgbouncer-transaction-mode.md` (how
EventPulse handles these). Hypothesis and predictions: [Explanation.md](Explanation.md).

## Concepts

**Session state.** Everything Postgres remembers about a connection between statements. The ones tested here:
- *settings* (`SET search_path`, `SET statement_timeout`, custom settings like `ep.owner`): stay until `RESET` or
  disconnect. `SET LOCAL` instead lasts only until the end of the transaction, which is why it is safe in transaction
  mode.
- *named prepared statements*: a statement parsed once under a name, then executed many times with only new
  parameters.
- *session advisory locks*: application-defined locks on a number, held until unlocked or until the session ends.
- *an open transaction*: `BEGIN` without `COMMIT`/`ROLLBACK` yet.

**Extended query protocol: Parse, Bind, Execute.** Drivers like node-postgres send a query in three messages:
Parse (the SQL text, optionally with a statement name), Bind (the parameter values), Execute. With a *named*
statement the driver sends Parse only the first time on a connection and later just Bind/Execute with the name,
which saves parsing and planning. The driver remembers "I have prepared ep_probe on this connection": that belief is
wrong as soon as a pooler switches the server connection underneath.

**What can go wrong with a named statement on the wrong server connection.**
- The name does not exist there: error `26000` (`prepared statement "ep_probe" does not exist`).
- The name already exists there (another client prepared it): Parse fails with `42P05` (`already exists`).
- The name exists there *with another text*: Bind/Execute run the other client's query. No error; a wrong answer.

**PgBouncer prepared statement tracking (`max_prepared_statements`, PgBouncer >= 1.21).** PgBouncer reads the
protocol messages, remembers each client's named statements, and on the server uses its own names
(`PGBOUNCER_<n>`), preparing a statement on a server connection the first time a client needs it there. Clients keep
their names; collisions between clients disappear. The number is how many statements PgBouncer keeps prepared per
server connection (an LRU cache); 0 turns the feature off. Only protocol-level statements are tracked, not SQL
`PREPARE`.

**server_reset_query and server_reset_query_always.** The query PgBouncer runs on a server connection before giving
it to another client (here `DISCARD ALL`: drops settings, prepared statements, temp tables, releases session advisory
locks, `UNLISTEN *`). By default it runs only in session mode, when a client disconnects. `server_reset_query_always
= 1` runs it after every transaction in transaction mode too: no state can leak to the next client, but every client
also loses its own state after every transaction, and it costs an extra round trip per transaction.

**Advisory locks.** Locks on an arbitrary number, used by applications for things like "only one leader". Two scopes:
- *session*: `pg_advisory_lock(k)` / `pg_try_advisory_lock(k)`, released by `pg_advisory_unlock(k)` or at session end.
  Re-entrant: the same session can take it again (it then needs one unlock per lock).
  `pg_advisory_unlock` returns false (with a warning) when this session does not hold the lock.
- *transaction*: `pg_advisory_xact_lock(k)` / `pg_try_advisory_xact_lock(k)`, released automatically at commit or
  rollback; cannot be unlocked by hand. Its life matches what transaction pooling keeps together, so it is safe there.

**Leader election with a lock.** Many workers try the lock; the one that gets it is the leader and does the work.
The guarantee that matters is *at most one leader at a time*. Two leaders = duplicated work (two outbox relays
publishing the same rows, two rule engines firing the same alert).

**Idle in transaction.** A session that ran `BEGIN` (and maybe some statements) and now waits for its client. On
Postgres it holds its snapshot and locks (it also holds back vacuum). Behind a transaction pooler it also *pins its
server connection*: PgBouncer cannot give it to anyone until the transaction ends.

**Pool starvation.** All server connections are busy (here: pinned by idle transactions) while other clients have
work. They queue in PgBouncer (`cl_waiting`). PgBouncer's guards:
- `query_wait_timeout`: a client waiting longer than this for a server connection gets an error and is disconnected.
- `idle_transaction_timeout`: a client that sits idle inside a transaction longer than this is disconnected; its
  transaction is rolled back and its server connection returns to the pool. 0 = off.

**Session pool as the escape hatch.** A second database entry in session mode (`s1_session` here, `<db>_session`
in EventPulse) gives the few clients that need a session (leader locks, `LISTEN`) a real one. Each such client holds
a server connection for its whole life, so the session pool must be at least as big as the number of those clients.

**Open-loop load and coordinated omission.** In the idle_tx case the normal clients send on a fixed schedule and the
latency is measured from when a query *should* have started. A closed loop (wait for the answer, then send the next)
would send fewer queries during the stall and hide how long everybody waited.

## Signals and what they mean

**Outcome counts per operation.** Every driver operation is classified: ok, an error (by SQLSTATE), a wrong result,
state that leaked from someone else, own state that got lost, a second leader. Cumulative within a run. A correct
setup has only healthy outcomes; a single wrong result is already a bug.

**SQLSTATE codes seen here.** `26000` invalid statement name (prepared statement missing), `42P05` duplicate prepared
statement, `57014` query cancelled (statement_timeout), `08P01` protocol violation (as far as I know PgBouncer
sends its own errors, such as `query_wait_timeout`, with this code; not verified, the driver records whatever code
arrives). A client whose connection was closed without an error message shows up as an error without a code.

**Client parses vs server parses (PgBouncer stats).** Parse messages received from clients vs sent to Postgres. With
tracking on, server parses stay small (once per statement per server connection); with it off, PgBouncer does not
count them as tracked statements. Cumulative counters.

**Leaders at once, advisory locks held.** Leaders = workers that believe they hold the lock at this moment (counted
inside the driver). Advisory locks held = rows in `pg_locks` with `locktype = 'advisory'` and `granted`. After every
client has disconnected this must be 0: a lock that survives its client's disconnect lives on a pooled server
connection.

**Backends idle in transaction.** From `pg_stat_activity.state`. Instantaneous. Each one is a pinned server connection
in transaction mode.

**cl_waiting, sv_active, maxwait.** PgBouncer pool state (instantaneous): clients waiting for a server connection,
server connections in use, and the oldest client's wait. Starvation: `sv_active` = pool size, `cl_waiting` > 0,
`maxwait` growing towards `query_wait_timeout`.

**Normal clients p99, answered per second, skipped slots.** Latency from the planned start, queries answered, and
schedule slots that passed while a client was still waiting (a stalled client does not fire a burst afterwards).

## Pitfalls

- **Silent beats loud.** The dangerous outcomes are the ones without an error (a wrong prepared statement result, a
  second leader, a reader seeing someone else's setting). Count them explicitly; an error rate of 0 proves nothing.
- **Pool size hides or shows the problem.** With as many server connections as clients and little load, clients often
  get "their" server connection back by luck, and leaks look rare. A pool smaller than the number of clients makes
  sharing certain (S2 uses 2 for 8 clients).
- **PgBouncer state lives longer than the run.** A leaked advisory lock or setting stays on a server connection until
  that connection is closed. A fresh PgBouncer per run keeps runs independent.
- **The observer must not use the pool it observes.** Looking at `pg_locks` through the transaction pool would itself
  land on random server connections; the observer goes directly to Postgres.
- **"Fixing" leaks with a reset everywhere** removes the leak and also every client's own state (and adds a round trip
  per transaction). It turns a correctness bug into a different correctness bug for code that relies on session
  state.
- **Timeouts are guards, not fixes.** `idle_transaction_timeout` shortens a starvation; it also kills the stuck
  transaction, whose work is lost and whose client gets an error later.
- **Driver details matter.** Whether a client library uses named statements, sends startup parameters, or opens
  transactions implicitly decides which of these pitfalls a service can hit. The behaviour measured here is
  node-postgres'.
