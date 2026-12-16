# S1 Learnings: connections, processes and pooling

Postgres gives every client connection its own operating-system process (a "backend"). That is simple and robust (a
crash in one backend does not corrupt another's memory), but it means the number of connections is also the number
of processes the kernel has to schedule, the number of private memory areas, and the number of entries Postgres has
to look through for some internal bookkeeping. A connection pooler such as PgBouncer sits between the clients and
Postgres and lets many client connections share a few server connections.

What happens to one transaction, step by step:

1. **Direct.** The client connected once: Postgres forked a backend for it and checked its password (SCRAM). Now the
   client sends `INSERT ...`. Its backend wakes up, parses, plans, writes the row and its WAL record, waits until the
   WAL is flushed to disk, answers, and goes back to sleep waiting for the next message. With N clients there are N
   backends doing this at the same time, all competing for the CPUs and for a few internal locks.
2. **Through PgBouncer (transaction mode).** The client is connected to PgBouncer, not to Postgres. When it sends the
   first statement of a transaction, PgBouncer gives it one of its server connections (if one is free) and forwards
   the bytes; when the transaction ends, the server connection goes back to the pool for the next client. If all
   server connections are busy, the client waits in PgBouncer's queue. Postgres only ever sees "pool size" backends.
3. **The queue moves.** In both cases there are N clients that want to run. Direct, the waiting happens inside
   Postgres and the kernel (runnable processes, lock waits). Behind PgBouncer, most of the waiting happens in
   PgBouncer's queue, before Postgres, and only a few transactions run at once.
4. **Connection churn.** If clients open a new connection for every transaction, direct mode pays a fork and a
   password check per transaction in Postgres. Through PgBouncer, the client still opens and authenticates a new
   connection, but to PgBouncer; the server connection to Postgres is reused.

See also: `notebook/stage-1/learning/Postgres/1. postgres-process-per-connection.md`,
`notebook/stage-1/learning/Postgres/7. postgres-wait-events.md`, `notebook/stage-1/learning/Postgres/2. postgres-write-path.md`.
Hypothesis and predictions: [Explanation.md](Explanation.md).

## Concepts

**Backend process.** One process per connection, forked from the postmaster when the client connects. Each one keeps
its own private memory: catalog and relation caches, the plan cache, `work_mem` for sorts while a query runs. An idle
backend costs roughly 1-3 MB of private memory (it depends on how many tables it has touched); 1000 backends are
therefore gigabytes, not megabytes. Shared memory (`shared_buffers`, the lock table) is shared, but its size also
depends on `max_connections`, because Postgres reserves a slot (a PGPROC entry) per allowed connection at start.

**max_connections.** The hard limit on backends. The core EventPulse database has 100, the small Stage 6 instances 60.
A connection above the limit is refused ("too many clients already"), it does not wait. S1's own Postgres has 1100 so
that 1000 direct clients fit.

**Context switch.** The CPU stops running one process and starts another. Two kinds matter here:
- *voluntary*: the process blocked by itself: it waits for its client's next message, for the WAL flush, for a lock.
  Every transaction has a few of these by nature.
- *involuntary*: the scheduler took the CPU away because the process used its time slice and others were waiting.
  These grow when there are many more runnable processes than CPUs.
A switch costs a few microseconds directly, and more indirectly: the next process finds the CPU caches full of
another process's data.

**Run queue and the scheduler.** Linux's scheduler (CFS/EEVDF) tries to give every runnable process a fair share of
the CPU. With 2 CPUs and 1000 runnable backends, each one runs for a short slice and then waits behind hundreds of
others. "Fair" over seconds does not mean "in order" over milliseconds: a backend can be unlucky several times in a
row, which shows up as a long latency tail.

**CPU quota (cgroup).** `cpus: 2` on a container means "at most 2 CPUs worth of time per 100 ms period", spread over
the cpuset (here 4 logical CPUs). When the container uses its quota early in a period, all its processes are paused
until the next period ("throttled"). With many processes this happens sooner.

**Group commit.** A commit is durable only after its WAL record is flushed to disk. When many backends commit at the
same time, one flush can carry all their records: the first backend flushes, the others wait for it (wait event
`LWLock:WALWrite` or `IO:WALSync`) and find their record already flushed. More concurrent committers make each flush
carry more commits, which is one reason why a few dozen connections can beat a handful.

**Internal locks (LWLocks).** Short locks that protect shared structures: `WALInsert` (8 slots for inserting WAL
records), `WALWrite` (one flush at a time), `ProcArray` (the list of running transactions, read by every snapshot).
With many active backends they are held and waited for more often.

**Snapshot.** Every statement takes a snapshot: which transactions are finished and visible. Building it means
reading the list of running backends (the proc array). Postgres 14 made this much cheaper for idle connections, but
the work still grows with the number of active ones.

**PgBouncer pool modes.**
- *session*: a client keeps its server connection until it disconnects. No savings for long-lived clients.
- *transaction*: a client holds a server connection only for the length of a transaction. This is what EventPulse
  uses for request traffic (ADR 0021) and what S1 measures.
- *statement*: per statement; breaks multi-statement transactions.
In transaction mode, session state (session `SET`, advisory locks, `LISTEN`, temporary tables) does not survive
between transactions, because the next transaction may run on another server connection.

**Pool size.** `pool_size` = server connections per (database, user). Clients beyond it wait (`cl_waiting`); the
longest wait is `maxwait`. `query_wait_timeout` fails a client that waits too long. A common starting point for the
size is "CPU cores x 2, plus the number of disks", because a backend is either using a CPU or waiting for IO, and
having about two per core keeps the CPUs busy while some wait. More than that adds contention without adding work.

**PgBouncer is single-threaded.** One process, one event loop (like Node). It forwards bytes and does the client-side
password check (SCRAM) itself. It can therefore become the bottleneck at high transaction rates or high connection
rates; at that point one CPU is at 100 % and adding server connections does not help.

**SCRAM authentication.** The password check used here (`scram-sha-256`). On purpose expensive: it runs 4096 rounds
of a hash function (PBKDF2), about a millisecond or more of CPU per connection, on both sides. That is fine once per
long connection and very visible when connecting for every transaction.

**Closed loop vs open loop.** pgbench without a rate limit is a *closed* loop: N clients, each sends the next
transaction only when the previous one returned. Throughput is whatever the system can do, and latency follows from
Little's law: average latency = N / throughput. So with 1000 clients the average latency is high in BOTH modes; what
differs is where the time is spent and how evenly it is shared (the tail). k6's constant-arrival-rate executor (used
in the other stages) is an *open* loop: the rate is fixed and latency is the result.

**Little's law.** In a stable system: items inside = arrival rate x time inside. For a closed loop with N clients:
N = throughput x latency. Example: 1000 clients at 10,000 transactions/s -> 0.1 s average per transaction.

## Signals and what they mean

**Throughput (tps, commits/s).** Transactions finished per second. pgbench counts on the client side; pg_stat_database's
`xact_commit` on the server. They should match (the server also counts the monitoring query).

**Latency percentiles and p99 / p50.** p50 = the typical transaction, p99 = the slowest 1 %. In a closed loop the
average is fixed by Little's law, so the useful signal is the *ratio* p99 / p50: close to 1 means everyone waits
about the same (a fair queue); much larger means some transactions are repeatedly unlucky.

**Connection time.** pgbench reports how long opening all connections took ("initial connection time"), or, with a new
connection per transaction, the average per connection. It includes the fork (direct) and the SCRAM exchange.

**Backends by state (pg_stat_activity).** `active` = running a statement, or waiting inside Postgres; `idle` =
connected, waiting for its client; `idle in transaction` = inside a transaction but waiting for the client (holds
locks and, behind PgBouncer, a server connection). Instantaneous.

**Wait events.** What an active backend is waiting for at the moment of the sample. No wait event means it is on a
CPU or waiting for one (Postgres cannot see the scheduler). `IO:WALSync` / `IO:WALWrite`: the WAL flush.
`LWLock:WALWrite`, `LWLock:WALInsert`: waiting for other backends' WAL work. `LWLock:ProcArray`: snapshot / commit
bookkeeping. `Lock:*`: row or table locks (none expected in S1: every insert is a different row).
`Client:ClientRead`: waiting for the client. Sampled once a second: a picture, not an exact total.

**Container CPU (user / system).** Cores used by all processes of the container. *user* = Postgres' own code;
*system* = the kernel working for it (sockets, scheduling, page faults, forks). Cumulative counters: take a rate.

**Context switches per second and per transaction.** Summed over the container's processes. Per transaction (switches
divided by commits) is the comparable number: it says how much scheduling one unit of work costs. The sum is over
the processes alive at the sample, so it drops when processes exit (not usable when backends come and go).

**Private (anon) memory vs memory.current.** `anon` = memory that belongs to the processes (heap, stacks); it grows
with the number of backends. `memory.current` also counts page cache and shared memory, so it is bigger and noisier.

**CPU throttled time.** Seconds the container was paused by its quota. Cumulative: take a rate.

**PgBouncer cl_waiting, sv_active, maxwait.** `cl_waiting` = clients with a transaction to run and no server
connection; `sv_active` = server connections in use (at most the pool size); `maxwait` = how long the oldest waiting
client has been waiting. Instantaneous, sampled by the exporter every 2 s.

## Pitfalls

- **Measuring changes the thing measured.** The activity sampler opens one connection per second (one fork per
  second, its own commit); the context-switch exporter reads one `/proc` file per process per second. Both are small
  next to thousands of transactions per second, but they are not zero.
- **Load generator saturation.** pgbench with 1000 connections on 4 logical CPUs does real work too (and its own
  SCRAM). If its CPUs are busy, pgbench, not Postgres, sets the throughput.
- **Shared CPUs.** The runtime stack's Postgres and Redis use the same cpuset as S1's Postgres. Anything busy there
  steals from the measurement.
- **The docker-proxy trap.** Connecting to a published port on `localhost` sends every byte through a userland proxy
  process. Connecting to the container IP avoids it.
- **Checkpoints.** A checkpoint in the middle of a run writes many dirty pages and makes WAL bigger (full-page writes)
  for a while: a throughput dip that has nothing to do with connections.
- **A growing table.** Each run inserts hundreds of thousands of rows; a bigger index gets slower to insert into.
  Truncating before every run keeps the runs comparable.
- **Closed-loop latency is not a service-level latency.** With 1000 clients pushing as fast as possible, a 100 ms
  average is Little's law, not a slow database. Compare tails and throughput, not averages.
- **Warm-up.** The first seconds include connection setup, cold caches and the first flushes; they are dropped.
- **OOM.** If the container reaches its memory limit, the kernel kills a backend and Postgres restarts all
  connections: every client fails at once. Watch private memory near the limit.
- **Transaction-mode pooling is not free of rules.** It changes semantics for session state (see the PgBouncer modes
  above); S1's workload uses none of it, real services must (Stage 6 step 1, ADR 0021).
- **One machine.** Postgres, PgBouncer and pgbench share one host: the numbers show mechanisms and relative behavior,
  not production capacity (Stage 6 PRD realism note).
