# S9 Learnings: adding and removing a shard

S8 moved one tenant. Changing the number of shards means moving many tenants: every tenant that the new ring places
somewhere else. The questions change from "is one move correct?" to:
- how many tenants move;
- how long the whole thing takes;
- what the users notice meanwhile;
- what happens when it stops halfway.

How EventPulse does it (step 9, `services/tenant-migrator/src/rebalancer.ts`):

1. **A plan is data.** `shard-migrator rebalance add-shard s4` (or the HTTP API) writes a plan into the directory.
   It contains one queued migration per tenant that moves.
   - add_shard: the tenants that a candidate ring with s4 gives to s4. s4 stays `spare` until the plan is DONE.
   - drain_shard: every tenant on s4, to its ring owner without s4. s4 becomes `draining`, then `retired`.
2. **One leader executes it.** The rebalancer holds the directory lease `rebalancer`. Each tick it releases the next
   batch while fewer than `max_parallel` tenants are moving.
3. **Each tenant moves by itself**, through the full migration of step 6: copy, catch-up, verify, freeze, flip,
   fence, cleanup.
4. **Guard rails.** Before each batch, PromQL checks run: ingest p99, 5xx ratio, replica lag, shard transaction p99.
   If one is over its bound, the plan pauses until an operator resumes it.

See also: `docs/runbooks/tenant-migration.md`, `docs/reports/stage-6-rebalance.md` (the first measured run), step
9 of `docs/plans/stage-6-server-build-plan.md`, [S8](../S8/Learnings.md). Hypothesis and predictions:
[Explanation.md](Explanation.md).

## Concepts

**How many tenants move.** With consistent hashing, adding a 4th shard to 3 moves about 1/4 of the tenants (S5). Each
moved tenant goes from one of the old shards to the new one. Nothing moves between the old shards. Removing a shard
moves only its own tenants. With few tenants the fraction is noisy: with 80 tenants, 1/4 is 20 ± 4 (binomial).

**Time is batches, not rows.** A small tenant moves in about 2-3 s. Most of that is fixed waits: catch-up stability,
verify, freeze, poll intervals. The copy itself is short. So the plan's time is roughly the number of tenants ×
per-tenant time / `max_parallel`. More parallel moves finish sooner but put more load on the shards at once.

**Resuming is free when the plan is data.** The plan and every migration's state live in the directory, guarded by
leases.
- A killed migrator loses nothing. When it, or another one, comes back, it claims the rebalancer lease and the
  migrations' leases once the old ones expire, and continues where the directory says. The cost is waiting for the
  leases.
- A `pause` stops new batches. Tenants already moving finish.

**Rolling back is per tenant.** `abort` cannot undo a tenant that already flipped to its new shard. That would be a
reverse migration, which is just another move. So abort keeps every move past its flip and aborts the rest. The
aborted ones roll back: target rows deleted, capture removed. The result is a mixed but consistent topology: each
tenant on exactly one shard, the one the directory names. Finishing the job means running another plan.

**Why batches and guard rails.** Moving everything at once would put the whole copy load on the shards in one go,
and a problem would hit every tenant at the same moment. Batches limit how much is in flight. Guard rails stop the
plan when the system is already struggling, instead of adding load to it.

## Signals and what they mean

| Signal | Healthy | Trouble |
| --- | --- | --- |
| fraction moved (add) | about 1/(N+1), within binomial noise | far more = the plan moves tenants between old shards (wrong plan kind) |
| tenants moved / planned | equal at DONE | fewer = migrations aborted or stuck |
| placement check | every tenant on exactly its directory shard | any other = lost or duplicated tenant data |
| `ep_rebalance_paused` | 0 unless an operator paused | 1 by itself = a guard rail tripped |
| admin write p99 during moves | close to the baseline, max about the freeze | errors = writes not waiting out freezes |
| time from restart to next move | lease length (15 s) or less | much longer = leases not expiring, or no leader |
| verify retries / cutover back-offs | 0 or few | many = writes too fast to catch up, or freezes too long |

## Pitfalls

- **Recomputing every tenant's placement on add.** "Desired vs actual" for all tenants also moves tenants that only
  sit on a non-ring shard for historical reasons. add_shard moves only what the new shard should take.
- **Treating abort as undo.** Completed moves stay where they went. After an abort the topology is a mix, consistent
  but not the "before" state.
- **Restarting the migrator and expecting it to continue instantly.** It waits for the dead process's leases to
  expire. Short leases recover faster but risk false takeovers during a GC pause.
- **Raising `max_parallel` to go faster.** The plan gets shorter, but each shard takes more copy load at once, and
  the guard rails may pause it, which costs more time than it saved.
- **Judging the fraction from one small run.** With 30 tenants, 4 to 10 moving are all "1/4".
