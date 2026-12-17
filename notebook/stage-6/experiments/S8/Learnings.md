# S8 Learnings: moving a tenant between shards while it writes

Moving a tenant means copying its rows from one Postgres shard to another and then sending its traffic to the new
shard. The hard part is not the copy. It is the writes that happen while the copy runs, and the routers that have
not heard about the move yet. Each state of EventPulse's migrator (`services/tenant-migrator`) exists for one of
those problems.

How one migration goes, step by step:

1. **PLANNED**:
   - Insert the tenant into `migration_capture` on the source. From now on a trigger on every tenant table writes
     `(table, pk, op)` into `migration_changelog` in the same transaction as the change.
   - Wait for the write transactions that were already running when capture started. They may have checked the
     trigger before the capture row was visible.
2. **COPYING**: open one `REPEATABLE READ` snapshot on the source and copy the tenant's rows table by table in key
   order, upserting on the target. Progress is saved after every batch.
3. **DUAL_WRITE** (catch-up):
   - Read the changelog. For each changed key, re-read the current row on the source and upsert it on the target, or
     delete it there if it is gone.
   - Re-reading the current row makes the order of changes irrelevant and repeating them harmless.
4. **VERIFYING**: compare count, sum and bit_xor of a hash of every row, per table, on both sides. Keys with
   pending changes are treated as in flight, not as differences.
5. **CUTOVER**:
   - Write a `freezing` fence on the source. Writes of the tenant now fail with EP002, and the router retries them.
   - Wait for in-flight transactions, drain the changelog, and verify again inside the freeze.
   - Flip the placement in the directory (epoch + 1), then turn the fence into `moved`. Writes on the source now
     fail with EP001: the router refreshes its map and retries on the new shard.
6. **CLEANUP**: after a safety period, delete the tenant's rows on the source. The fence stays forever.

Every transition is one directory transaction guarded by a lease token. A migrator that lost its lease cannot move
the state, so a crashed or paused migrator is safely replaced by the next one that claims the lease.

See also: `docs/runbooks/tenant-migration.md`, ADR `docs/adr/0025-tenant-migration-and-fencing.md`, step 6 of
`docs/plans/stage-6-server-build-plan.md`. Hypothesis and predictions: [Explanation.md](Explanation.md).

## Concepts

**Why capture starts before the snapshot.** The copy reads a snapshot taken at one moment. Anything written after
that moment is not in it. If capture started after the snapshot, the writes between the two would be in neither the
copy nor the changelog: lost without any error. Starting capture first means every change is either in the snapshot
or in the changelog (often both, which is harmless).

**Why the changelog is replayed by re-reading rows.** Changes can commit in a different order from their sequence
numbers. Applying "the current row now" instead of "the change as it happened" removes ordering from the problem.
Running it twice gives the same result.

**Why a freeze.** While writes continue, the target is always a little behind. The freeze stops the tenant's writes
for a moment so the last changes can be applied, and the two sides compared while nothing moves. That makes "equal"
a real statement. The freeze costs latency for the tenant only (about 200 ms in the step 6b tests).

**Why fencing at the storage level.** Routers learn about the flip through polling or an event. Until then, some of
them still send writes to the old shard. Without a fence those writes succeed there, and then they are gone (the
cleanup deletes the old copy, and the target never sees them). With the fence the old shard refuses them loudly
(EP001), and the router corrects itself. A stale router is not an edge case: every router is stale for up to one
poll interval after a flip.

**Why leases and tokens.** A migrator can be paused (GC, a stopped VM) and wake up later still believing it owns the
migration. The lease token in every transition means its late writes to the directory fail. Crash recovery is then
just "another migrator claims it and continues from the saved state".

**Rows per second as a neighbour-protection knob.** The copy reads and writes the same Postgres instances the
neighbours use. Throttling it (`MIGRATION_ROWS_PER_S`) makes the move slower but gentler.

## Signals and what they mean

| Signal | Healthy | Trouble |
| --- | --- | --- |
| lost / duplicated writes after DONE | 0 / 0 | anything else is a correctness bug |
| writes committed on the source after the flip | 0 | > 0 = a router wrote to the old shard (fencing off, or broken) |
| `ep_fenced_writes_total{reason="moved"}` | a few just after a cutover | sustained = a router never refreshes (FencedWritesAfterCutover) |
| `ep_fenced_writes_total{reason="frozen"}` | a burst during each freeze | long = the freeze is not ending (MigrationFreezeLong) |
| `ep_migration_changelog_lag_rows` | grows in COPYING, drains in DUAL_WRITE | never drains = writes faster than catch-up |
| freeze_ms | well under `CUTOVER_MAX_FREEZE_MS` | at the limit = cutover backs off and retries |
| verify mismatches | 0 | > 0 = data differs; the migration does not cut over |
| neighbour p99 during the copy | close to before | a big rise = copy too fast for the shard |

## Pitfalls

- **"Copy, then switch."** Without capture, every write during the copy is lost. The capture-off variant measures
  how many.
- **Trusting routers to update in time.** Poll intervals and missed events mean some routers are always behind. Only
  a fence on the old shard turns that into an error instead of a silent loss.
- **Deleting the source copy right away.** A late router or a rollback needs it. The safety period exists for that,
  and the fence must outlive the data.
- **Applying changelog entries in sequence order with a cursor.** Transactions commit out of order; a cursor skips
  the late ones forever. That is why the queue deletes the entries it applied instead.
- **Measuring only the busy tenant.** The copy competes with neighbours on the same shards, so their p99 is part of
  the cost.
- **Testing crash recovery with no writes running.** Most recovery bugs only show up when something changes while
  the migrator is down.
