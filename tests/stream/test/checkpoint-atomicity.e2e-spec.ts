// S4-F5 e2e: the checkpoint and state rows are written in ONE transaction. Killed in the middle (the process at
// processor:during-checkpoint, or its Postgres backend with pg_terminate_backend while the transaction is open), the
// pair keeps ONE checkpoint_id: the old one or the new one, never a mix. The restart (or the retry) carries on, exact.
import pg from 'pg';
import { noDiffs, pipeline, streamEvents } from '../src/pipeline.js';
import type { Pipeline } from '../src/pipeline.js';
import { metricValue, produceGolden, sleep, waitFor } from '../src/processes.js';

const db = new pg.Pool({ connectionString: process.env.DATABASE_URL, max: 2 });
const pipes: Pipeline[] = [];
afterEach(async () => {
  for (const p of pipes.splice(0)) await p.close();
});
afterAll(() => db.end());

async function pairs(processorId: string) {
  const r = await db.query(
    `SELECT c.partition, c.checkpoint_id AS c_id, s.checkpoint_id AS s_id FROM processor_checkpoint c FULL JOIN processor_state s USING (processor_id, partition) WHERE processor_id = $1 ORDER BY 1`,
    [processorId],
  );
  return r.rows.map((x) => ({ partition: x.partition, c: x.c_id === null ? null : Number(x.c_id), s: x.s_id === null ? null : Number(x.s_id) }));
}

async function paced(p: Pipeline, n: number, seed: number) {
  const events = streamEvents(p.tenant, n, '2026-11-28T00:00:00Z', n / 2, seed);
  for (let i = 0; i < events.length; i += n / 10) {
    await produceGolden(p.topics.src, events.slice(i, i + n / 10));
    await sleep(150);
  }
  return events;
}

describe('checkpoint atomicity', () => {
  it('[G15.during-checkpoint] SIGKILL at processor:during-checkpoint: both rows keep the same id (the old checkpoint); the restart restores it and ends exact', async () => {
    const p = await pipeline({ tag: 'atomkill', partitions: 1, processorEnv: { DEBUG_FAULTS: 'true', FAULTS: 'processor:during-checkpoint@4', CHECKPOINT_INTERVAL_MS: '200', CONSUMER_MAX_BATCH_SIZE: '50' } });
    pipes.push(p);
    const producing = paced(p, 1500, 91);
    const exit = await Promise.race([p.proc.exited, sleep(60_000).then(() => null)]);
    expect(exit?.signal).toBe('SIGKILL');
    expect(p.proc.log.join('')).toContain('CRASH_AT=processor:during-checkpoint');
    await sleep(500); // Postgres notices the dead connection and rolls the transaction back
    const [row] = await pairs(p.processorId);
    expect(row.c).toBe(row.s); // never a mix
    expect(row.c).toBe(3); // the 4th checkpoint died inside its transaction: the 3rd is what is there

    const second = await p.startProcessor({ DEBUG_FAULTS: 'false', FAULTS: '' });
    const events = await producing;
    await p.settle(events.length);
    expect(metricValue(await second.metrics(), 'ep_processor_restore_total', { outcome: 'restored' })).toBe(1);
    expect((await second.stats()).partitions['0'].checkpoint.restoredFrom.checkpointId).toBe(3);
    expect(await p.diffs('path-b')).toEqual(noDiffs);
    const [after] = await pairs(p.processorId);
    expect(after.c).toBe(after.s);
    expect(after.c).toBeGreaterThan(4); // claimed (4) and checkpointed again
  });

  it('[G15.backend-killed] the Postgres backend killed (pg_terminate_backend) while the checkpoint transaction is open: rolled back, the process retries, ends exact', async () => {
    const p = await pipeline({ tag: 'atomterm', partitions: 1, processorEnv: { DEBUG_CHECKPOINT_TX_DELAY_MS: '1500', CHECKPOINT_INTERVAL_MS: '200', CONSUMER_MAX_BATCH_SIZE: '50' } });
    pipes.push(p);
    const producing = paced(p, 1500, 92);
    const app = `processor:${p.processorId}`.slice(0, 63);
    let killed = 0;
    let before: Awaited<ReturnType<typeof pairs>>[number] | undefined;
    await waitFor(async () => {
      const r = await db.query("SELECT pid FROM pg_stat_activity WHERE application_name = $1 AND state = 'idle in transaction'", [app]);
      if (r.rowCount === 0) return false;
      [before] = await pairs(p.processorId); // the open transaction's writes are not visible: the committed pair
      const t = await db.query('SELECT pg_terminate_backend($1) AS ok', [r.rows[0].pid]);
      killed += t.rows[0].ok ? 1 : 0;
      return killed > 0;
    }, 30_000, 'a checkpoint transaction to be open');
    // Nothing of the killed transaction is visible: the committed pair as before (none at all if it was the first).
    const [mid] = await pairs(p.processorId);
    expect(mid?.c).toBe(mid?.s);
    expect(mid?.c).toBe(before?.c);
    await waitFor(async () => metricValue(await p.proc.metrics(), 'ep_processor_checkpoints_total', { outcome: 'error' }) >= 1, 15_000, 'the failed checkpoint counted');
    const okBefore = metricValue(await p.proc.metrics(), 'ep_processor_checkpoints_total', { outcome: 'ok' });
    const events = await producing;
    await p.settle(events.length);
    await waitFor(async () => metricValue(await p.proc.metrics(), 'ep_processor_checkpoints_total', { outcome: 'ok' }) > okBefore, 20_000, 'a later checkpoint succeeded (retry with the same previous id)');
    expect(metricValue(await p.proc.metrics(), 'ep_processor_checkpoints_total', { outcome: 'fenced' })).toBe(0);
    expect(await p.diffs('path-b')).toEqual(noDiffs);
    const [after] = await pairs(p.processorId);
    expect(after.c).toBe(after.s);
  });
});
