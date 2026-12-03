// S4-F5 e2e: a second processor joins the group mid-stream and leaves again. Partitions move with their checkpoints
// (the revoke writes a final one, the new owner claims and restores it), each instance's watermark includes the
// partitions the other owns (shared through processor_checkpoint), and the final aggregates equal the reference.
import { noDiffs, pipeline, streamEvents } from '../src/pipeline.js';
import type { Pipeline } from '../src/pipeline.js';
import { metricValue, produceGolden, sleep, waitFor } from '../src/processes.js';
import type { ProcessorProcess } from '../src/processes.js';

const pipes: Pipeline[] = [];
const extra: ProcessorProcess[] = [];
afterEach(async () => {
  for (const x of extra.splice(0)) {
    if (x.proc.exitCode === null && x.proc.signalCode === null) x.proc.kill('SIGKILL');
    await x.exited;
  }
  for (const p of pipes.splice(0)) await p.close();
});

describe('rebalance with checkpoints', () => {
  it('[G14.rebalance] B joins mid-stream, then leaves: partitions move with their state, the watermark is shared, Path B equals the reference', async () => {
    const env = { CONSUMER_SESSION_TIMEOUT_MS: '10000', CHECKPOINT_INTERVAL_MS: '300', WATERMARK_SHARE_INTERVAL_MS: '300' };
    const p = await pipeline({ tag: 'rebal', partitions: 4, processorEnv: env });
    pipes.push(p);
    const a = p.proc;
    const events = streamEvents(p.tenant, 4000, '2026-11-28T00:00:00Z', 2400, 101); // 40 min of event time
    const chunk = events.length / 40;
    let sent = 0;
    const producing = (async () => {
      for (let i = 0; i < 40; i++) {
        await produceGolden(p.topics.src, events.slice(i * chunk, (i + 1) * chunk));
        sent += chunk;
        await sleep(250);
      }
    })();

    await waitFor(async () => sent >= events.length / 4, 30_000, 'a quarter of the stream');
    const b = await p.spawnMember();
    extra.push(b);
    await waitFor(async () => (await a.stats()).assigned.length === 2 && (await b.stats()).assigned.length === 2, 60_000, 'two partitions each');
    // Each instance sees the other's partitions through the checkpoints, and its watermark keeps moving.
    await waitFor(async () => Object.keys((await a.stats()).watermark.remote).length === 2 && Object.keys((await b.stats()).watermark.remote).length === 2, 20_000, 'remote watermarks');
    const w1 = (await a.stats()).watermark.global;
    await waitFor(async () => (await a.stats()).watermark.global > w1 && (await b.stats()).watermark.global > w1, 20_000, 'the shared watermark advances on both');
    for (const x of [a, b]) {
      const st = await x.stats();
      const all = [...Object.values(st.watermark.partitions as Record<string, { watermark: number | null }>).map((v) => v.watermark), ...Object.values(st.watermark.remote as Record<string, { watermark: number | null }>).map((v) => v.watermark)];
      expect(st.watermark.global).toBeLessThanOrEqual(Math.min(...all.map((v) => v ?? Number.NEGATIVE_INFINITY)) + 1); // never past a partition owned elsewhere
      expect(metricValue(await x.metrics(), 'ep_processor_watermark_partial')).toBe(1);
      expect(x.log.join('')).not.toContain('its watermark ignores');
    }
    const restoredByB = metricValue(await b.metrics(), 'ep_processor_restore_total', { outcome: 'restored' });
    expect(restoredByB).toBe(2); // A's revoke checkpointed them, B restored them

    await b.stop(); // SIGTERM: final checkpoints on revoke
    await waitFor(async () => (await a.stats()).assigned.length === 4, 60_000, 'A owns everything again');
    await producing;
    await p.settle(events.length);
    expect(await p.diffs('path-b')).toEqual(noDiffs);
    const m = await a.metrics();
    expect(metricValue(m, 'ep_processor_checkpoints_total', { outcome: 'fenced' })).toBe(0);
    expect(metricValue(m, 'ep_processor_restore_total', { outcome: 'restored' })).toBeGreaterThanOrEqual(4);
  });
});
