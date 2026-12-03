// S4-F6 e2e: backfill one range of Path B with tools/processor-reset while live traffic continues. The backfill runs a
// temporary processor in its own group, publishes only the range's windows (same keys and versions), and exits;
// Path B equals the reference again and the live processor keeps up.
import { execFile } from 'node:child_process';
import { resolve } from 'node:path';
import { promisify } from 'node:util';
import { noDiffs, pipeline, streamEvents } from '../src/pipeline.js';
import type { Pipeline } from '../src/pipeline.js';
import { fullyCommitted, metricValue, processedEvents, produceGolden, sleep, waitFor } from '../src/processes.js';

const run = promisify(execFile);
const REPO = resolve(import.meta.dirname, '../../..');
const pipes: Pipeline[] = [];
afterEach(async () => {
  for (const p of pipes.splice(0)) await p.close();
});

describe('processor backfill (tools/processor-reset)', () => {
  it('[G16.backfill] Path B rows of [00:10, 00:20) lost; a backfill of that range restores them while live events keep flowing; the live processor keeps up', async () => {
    const p = await pipeline({ tag: 'backfill' });
    pipes.push(p);
    const events = streamEvents(p.tenant, 1800, '2026-11-28T00:00:00Z', 1800, 71); // 00:00 - 00:30
    await produceGolden(p.topics.src, events);
    await p.settle(events.length);
    expect(await p.diffs('path-b')).toEqual(noDiffs);

    // Lose the 1m and 5m rows of [00:10, 00:20) (an operator mistake, a bad deploy of the sink...).
    for (const t of ['agg_1m', 'agg_5m_s1m']) {
      await p.ch.command('DELETE FROM {t:Identifier} WHERE tenant_id = {tenant:String} AND window_start >= {from:DateTime} AND window_start < {to:DateTime}', {
        t, tenant: p.tenant, from: '2026-11-28 00:10:00', to: '2026-11-28 00:20:00',
      });
    }
    const broken = await p.diffs('path-b');
    expect(broken['1m'].length).toBe(10 * 4); // 10 minutes x 4 types missing
    expect(broken['1h']).toEqual([]);

    // Live traffic during the backfill: later event time, so the backfill's watermark moves past its range too.
    let live = 0;
    let stop = false;
    const liveLoop = (async () => {
      for (let i = 0; !stop; i++) {
        const batch = streamEvents(p.tenant, 50, new Date(Date.parse('2026-11-28T03:00:00Z') + i * 60_000).toISOString(), 60, 1000 + i);
        await produceGolden(p.topics.src, batch);
        live += batch.length;
        await sleep(200);
      }
    })();

    const env = { ...process.env, CONSUMER_TOPIC: p.topics.src, LATE_TOPIC: p.topics.late, AGG_TOPIC: p.topics.agg, DLQ_TOPIC: p.topics.dlq, LOG_ENABLED: 'true', KAFKA_LOG_LEVEL: 'error', TIMER_TICK_MS: '200' };
    const out = await run(process.execPath, ['tools/processor-reset/src/cli.ts', 'backfill', '--from', '2026-11-28T00:10:00Z', '--to', '2026-11-28T00:20:00Z', '--processor-env', 'none', '--port', String(19900 + Math.floor(Math.random() * 90)), '--quiet-ms', '5000'], { cwd: REPO, env, timeout: 180_000 });
    stop = true;
    await liveLoop;
    expect(out.stdout).toMatch(/BACKFILL done/);
    expect(out.stdout).toMatch(/deleted consumer group processor-backfill-/);

    // The backfill wrote only its range; the live processor merged every live event.
    await waitFor(async () => (await processedEvents(p.proc)) === events.length + live, 60_000, 'live processor kept up');
    await p.settle(events.length + live);
    expect(await p.diffs('path-b')).toEqual(noDiffs);
    await waitFor(() => fullyCommitted(p.groups.processor, p.topics.src), 30_000, 'live processor lag back to 0 (auto commit)');
    expect(metricValue(await p.proc.metrics(), 'ep_processor_duplicates_total')).toBe(0);
  });
});
