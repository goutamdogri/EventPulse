// S4-F6 e2e: reprocessing. The processor reads its log again (its checkpoints deleted with tools/processor-reset
// reset, so the restart rebuilds every partition from the earliest offset) and re-emits every window. Same keys, same versions, same content: the agg sink's
// replace semantics give the same Path B, never a doubled one.
import { noDiffs, pipeline, streamEvents } from '../src/pipeline.js';
import type { Pipeline } from '../src/pipeline.js';
import { AggProbe, produceGolden } from '../src/processes.js';

const pipes: Pipeline[] = [];
const probe = new AggProbe();
afterEach(async () => {
  for (const p of pipes.splice(0)) await p.close();
});
afterAll(() => probe.close());

const TABLES = ['agg_1m', 'agg_1h', 'agg_5m_s1m'];
const snapshot = async (tenant: string) => Object.fromEntries(await Promise.all(TABLES.map(async (t) => [t, await probe.rows(tenant, t)] as const)));
const stored = async (tenant: string) => (await Promise.all(TABLES.map((t) => probe.count(tenant, t)))).reduce((a, b) => a + b, 0);

describe('replay of the processor', () => {
  it('[G16.replay] reset + restart reprocesses the whole log: Path B equal to the reference before and after, the same version per key, no doubling', async () => {
    const p = await pipeline({ tag: 'replay' });
    pipes.push(p);
    const events = streamEvents(p.tenant, 2500, '2026-11-28T00:00:00Z', 1500, 51);
    await produceGolden(p.topics.src, events);
    await p.settle(events.length);
    expect(await p.diffs('path-b')).toEqual(noDiffs);
    const before = await snapshot(p.tenant);
    const rowsBefore = await stored(p.tenant);

    await p.proc.stop(); // its final checkpoint is at the end of the log...
    expect(await p.resetCheckpoints()).toMatch(/deleted [1-9]\d* checkpoint/); // ...forgotten: a full reprocess
    await p.startProcessor();
    await p.settle(events.length);

    expect(await stored(p.tenant)).toBeGreaterThan(rowsBefore); // every window was written again...
    expect(await snapshot(p.tenant)).toEqual(before); // ...and replaced itself: same key, same version, same numbers
    expect(await p.diffs('path-b')).toEqual(noDiffs);
    expect(await p.totals('path-b')).toBe(events.length);
  });

  it('[G16.argmax] the argMax read form gives the same as FINAL, before any merge', async () => {
    const p = await pipeline({ tag: 'argmax' });
    pipes.push(p);
    const events = streamEvents(p.tenant, 1200, '2026-11-28T00:00:00Z', 900, 61);
    await produceGolden(p.topics.src, events);
    await p.settle(events.length);
    await p.proc.stop();
    await p.resetCheckpoints();
    await p.startProcessor({ EARLY_EMIT: 'true', EARLY_EMIT_INTERVAL_MS: '100' }); // a replay with early records too: more versions per key
    await p.settle(events.length);
    const { compareAggs, fetchAggregates } = await import('@eventpulse/agg-queries');
    for (const window of ['1m', '1h', '5m_s1m']) {
      const q = { tenant: p.tenant, window, from: '2026-11-27T22:00:00Z', to: '2026-11-28T05:00:00Z' };
      const final = await fetchAggregates(p.ch, 'path-b', q);
      const argmax = await fetchAggregates(p.ch, 'path-b', { ...q, pathBForm: 'argmax' as const });
      expect(compareAggs(final, argmax, { tolerance: 0 }).diffs, window).toEqual([]);
      expect(final.length).toBeGreaterThan(0);
    }
  });
});
