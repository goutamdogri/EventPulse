// S4-F6 e2e: duplicates IN the topic (the same event re-sent with a new offset). The processor's dedup keeps Path B
// exact; Path A (materialized views ADD every inserted row) over-counts by exactly the duplicates; the raw table
// collapses them under FINAL.
import { RecordSerde, RegistryClient, SUBJECT_EVENTS_LATE, latestSchema } from '@eventpulse/schema';
import { noDiffs, pipeline, streamEvents, withDuplicates } from '../src/pipeline.js';
import type { Pipeline } from '../src/pipeline.js';
import { metricValue, processedEvents, produceGolden, readTopic, sleep, waitFor } from '../src/processes.js';

const pipes: Pipeline[] = [];
afterEach(async () => {
  for (const p of pipes.splice(0)) await p.close();
});

const rawFinal = async (p: Pipeline) => Number((await p.ch.query<{ n: string }>('SELECT count() AS n FROM events_raw FINAL WHERE tenant_id = {tenant:String}', { tenant: p.tenant }))[0].n);

describe('duplicates in events.raw', () => {
  it('[G16.duplicate-input] 10% re-produced: Path B equals the reference, Path A over-counts by exactly the duplicates, raw FINAL unchanged', async () => {
    const p = await pipeline({ tag: 'dups' });
    pipes.push(p);
    const events = streamEvents(p.tenant, 3000, '2026-11-28T00:00:00Z', 1800, 21);
    const { stream, duplicates } = withDuplicates(events, 0.1, 22);
    expect(duplicates.length).toBeGreaterThan(200);
    await produceGolden(p.topics.src, stream); // key = event_id: a copy lands on its original's partition
    await p.settle(events.length); // duplicates are not merged

    expect(await p.diffs('path-b')).toEqual(noDiffs);
    expect(await rawFinal(p)).toBe(events.length);
    const ref = await p.totals('reference');
    expect(ref).toBe(events.length);
    expect(await p.totals('path-b')).toBe(events.length);
    expect(await p.totals('path-a')).toBe(events.length + duplicates.length); // the views counted every copy
    const m = await p.proc.metrics();
    expect(metricValue(m, 'ep_processor_duplicates_total')).toBe(duplicates.length);
    expect(metricValue(m, 'ep_processor_side_output_total')).toBe(0);
  });

  it('PROCESSOR_DEDUP=false (W8 / W12 baseline): Path B over-counts by exactly the duplicates too', async () => {
    const p = await pipeline({ tag: 'nodedup', processorEnv: { PROCESSOR_DEDUP: 'false' } });
    pipes.push(p);
    const events = streamEvents(p.tenant, 1500, '2026-11-28T00:00:00Z', 900, 31);
    const { stream, duplicates } = withDuplicates(events, 0.1, 32);
    await produceGolden(p.topics.src, stream);
    await p.settle(stream.length); // every copy merged
    expect(await p.totals('path-b')).toBe(events.length + duplicates.length);
    expect(await p.totals('reference')).toBe(events.length);
    expect(metricValue(await p.proc.metrics(), 'ep_processor_duplicates_total')).toBe(0);
  });

  it('[G16.dedup-horizon] a copy that arrives after the dedup horizon goes to the side output flagged possible_duplicate, and is not counted twice', async () => {
    const p = await pipeline({ tag: 'dupslate', processorEnv: { PROCESSOR_WINDOWS: '1m:60000:60000', ALLOWED_LATENESS_MS: '60000' } });
    pipes.push(p);
    const events = streamEvents(p.tenant, 600, '2026-11-28T00:00:00Z', 600, 41); // 10 min of event time
    await produceGolden(p.topics.src, events);
    await waitFor(async () => (await processedEvents(p.proc)) === events.length, 60_000, 'processed');
    // horizon = 1m window + 1m lateness: with the watermark near 00:09:50 only the last ~2 min of ids are kept
    const dedupEntries = async () => Object.values((await p.proc.stats()).partitions as Record<string, { dedup: { entries: number } }>).reduce((s, x) => s + x.dedup.entries, 0);
    await sleep(1_000); // a few ticks: the watermark settles, the index is purged
    const entries = await dedupEntries();
    expect(entries).toBeGreaterThan(0);
    expect(entries).toBeLessThan(events.length / 3);
    await waitFor(async () => metricValue(await p.proc.metrics(), 'ep_processor_dedup_entries') === (await dedupEntries()), 5_000, 'dedup gauge (set on the tick)');

    await produceGolden(p.topics.src, [events[0]]); // the 00:00 event again: forgotten, its window evicted
    await waitFor(async () => metricValue(await p.proc.metrics(), 'ep_processor_side_output_total') >= 1, 30_000, 'side output');
    const recs = await readTopic(p.topics.late, 15_000, (r) => r.length >= 1);
    await lateSerde.prefetch(recs.map((r) => r.value));
    expect(recs.map((r) => lateSerde.decode(r.value!)).map((l) => [l.event_id, l.reason, l.possible_duplicate, l.rejected_windows])).toEqual([[events[0].event_id, 'beyond_lateness', true, ['1m']]]);
    await p.settle(events.length + 1); // the copy was classified (not merged into any window)
    expect(await p.totals('path-b', '1m')).toBe(events.length);
  });
});

const lateSerde = new RecordSerde<any>(new RegistryClient({ url: process.env.SCHEMA_REGISTRY_URL || 'http://localhost:8081', timeoutMs: 3_000 }), { subject: SUBJECT_EVENTS_LATE, schema: latestSchema(SUBJECT_EVENTS_LATE).parsed });
