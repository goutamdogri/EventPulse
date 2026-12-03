// S3-F2 / G3: replaying any range of the log leaves stored data unchanged (S4-F9: storage is ClickHouse events_raw).
//
// A real sink-clickhouse process stores N events; then the group's offsets are moved back (to the start, and to the
// middle of every partition) and the same log is consumed again. The stored data's fingerprint under FINAL (every
// event column a duplicate could change) must not move, and every replayed record must be accounted for (S3-F3:
// never silently swallowed):
//   - a re-read batch with the SAME boundaries carries the same dedup token: ClickHouse drops the whole block, and
//     the sink counts it (dedup.rows, ep_ch_sink_rows_deduplicated_total). The log is cut into the same batches when
//     it is re-read from the same offset, because a backlog is cut by size (CH_BATCH_MAX_ROWS consecutive offsets).
//   - a re-read with OTHER boundaries (from the middle) gets new tokens: the copies are stored and collapsed by the
//     ReplacingMergeTree merge. Before the merge they are visible as rows-as-stored minus rows-under-FINAL, after it
//     (OPTIMIZE here, a background merge in production) they are gone.
import { randomUUID } from 'node:crypto';
import {
  StoreProbe,
  createTopic,
  deleteTopic,
  fullyCommitted,
  groupOffsets,
  produceEvents,
  rawStats,
  resetGroupOffsets,
  spawnSink,
  waitFor,
} from '../src/harness.js';
import type { SinkProcess } from '../src/harness.js';

const N = 3000;
const BATCH = 500;

describe('S3-F2 replay safety (real process, real log, ClickHouse)', () => {
  const store = new StoreProbe();
  const tenant = `replay_${randomUUID().slice(0, 8)}`;
  const group = `replay-${randomUUID()}`;
  let topic: string;
  let dlqTopic: string;
  const procs: SinkProcess[] = [];

  /**
   * One full pass: start the sink, wait until every partition is committed to the log end, stop it cleanly.
   * expectDropped: wait until the sink has seen that many rows dropped by their token (query_log runs behind).
   */
  async function pass(label: string, expectDropped = 0) {
    // 5 s flush interval: the backlog is cut by size only (the tail of each partition by time, the same range every pass).
    const p = spawnSink({ CONSUMER_TOPIC: topic, CONSUMER_GROUP_ID: group, DLQ_TOPIC: dlqTopic, CH_BATCH_MAX_ROWS: String(BATCH), CH_FLUSH_INTERVAL_MS: '5000' });
    procs.push(p);
    try {
      await waitFor(async () => (await store.countTenant(tenant)) === N && (await fullyCommitted(group, topic)), 90_000, `${label}: all offsets committed`);
      if (expectDropped) await waitFor(async () => (await rawStats(p)).dedup.rows >= expectDropped, 20_000, `${label}: dedup-token hits in query_log`);
      const st = await rawStats(p);
      return { written: st.rowsWritten as number, dropped: st.dedup.rows as number, blocks: st.dedup.blocks as number, deadLetters: st.deadLetters as number };
    } finally {
      const exit = await p.stop();
      expect(exit, p.log.join('').slice(-2000)).toEqual({ code: 0, signal: null });
    }
  }

  beforeAll(async () => {
    topic = await createTopic(6);
    dlqTopic = await createTopic(1);
  });

  afterAll(async () => {
    await Promise.all(procs.map((p) => p.stop()));
    await deleteTopic(topic);
    await deleteTopic(dlqTopic);
    await store.cleanup(tenant);
    await store.end();
  });

  it('[G3.triple-replay] the same log consumed 3 times: storage unchanged, every re-read row dropped by its batch token (2N counted)', async () => {
    await produceEvents(topic, N, { tenant });
    const first = await pass('pass 1');
    expect(first).toMatchObject({ written: N, dropped: 0, deadLetters: 0 });
    const original = await store.fingerprint(tenant);
    expect(original).toMatchObject({ rows: N, distinct: N });
    expect(await store.storedCopies(tenant)).toBe(N);

    let dropped = 0;
    for (const label of ['pass 2', 'pass 3']) {
      await resetGroupOffsets(group, topic, 'earliest');
      const r = await pass(label, N);
      // Every row was sent again, and ClickHouse dropped every block (same boundaries, same token): counted, not stored.
      expect(r).toMatchObject({ written: N, dropped: N, deadLetters: 0 });
      dropped += r.dropped;
      expect(await store.fingerprint(tenant)).toEqual(original);
      expect(await store.storedCopies(tenant)).toBe(N); // not even an unmerged copy
    }
    expect(dropped).toBe(2 * N);
    console.info(`[G3.triple-replay] ${N} events x 3 passes: rows ${N} (FINAL and as stored), re-read rows dropped by their token ${dropped}, fingerprint unchanged`);
  });

  it('[G3.range-replay] replaying from the middle of every partition: storage unchanged under FINAL; the copies are visible until merged, then gone', async () => {
    const original = await store.fingerprint(tenant);
    const offsets = await groupOffsets(group, topic);
    const mid = Object.fromEntries(offsets.map((p) => [p.partition, Math.floor(p.end / 2)]));
    const replayed = offsets.reduce((a, p) => a + (p.end - mid[p.partition]), 0);
    await resetGroupOffsets(group, topic, mid);
    const r = await pass('range pass');
    expect(r.written).toBe(replayed);
    expect(await store.fingerprint(tenant)).toEqual(original);
    // New batch boundaries, new tokens: copies are stored, at most one per replayed record, and a merge collapses them.
    const copies = (await store.storedCopies(tenant)) - N;
    expect(copies).toBeGreaterThanOrEqual(0);
    expect(copies + r.dropped).toBeLessThanOrEqual(replayed);
    await store.optimize();
    expect(await store.storedCopies(tenant)).toBe(N);
    expect(await store.fingerprint(tenant)).toEqual(original);
    expect(await fullyCommitted(group, topic)).toBe(true); // the committed offsets are back at the log end
    console.info(`[G3.range-replay] replayed ${replayed} records: dropped by token ${r.dropped}, copies before the merge ${copies}, after OPTIMIZE 0; fingerprint unchanged`);
  });
});
