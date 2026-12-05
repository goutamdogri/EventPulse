// S6-F7 (step 7b): what salting does to ordering, documented by a test.
//
//   - per bucket (one key, so one partition): order preserved, as for any Kafka key
//   - across a salted tenant's buckets: NOT preserved: a consumer receives the tenant's events out of their produced
//     order (the test asserts that inversions exist with K > 1, and that there are none with K = 1)
//
// Nothing in EventPulse depends on cross-event order: aggregates are order-insensitive (Stage 4, ADR 0008), dedup is
// per (tenant, event_id) within one partition and the same event_id always maps to the same bucket. See ADR 0026.
import { randomUUID } from 'node:crypto';
import { HEADER_BUCKET } from '@eventpulse/kafka-config';
import type { GoldenEvent } from '../src/golden.js';
import { createTopic, deleteTopic, produceGolden, readTopic } from '../src/processes.js';

const topics: string[] = [];
afterAll(async () => {
  for (const t of topics) await deleteTopic(t);
});

function sequence(tenant: string, n: number): GoldenEvent[] {
  const t0 = Date.parse('2026-11-28T00:00:00Z');
  return Array.from({ length: n }, (_, i) => ({ event_id: randomUUID(), tenant_id: tenant, type: 'seq', occurred_at: new Date(t0 + i * 100).toISOString(), received_at: new Date(t0 + i * 100 + 50).toISOString(), payload: { seq: i } }));
}

/** Pairs (i < j) in arrival order with seq_i > seq_j, counted as adjacent descents (enough to show order is lost). */
const descents = (seqs: number[]) => seqs.reduce((n, s, i) => n + (i > 0 && s < seqs[i - 1] ? 1 : 0), 0);

describe('[G30.ordering] ordering with salting', () => {
  it.each([1, 4, 8])('K = %i: per-bucket order kept; across buckets lost when K > 1', async (k) => {
    const topic = await createTopic(8);
    topics.push(topic);
    const tenant = `ord_${randomUUID().slice(0, 8)}`;
    const n = 2_000;
    await produceGolden(topic, sequence(tenant, n), 'tenant', { [tenant]: k });
    const recs = await readTopic(topic, 30_000, (r) => r.length >= n);
    expect(recs).toHaveLength(n);
    const seqOf = (r: (typeof recs)[number]) => JSON.parse(r.value!.toString()).payload.seq as number;

    // per key: one partition, increasing seq in offset order
    const byKey = new Map<string, typeof recs>();
    for (const r of recs) byKey.set(r.key!, [...(byKey.get(r.key!) ?? []), r]);
    expect(byKey.size).toBe(k);
    for (const [key, rs] of byKey) {
      expect(new Set(rs.map((r) => r.partition)).size, key).toBe(1);
      const ordered = [...rs].sort((a, b) => Number(a.offset) - Number(b.offset)).map(seqOf);
      expect(descents(ordered), key).toBe(0);
      if (k > 1) expect(rs.every((r) => r.headers[HEADER_BUCKET] === key.split(':').at(-1))).toBe(true);
    }

    // across the tenant, as the consumer received it
    const arrival = recs.map(seqOf);
    const partitions = new Set(recs.map((r) => r.partition)).size;
    if (k === 1) {
      expect(partitions).toBe(1);
      expect(descents(arrival)).toBe(0);
    } else {
      expect(partitions).toBeGreaterThan(1);
      expect(descents(arrival)).toBeGreaterThan(0);
    }
  });
});
