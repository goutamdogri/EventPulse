// S3-F8 / G5: late and out-of-order events are stored correctly. Property tests (fast-check) against a reference
// model keyed by (tenant_id, event_id). S4-F9: storage is ClickHouse events_raw, read under FINAL.
//
// 1. The real raw-sink BatchWriter (services/sink-clickhouse) against the ClickHouse test database, >= 1,000 runs
//    (PROPERTY_RUNS=10000 for a nightly run): a set of events with random lateness (0 s .. 24 h), exact AND conflicting
//    duplicates mixed in, shuffled, split into random batches (each its own INSERT, no dedup token: every copy is
//    stored and must be collapsed). Under FINAL: exactly one row per key; the stored set == the reference set; per-tenant
//    counts and min/max(occurred_at) == reference; every row's content == one delivered copy of its key (an exact
//    copy's content exactly). Which conflicting copy wins is NOT part of the claim (ClickHouse keeps the latest
//    inserted; see docs/delivery-guarantees.md G2).
// 2. The same idea through the whole pipeline (API -> Kafka -> sink-clickhouse), fewer runs (PIPELINE_PROPERTY_RUNS,
//    20): shuffled, late, exact resends mixed in, sent concurrently in random groups.
//
// Each run uses its own tenants (no truncation needed); everything is deleted at the end.
import { randomUUID } from 'node:crypto';
import fc from 'fast-check';
import { encodeEvent } from '@eventpulse/kafka-config';
import type { RawMessage } from '@eventpulse/sink-common';
import { RawBatchWriter } from '../../../services/sink-clickhouse/src/raw/writer.js';
import { StoreProbe, createTopic, deleteTopic, spawnSink, waitFor, waitReady } from '../src/harness.js';
import type { SinkProcess } from '../src/harness.js';
import { postEvent, spawnApi, waitApiReady } from '../src/api-process.js';
import type { ApiProcess } from '../src/api-process.js';

const RUNS = Number(process.env.PROPERTY_RUNS ?? 1000);
const PIPELINE_RUNS = Number(process.env.PIPELINE_PROPERTY_RUNS ?? 20);
const H = 3_600_000;

interface Ev {
  tenant_id: string;
  event_id: string;
  type: string;
  occurred_at: string;
  received_at: string;
  payload: Record<string, unknown>;
}

const contentKey = (e: Ev) => `${e.tenant_id}|${e.event_id}`;
const fingerprint = (e: { type: string; occurred_at: string; received_at: string; payload: unknown }) =>
  JSON.stringify([e.type, e.occurred_at, e.received_at, e.payload]);

/** The Kafka record the API would have produced for this event (JSON encoding), at this offset. */
function toMessage(e: Ev, offset: number): RawMessage {
  const enc = encodeEvent({ tenantId: e.tenant_id, event: { event_id: e.event_id, type: e.type, occurred_at: e.occurred_at, schema_version: 1, payload: e.payload }, receivedAt: new Date(e.received_at), requestId: 'prop', keyMode: 'event' });
  return { partition: 0, offset: String(offset), key: enc.key, value: enc.value, headers: enc.headers };
}

/** One generated case: the delivered sequence (shuffled, with duplicates) and how it is chunked. */
const caseArb = (now: number) =>
  fc
    .record({
      tenants: fc.integer({ min: 1, max: 3 }),
      base: fc.array(
        fc.record({
          tenant: fc.nat({ max: 2 }),
          lateMs: fc.integer({ min: 0, max: 24 * H }), // lateness 0 s .. 24 h
          receivedLagMs: fc.integer({ min: 0, max: 5_000 }),
          n: fc.integer({ min: -1_000_000, max: 1_000_000 }),
          s: fc.string({ maxLength: 12 }),
        }),
        { minLength: 1, maxLength: 30 },
      ),
      dups: fc.array(fc.record({ of: fc.nat(), conflicting: fc.boolean() }), { maxLength: 20 }),
      order: fc.array(fc.double({ min: 0, max: 1, noNaN: true }), { minLength: 50, maxLength: 50 }),
      cuts: fc.array(fc.integer({ min: 1, max: 12 }), { minLength: 1, maxLength: 20 }),
    })
    .map((c) => {
      const run = randomUUID().slice(0, 8);
      const tenantIds = Array.from({ length: c.tenants }, (_, i) => `prop_${run}_${i}`);
      const base: Ev[] = c.base.map((b) => ({
        tenant_id: tenantIds[b.tenant % c.tenants],
        event_id: randomUUID(),
        type: 'prop.event',
        occurred_at: new Date(now - b.lateMs).toISOString(),
        received_at: new Date(now + b.receivedLagMs).toISOString(),
        payload: { n: b.n, s: b.s },
      }));
      const copies: Ev[] = c.dups.map((d) => {
        const src = base[d.of % base.length];
        // An exact copy (redelivery, replay, client resend) or a conflicting one (a reused event_id: producer bug).
        return d.conflicting ? { ...src, payload: { ...src.payload, conflict: d.of } } : { ...src };
      });
      const all = [...base, ...copies];
      const delivered = all.map((e, i) => ({ e, k: c.order[i % c.order.length] + i * 1e-9 })).sort((a, b) => a.k - b.k).map((x) => x.e);
      const chunks: Ev[][] = [];
      for (let i = 0, j = 0; i < delivered.length; j++) {
        const size = c.cuts[j % c.cuts.length];
        chunks.push(delivered.slice(i, i + size));
        i += size;
      }
      return { tenantIds, delivered, chunks, generatedDuplicates: copies.length };
    });

/** Reference model: the set of keys, and every content delivered for each key. */
function reference(delivered: Ev[]) {
  const m = new Map<string, Ev[]>();
  for (const e of delivered) m.set(contentKey(e), [...(m.get(contentKey(e)) ?? []), e]);
  return m;
}

describe('S3-F8 property: order and lateness do not change what is stored', () => {
  const store = new StoreProbe();
  const tenants: string[] = [];
  afterAll(async () => {
    for (let i = 0; i < tenants.length; i += 500) await store.cleanup(tenants.slice(i, i + 500));
    await store.end();
  });

  it(`[G5.property] raw-sink BatchWriter, ${RUNS} runs: one row per key under FINAL; stored set == reference; counts and min/max(occurred_at) match; content is a delivered copy`, async () => {
    const writer = new RawBatchWriter({ ch: store.ch, table: 'events_raw', acceptJson: true, valuePath: ['value'] });
    const now = Date.now();
    let checkedRows = 0;
    await fc.assert(
      fc.asyncProperty(caseArb(now), async (c) => {
        tenants.push(...c.tenantIds);
        let written = 0;
        let offset = 0;
        for (const ch of c.chunks) {
          // No dedup token: every batch is its own INSERT, so every copy is stored and FINAL must collapse it.
          const w = await writer.write(ch.map((e) => toMessage(e, offset++)), undefined);
          written += w.rows;
          expect(w.deadLetters.size).toBe(0);
        }
        expect(written).toBe(c.delivered.length);
        const ref = reference(c.delivered);
        const stored = await store.rows(c.tenantIds);
        // One row per key, the same set of keys.
        expect(stored.length).toBe(ref.size);
        for (const r of stored) {
          const copies = ref.get(`${r.tenant_id}|${r.event_id}`);
          expect(copies, `unexpected row ${r.tenant_id}/${r.event_id}`).toBeDefined();
          // occurred_at / received_at to the millisecond; content == one delivered copy (the only one if all are equal).
          const got = fingerprint({ type: r.type, occurred_at: r.occurred_at.toISOString(), received_at: r.received_at.toISOString(), payload: r.payload });
          expect(copies!.map(fingerprint), `${r.tenant_id}/${r.event_id}`).toContain(got);
        }
        // Per tenant: count and event-time range.
        for (const t of c.tenantIds) {
          const mine = [...ref.values()].map((cs) => cs[0]).filter((e) => e.tenant_id === t).map((e) => Date.parse(e.occurred_at));
          const rows = stored.filter((r) => r.tenant_id === t).map((r) => r.occurred_at.getTime());
          expect(rows.length).toBe(mine.length);
          if (mine.length) {
            expect(Math.min(...rows)).toBe(Math.min(...mine));
            expect(Math.max(...rows)).toBe(Math.max(...mine));
          }
        }
        checkedRows += stored.length;
      }),
      { numRuns: RUNS, endOnFailure: true },
    );
    expect(checkedRows).toBeGreaterThan(RUNS); // the property really looked at rows
  }, 900_000);
});

describe('S3-F8 property through the pipeline (API -> Kafka -> sink)', () => {
  const store = new StoreProbe();
  const tenant = `propipe_${randomUUID().slice(0, 8)}`;
  const apiKey = `k_${randomUUID()}`;
  let topic: string;
  let api: ApiProcess;
  let sink: SinkProcess;

  beforeAll(async () => {
    topic = await createTopic(3);
    api = spawnApi({ KAFKA_TOPIC: topic, API_KEYS: `${apiKey}:${tenant}`, IDEM_KEY_PREFIX: `pp${randomUUID().slice(0, 6)}` });
    sink = spawnSink({ CONSUMER_TOPIC: topic, CONSUMER_GROUP_ID: `propipe-${randomUUID().slice(0, 8)}`, CH_BATCH_MAX_ROWS: '50' });
    await Promise.all([waitApiReady(api), waitReady(sink)]);
  });
  afterAll(async () => {
    await Promise.all([api?.stop(), sink?.stop()]);
    await deleteTopic(topic);
    await store.cleanup(tenant);
    await store.end();
  });

  it(`[G5.property-pipeline] ${PIPELINE_RUNS} runs: shuffled, late (0 s .. 24 h), resends mixed in, concurrent sends: stored == sent, received_at = server time`, async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.record({
          events: fc.array(fc.record({ lateMs: fc.integer({ min: 0, max: 24 * H }), n: fc.integer(), offsetMin: fc.constantFrom(0, 60, -300, 330) }), { minLength: 1, maxLength: 40 }),
          resends: fc.array(fc.nat(), { maxLength: 15 }),
          order: fc.array(fc.double({ min: 0, max: 1, noNaN: true }), { minLength: 60, maxLength: 60 }),
          group: fc.integer({ min: 1, max: 10 }),
        }),
        async (c) => {
          const now = Date.now();
          const sent = c.events.map((x) => {
            const t = new Date(now - x.lateMs);
            // The same instant written in another zone offset: stored as UTC (millisecond precision).
            const local = new Date(t.getTime() + x.offsetMin * 60_000).toISOString().replace('Z', '');
            const sign = x.offsetMin >= 0 ? '+' : '-';
            const off = `${sign}${String(Math.floor(Math.abs(x.offsetMin) / 60)).padStart(2, '0')}:${String(Math.abs(x.offsetMin) % 60).padStart(2, '0')}`;
            return { body: { event_id: randomUUID(), type: 'prop.pipe', occurred_at: `${local}${off}`, schema_version: 1, payload: { n: x.n } }, utc: t.toISOString() };
          });
          const delivery = [...sent, ...c.resends.map((r) => sent[r % sent.length])]
            .map((e, i) => ({ e, k: c.order[i % c.order.length] + i * 1e-9 }))
            .sort((a, b) => a.k - b.k)
            .map((x) => x.e);
          const t0 = Date.now();
          for (let i = 0; i < delivery.length; i += c.group) {
            // A resend racing its original gets 409 (still in progress): the client retries, as the contract says.
            const send = async (body: object) => {
              for (let attempt = 0; attempt < 50; attempt++) {
                const r = await postEvent(api, apiKey, body);
                if (r.status !== 409) return r.status;
                await new Promise((res) => setTimeout(res, 20));
              }
              return 409;
            };
            const rs = await Promise.all(delivery.slice(i, i + c.group).map((e) => send(e.body)));
            for (const r of rs) expect(r).toBe(202);
          }
          const t1 = Date.now();
          const ids = sent.map((e) => e.body.event_id);
          await waitFor(async () => (await store.countIds(tenant, ids)) === ids.length, 30_000, 'pipeline stored the run');
          const rows = await store.rows(tenant, ids);
          expect(rows).toHaveLength(ids.length); // one row per event under FINAL, resends included
          const byId = new Map(rows.map((r) => [r.event_id, r]));
          for (const e of sent) {
            const r = byId.get(e.body.event_id)!;
            expect(r.occurred_at.toISOString()).toBe(e.utc);
            expect(r.payload).toEqual(e.body.payload);
            expect(r.received_at.getTime()).toBeGreaterThanOrEqual(t0 - 5); // server time of the request, not the client's
            expect(r.received_at.getTime()).toBeLessThanOrEqual(t1 + 5);
          }
        },
      ),
      { numRuns: PIPELINE_RUNS, endOnFailure: true },
    );
  }, 600_000);
});
