// S9-F2 against real Kafka (plan step 3.6): 2,000 aggregate records/s for one tenant for 10 s -> each subscriber gets
// at most 4 x 10 + 1 update frames, its view at the end equals the gateway's state, and the conflation ratio is > 1.
// Own topic and own gateway process (default GW_RATE_HZ=4). Needs make up.

import { randomBytes } from 'node:crypto';
import { AggregateProducer, createKey, createTenant, issueTicket, sseConnect, toWs, wsConnect } from '../src/index.js';
import type { AggregateInput, TestKey, WsClient } from '../src/index.js';
import { GatewayProcess, createTestTopic, deleteTestTopic } from '../src/gateway-process.js';

const TOPIC = `rt-test-thr-${randomBytes(3).toString('hex')}`;
const M = 60_000;
const NOW = Date.now();
const T0 = NOW - (NOW % M) - 2 * M;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const TYPES = Array.from({ length: 20 }, (_, i) => `hot.${i}`);

let gw: GatewayProcess;
let producer: AggregateProducer;
let tenant: string;
let key: TestKey;

async function ticket(): Promise<string> {
  for (;;) {
    const t = await issueTicket(key.key);
    if (t.status === 201) return t.ticket!;
    if (t.status !== 429) throw new Error(`ticket ${t.status}`);
    await sleep(1000);
  }
}

async function openWs(): Promise<WsClient> {
  const r = await wsConnect(`${toWs(gw.url)}/v1/realtime/ws?ticket=${encodeURIComponent(await ticket())}`);
  if (!r.client) throw new Error(`refused ${r.rejectedStatus}`);
  await r.client.next((f) => f.type === 'hello');
  return r.client;
}

/** cell key -> value after applying snapshot, updates and removes in order. */
function view(frames: any[]): Record<string, number | null> {
  const cells: Record<string, number | null> = {};
  for (const f of frames) {
    if (f.type !== 'snapshot' && f.type !== 'update') continue;
    for (const k of f.remove ?? []) delete cells[k];
    for (const d of f.data) cells[d.key] = d.v;
  }
  return cells;
}

const metric = async (name: string): Promise<number> => {
  const text = await (await fetch(`${gw.url}/metrics`)).text();
  const m = new RegExp(`^${name} (\\S+)$`, 'm').exec(text);
  return m ? Number(m[1]) : NaN;
};

beforeAll(async () => {
  await createTestTopic(TOPIC, 3);
  producer = new AggregateProducer(TOPIC);
  await producer.start();
  tenant = await createTenant('rtthr');
  key = await createKey(tenant);
  gw = new GatewayProcess(8126, { GW_INSTANCE_ID: 'gw-thr', AGGREGATES_TOPIC: TOPIC, GW_REVOCATION: 'off', GW_CONNECT_RATE_PER_IP: '100', GW_CONNECT_BURST_PER_IP: '100' });
  await gw.start();
  await gw.waitReady();
});

afterAll(async () => {
  await gw?.stop();
  await producer?.stop();
  await deleteTestTopic(TOPIC);
});

describe('throttling at a high input rate (real Kafka)', () => {
  it('2,000 records/s for 10 s -> <= 41 update frames per subscriber, final view = state, conflation > 1 [G35.throttle]', async () => {
    const spec = { id: 'hot', metric: 'count', window: '1m', types: TYPES };
    const a = await openWs();
    const b = await openWs();
    a.send({ type: 'subscribe', ...spec });
    b.send({ type: 'subscribe', ...spec });
    const snapA = await a.next((f) => f.type === 'snapshot');
    await b.next((f) => f.type === 'snapshot');
    expect(snapA.rate_hz).toBe(4);
    const sse = await sseConnect(`${gw.url}/v1/realtime/sse?ticket=${encodeURIComponent(await ticket())}&subs=${encodeURIComponent(JSON.stringify([{ ...spec, max_hz: 1 }]))}`);
    const snapSse = await sse.next((e) => e.event === 'snapshot');
    expect(JSON.parse(snapSse.data).rate_hz).toBe(1);

    const inBefore = await metric('ep_gw_updates_in_total');
    const sentBefore = await metric('ep_gw_cells_sent_total');
    // 10 s x 10 batches of 200: 20 types x 2 windows x 3 source partitions, version rising every batch.
    const t0 = Date.now();
    let version = 2;
    let published = 0;
    for (let batch = 0; batch < 100; batch++) {
      version += 2;
      const recs: AggregateInput[] = [];
      for (let i = 0; i < 200; i++) {
        const k = Math.floor(i / 20); // 0..9: window k % 2, source partition floor(k / 2) % 3
        const w = k % 2;
        recs.push({ tenant_id: tenant, type: TYPES[i % 20], window: '1m', window_start: T0 + w * M, window_end: T0 + (w + 1) * M, src_partition: Math.floor(k / 2) % 3, cnt: batch + 1, version });
      }
      await producer.publish(recs);
      published += recs.length;
      const due = t0 + (batch + 1) * 100;
      if (due > Date.now()) await sleep(due - Date.now());
    }
    const seconds = (Date.now() - t0) / 1000;
    await sleep(1500); // the last records reach the gateway and one more frame goes out

    const upA = a.frames.filter((f) => f.type === 'update');
    const upB = b.frames.filter((f) => f.type === 'update');
    const upSse = sse.events.filter((e) => e.event === 'update');
    console.log(`[throttle] ${published} records in ${seconds.toFixed(1)} s; frames: ws ${upA.length}, ${upB.length}, sse(1 Hz) ${upSse.length}`);
    // Upper bound: the plan's 4 x 10 + 1. Lower bound: changes arrive all the time, so nearly every slot has a frame;
    // far fewer means the source delivers in bursts (consume() waiting to fill its batch: fixed in step 3).
    const secs = Math.ceil(seconds);
    expect(upA.length).toBeLessThanOrEqual(4 * secs + 1);
    expect(upB.length).toBeLessThanOrEqual(4 * secs + 1);
    expect(upA.length).toBeGreaterThanOrEqual(3 * secs);
    expect(upSse.length).toBeLessThanOrEqual(secs + 1);
    expect(upSse.length).toBeGreaterThanOrEqual(secs - 1);

    // The client's view at the end = the gateway's state (a fresh snapshot), for every transport and rate.
    const c = await openWs();
    c.send({ type: 'subscribe', ...spec });
    const fresh = view([await c.next((f) => f.type === 'snapshot')]);
    expect(Object.keys(fresh)).toHaveLength(40);
    expect(view([snapA, ...a.frames])).toEqual(fresh);
    expect(view(b.frames)).toEqual(fresh);
    expect(view(sse.events.map((e) => JSON.parse(e.data)))).toEqual(fresh);

    const ratio = ((await metric('ep_gw_updates_in_total')) - inBefore) / ((await metric('ep_gw_cells_sent_total')) - sentBefore);
    console.log(`[throttle] conflation ratio ${ratio.toFixed(1)}`);
    expect(ratio).toBeGreaterThan(1);
    a.close();
    b.close();
    c.close();
    sse.close();
  });
});
