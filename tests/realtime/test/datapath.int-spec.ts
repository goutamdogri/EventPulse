// S9-F1 against real Kafka (plan step 2.8): aggregates on a private topic -> a gateway process of the suite's own ->
// WS and SSE clients. Needs make up (Kafka, schema registry, Redis, admin-api, query-api for tickets).

import { randomBytes } from 'node:crypto';
import { AggregateProducer, createKey, createTenant, issueTicket, sseConnect, toWs, wsConnect } from '../src/index.js';
import type { AggregateInput, TestKey, WsClient } from '../src/index.js';
import { GatewayProcess, createTestTopic, deleteTestTopic } from '../src/gateway-process.js';

const TOPIC = `rt-test-agg-${randomBytes(3).toString('hex')}`;
const M = 60_000;
const NOW = Date.now();
const T0 = NOW - (NOW % M) - 2 * M; // recent: inside the warm-up horizon and retention
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

let gw: GatewayProcess;
let producer: AggregateProducer;
let tenant: string;
let key: TestKey;

const agg = (o: Partial<AggregateInput>): AggregateInput => ({ tenant_id: tenant, type: 'order.created', window: '1m', window_start: T0, window_end: T0 + M, cnt: 1, version: 2, ...o });

async function ticket(k: TestKey = key): Promise<string> {
  for (;;) {
    const t = await issueTicket(k.key);
    if (t.status === 201) return t.ticket!;
    if (t.status !== 429) throw new Error(`ticket ${t.status}`);
    await sleep(1000);
  }
}

async function openWs(k: TestKey = key): Promise<WsClient> {
  const r = await wsConnect(`${toWs(gw.url)}/v1/realtime/ws?ticket=${encodeURIComponent(await ticket(k))}`);
  if (!r.client) throw new Error(`refused ${r.rejectedStatus} ${JSON.stringify(r.rejectedBody)}`);
  await r.client.next((f) => f.type === 'hello');
  return r.client;
}

const subFrame = (id: string, types = ['order.created']) => ({ type: 'subscribe', id, metric: 'count', window: '1m', types });

beforeAll(async () => {
  await createTestTopic(TOPIC, 3);
  producer = new AggregateProducer(TOPIC);
  await producer.start();
  tenant = await createTenant('rtdp');
  key = await createKey(tenant);
  gw = new GatewayProcess(8125, { GW_INSTANCE_ID: 'gw-int', AGGREGATES_TOPIC: TOPIC, GW_REVOCATION: 'off', GW_CONNECT_RATE_PER_IP: '100', GW_CONNECT_BURST_PER_IP: '100' });
  await gw.start();
  await gw.waitReady();
});

afterAll(async () => {
  await gw?.stop();
  await producer?.stop();
  await deleteTestTopic(TOPIC);
});

describe('data path (real Kafka)', () => {
  it('partials of two source partitions -> the subscriber sees the merged value (snapshot, then updates)', async () => {
    const c = await openWs();
    c.send(subFrame('s1'));
    expect(await c.next((f) => f.type === 'snapshot')).toMatchObject({ sub: 's1', seq: 1, data: [] });
    await producer.publish([agg({ src_partition: 0, cnt: 3, version: 6 })]);
    expect(await c.next((f) => f.type === 'update' && f.data[0]?.v === 3)).toMatchObject({ seq: 2 });
    await producer.publish([agg({ src_partition: 1, cnt: 4, version: 8 })]);
    expect(await c.next((f) => f.type === 'update' && f.data[0]?.v === 7)).toMatchObject({ data: [{ key: `order.created|${T0}`, ws: T0, f: false }] });
    // A replayed older version changes nothing; the final versions make the cell final.
    await producer.publish([agg({ src_partition: 0, cnt: 1, version: 2 }), agg({ src_partition: 0, cnt: 3, version: 7, is_final: true }), agg({ src_partition: 1, cnt: 4, version: 9, is_final: true })]);
    const fin = await c.next((f) => f.type === 'update' && f.data[0]?.f === true);
    expect(fin.data[0].v).toBe(7);
    c.close();
  });

  it('another tenant subscribed to the same type never sees this tenant\'s series (step 1 carry-over) [G34.datapath]', async () => {
    const otherTenant = await createTenant('rtdp2');
    const otherKey = await createKey(otherTenant);
    const mine = await openWs();
    const theirs = await openWs(otherKey);
    mine.send(subFrame('x', ['shared.type']));
    theirs.send(subFrame('x', ['shared.type']));
    await mine.next((f) => f.type === 'snapshot');
    expect(await theirs.next((f) => f.type === 'snapshot')).toMatchObject({ data: [] });
    await producer.publish([agg({ type: 'shared.type', cnt: 9, version: 18 })]);
    await mine.next((f) => f.type === 'update' && f.data[0]?.v === 9);
    // theirs gets its own data only: publish one for the other tenant and see exactly that.
    await producer.publish([agg({ tenant_id: otherTenant, type: 'shared.type', cnt: 1, version: 2 })]);
    const u = await theirs.next((f) => f.type === 'update');
    expect(u.data).toEqual([expect.objectContaining({ t: 'shared.type', v: 1 })]);
    expect(theirs.frames.filter((f) => f.type === 'update').every((f) => f.data.every((d: any) => d.v === 1))).toBe(true);
    mine.close();
    theirs.close();
  });

  it('WS and SSE deliver identical data for the same subscription (PRD test)', async () => {
    const types = ['pay.ok', 'pay.fail'];
    const spec = { id: 'same', metric: 'count', window: '1m', types };
    await producer.publish([agg({ type: 'pay.ok', cnt: 5, version: 10 })]);
    await sleep(500); // in the state before both subscribe: both snapshots contain it
    const ws = await openWs();
    ws.send({ type: 'subscribe', ...spec });
    const sse = await sseConnect(`${gw.url}/v1/realtime/sse?ticket=${encodeURIComponent(await ticket())}&subs=${encodeURIComponent(JSON.stringify([spec]))}`);
    await ws.next((f) => f.type === 'snapshot');
    await sse.next((e) => e.event === 'snapshot');
    const script: AggregateInput[] = [
      agg({ type: 'pay.ok', src_partition: 1, cnt: 2, version: 4 }),
      agg({ type: 'pay.fail', cnt: 1, version: 2 }),
      agg({ type: 'pay.ok', window_start: T0 + M, window_end: T0 + 2 * M, cnt: 3, version: 6 }),
      agg({ type: 'pay.ok', cnt: 6, version: 13, is_final: true }),
      agg({ type: 'pay.fail', cnt: 1, version: 1 }), // stale
    ];
    // Throttled at 4/s (step 3): how many frames the script makes depends on Kafka timing (records arriving within one
    // period share a frame), but both subscriptions are in one group, so whatever the frames are, they are the same.
    for (const r of script) {
      await producer.publish([r]);
      await sleep(400);
    }
    // Last change of the script: pay.ok T0 = 6 (partition 0, final) + 2 (partition 1, not final) = 8.
    const isFinal = (f: any) => f.type === 'update' && f.data.some((d: any) => d.key === `pay.ok|${T0}` && d.v === 8);
    await ws.next(isFinal);
    await sse.next((e) => e.event === 'update' && isFinal(JSON.parse(e.data)));
    await sleep(600);
    const norm = (frames: any[]) => frames.filter((f) => f.type === 'snapshot' || f.type === 'update').map(({ type, seq, data, remove, truncated }) => ({ type, seq, data, remove, truncated }));
    const viaWs = norm(ws.frames);
    const viaSse = norm(sse.events.map((e) => JSON.parse(e.data)));
    expect(viaWs.length).toBeGreaterThanOrEqual(2);
    expect(viaSse).toEqual(viaWs);
    // The stale record changed nothing: pay.fail stays 1.
    expect(viaWs.flatMap((f) => f.data).filter((d: any) => d.t === 'pay.fail').map((d: any) => d.v)).toEqual([1]);
    ws.close();
    sse.close();
  });

  it('restart: readiness 503 during warm-up, then the snapshot equals the one before the restart', async () => {
    const many: AggregateInput[] = [];
    // 30 types x 10 windows, partials spread over 3 source partitions.
    for (let i = 0; i < 300; i++) {
      const start = T0 - (Math.floor(i / 30) % 10) * M;
      many.push(agg({ type: `bulk.${i % 30}`, window_start: start, window_end: start + M, src_partition: i % 3, cnt: i, version: 2 + i }));
    }
    await producer.publish(many);
    await sleep(1000);
    const types = Array.from({ length: 30 }, (_, i) => `bulk.${i}`);
    const before = await openWs();
    before.send(subFrame('b', types));
    const snapBefore = await before.next((f) => f.type === 'snapshot');
    expect(snapBefore.data.length).toBe(300);
    before.close();

    await gw.stop();
    await gw.start();
    const first = await fetch(`${gw.url}/readyz`);
    const body: any = await first.json();
    expect(first.status).toBe(503);
    expect(body.checks.warmup).toBe(false);
    await gw.waitReady();
    const stats: any = await (await fetch(`${gw.url}/debug/stats`)).json();
    expect(stats.source).toMatchObject({ warmed_up: true });
    expect(stats.source.warmup_records).toBeGreaterThan(300);

    const after = await openWs();
    after.send(subFrame('b', types));
    const snapAfter = await after.next((f) => f.type === 'snapshot');
    expect(snapAfter.data).toEqual(snapBefore.data);
    after.close();
  });
});
