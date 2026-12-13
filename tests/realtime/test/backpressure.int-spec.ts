// S9-F3 against real Kafka and real sockets (plan step 4.6). Two gateway processes of the suite's own on a private
// topic: A with the policy (short grace so the suite is quick), B with GW_BACKPRESSURE=off. A load loop publishes
// 4,000 records/s over 50 types x 20 windows; a client with 10 subscriptions of all 50 types receives about
// 10 x 75 KB per 250 ms, enough to fill any socket buffer within seconds once it stops reading. Needs make up.

import { randomBytes } from 'node:crypto';
import { AggregateProducer, createKey, createTenant, issueTicket, sseConnect, toWs, wsConnect } from '../src/index.js';
import type { AggregateInput, TestKey, WsClient } from '../src/index.js';
import { GatewayProcess, createTestTopic, deleteTestTopic } from '../src/gateway-process.js';

const TOPIC = `rt-test-bp-${randomBytes(3).toString('hex')}`;
const M = 60_000;
const NOW = Date.now();
const T0 = NOW - (NOW % M);
const KB = 1024;
const MB = 1024 * KB;
const TYPES = Array.from({ length: 50 }, (_, i) => `bp.${i}`);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

const LIMITS = { GW_REVOCATION: 'off', GW_CONNECT_RATE_PER_IP: '500', GW_CONNECT_BURST_PER_IP: '500', GW_CONNECT_RATE_PER_TENANT: '500', GW_CONNECT_BURST_PER_TENANT: '500', GW_MAX_CONN_PER_TENANT: '200', AGGREGATES_TOPIC: TOPIC };
const POLICY = { GW_BUFFER_HIGH: String(256 * KB), GW_BUFFER_LOW: String(64 * KB), GW_BUFFER_HARD: String(4 * MB), GW_SLOW_GRACE_MS: '3000' };

let gwA: GatewayProcess;
let gwB: GatewayProcess;
let producer: AggregateProducer;
let tenant: string;
let key: TestKey;
let version = 2;

async function ticket(): Promise<string> {
  for (;;) {
    const t = await issueTicket(key.key);
    if (t.status === 201) return t.ticket!;
    if (t.status !== 429) throw new Error(`ticket ${t.status}`);
    await sleep(500);
  }
}

async function openWs(gw: GatewayProcess): Promise<WsClient> {
  const r = await wsConnect(`${toWs(gw.url)}/v1/realtime/ws?ticket=${encodeURIComponent(await ticket())}`);
  if (!r.client) throw new Error(`refused ${r.rejectedStatus} ${JSON.stringify(r.rejectedBody)}`);
  await r.client.next((f) => f.type === 'hello');
  return r.client;
}

const bigSpec = (i: number) => ({ id: `big${i}`, metric: 'count', window: '1m', types: TYPES });

/** A client with 10 subscriptions of every type, snapshots received. */
async function heavyClient(gw: GatewayProcess): Promise<WsClient> {
  const c = await openWs(gw);
  for (let i = 0; i < 10; i++) c.send({ type: 'subscribe', ...bigSpec(i) });
  for (let i = 0; i < 10; i++) await c.next((f) => f.type === 'snapshot' && f.sub === `big${i}`);
  return c;
}

/** Publishes 1,000 records every 250 ms (every cell changes each time) until stopped. */
function startLoad(): () => Promise<void> {
  let running = true;
  const done = (async () => {
    while (running) {
      const t = Date.now();
      version += 2;
      const recs: AggregateInput[] = [];
      for (let w = 0; w < 20; w++) for (const type of TYPES) recs.push({ tenant_id: tenant, type, window: '1m', window_start: T0 - w * M, window_end: T0 - w * M + M, cnt: version, version });
      await producer.publish(recs);
      await sleep(Math.max(0, 250 - (Date.now() - t)));
    }
  })();
  return async () => {
    running = false;
    await done;
  };
}

async function metrics(gw: GatewayProcess): Promise<string> {
  return (await fetch(`${gw.url}/metrics`)).text();
}
/** Sum of every sample of `name` whose labels contain all of `labels`. */
function value(text: string, name: string, labels: Record<string, string> = {}): number {
  let sum = 0;
  for (const line of text.split('\n')) {
    const m = new RegExp(`^${name}(\\{[^}]*\\})? (\\S+)$`).exec(line);
    if (!m) continue;
    if (Object.entries(labels).every(([k, v]) => (m[1] ?? '').includes(`${k}="${v}"`))) sum += Number(m[2]);
  }
  return sum;
}
const rss = async (gw: GatewayProcess) => ((await (await fetch(`${gw.url}/debug/stats`)).json()) as any).memory.rss as number;

/** p99 of a histogram between two scrapes (upper bound of the bucket it falls in). */
function p99(before: string, after: string, name: string): number {
  const buckets = (text: string) => {
    const out = new Map<number, number>();
    for (const line of text.split('\n')) {
      const m = new RegExp(`^${name}_bucket\\{.*le="([^"]+)".*\\} (\\S+)$`).exec(line);
      if (m) out.set(m[1] === '+Inf' ? Infinity : Number(m[1]), Number(m[2]));
    }
    return out;
  };
  const a = buckets(before);
  const b = buckets(after);
  const les = [...b.keys()].sort((x, y) => x - y);
  const total = (b.get(Infinity) ?? 0) - (a.get(Infinity) ?? 0);
  for (const le of les) if ((b.get(le)! - (a.get(le) ?? 0)) >= 0.99 * total) return le;
  return Infinity;
}

const socketOf = (c: WsClient) => (c.ws as any)._socket as import('node:net').Socket;

beforeAll(async () => {
  await createTestTopic(TOPIC, 3);
  producer = new AggregateProducer(TOPIC);
  await producer.start();
  tenant = await createTenant('rtbp');
  key = await createKey(tenant);
  gwA = new GatewayProcess(8127, { GW_INSTANCE_ID: 'gw-bp-a', ...LIMITS, ...POLICY });
  gwB = new GatewayProcess(8128, { GW_INSTANCE_ID: 'gw-bp-b', ...LIMITS, ...POLICY, GW_BACKPRESSURE: 'off' });
  await Promise.all([gwA.start(), gwB.start()]);
  await Promise.all([gwA.waitReady(), gwB.waitReady()]);
  const stop = startLoad(); // every cell exists before the first snapshot
  await sleep(1000);
  await stop();
});

afterAll(async () => {
  await Promise.all([gwA?.stop(), gwB?.stop()]);
  await producer?.stop();
  await deleteTestTopic(TOPIC);
});

describe('backpressure (real sockets)', () => {
  it('a WS client that stops reading: buffer bounded near HIGH, closed 4009 after the grace, RSS bounded [G36.bounded]', async () => {
    const c = await heavyClient(gwA);
    const rss0 = await rss(gwA);
    const m0 = await metrics(gwA);
    socketOf(c).pause();
    const stop = startLoad();
    let maxTotal = 0;
    let pausedSeen = false;
    const t0 = Date.now();
    while (Date.now() - t0 < 9_000) {
      const m = await metrics(gwA);
      maxTotal = Math.max(maxTotal, value(m, 'ep_gw_total_buffered_bytes'));
      pausedSeen ||= value(m, 'ep_gw_paused_connections') === 1;
      if (value(m, 'ep_gw_slow_disconnects_total', { transport: 'ws', reason: 'grace' }) > value(m0, 'ep_gw_slow_disconnects_total', { transport: 'ws', reason: 'grace' })) break;
      await sleep(200);
    }
    const rss1 = await rss(gwA);
    await stop();
    const m1 = await metrics(gwA);
    console.log(`[bp] stalled ws: paused after ${pausedSeen}, max buffered ${(maxTotal / KB).toFixed(0)} KB, closed after ${Date.now() - t0} ms, rss +${((rss1 - rss0) / MB).toFixed(1)} MB`);
    expect(pausedSeen).toBe(true);
    expect(value(m1, 'ep_gw_pauses_total') - value(m0, 'ep_gw_pauses_total')).toBe(1);
    expect(value(m1, 'ep_gw_slow_disconnects_total', { transport: 'ws', reason: 'grace' }) - value(m0, 'ep_gw_slow_disconnects_total', { transport: 'ws', reason: 'grace' })).toBe(1);
    expect(maxTotal).toBeGreaterThan(256 * KB);
    expect(maxTotal).toBeLessThan(4 * MB); // HIGH + at most one tick of frames, never the hard cap
    expect(rss1 - rss0).toBeLessThan(64 * MB);
    socketOf(c).resume();
    await c.closed; // the connection is gone (4009, or the reset after the 2 s terminate)
    await sleep(300);
    expect(value(await metrics(gwA), 'ep_gw_paused_connections')).toBe(0);
  });

  it('GW_BACKPRESSURE=off: the same client makes the buffer grow past the hard cap (the policy is what bounds it)', async () => {
    const c = await heavyClient(gwB);
    socketOf(c).pause();
    const stop = startLoad();
    const t0 = Date.now();
    let total = 0;
    const seen: number[] = [];
    while (Date.now() - t0 < 15_000) {
      await sleep(500);
      total = value(await metrics(gwB), 'ep_gw_total_buffered_bytes');
      seen.push(total);
      if (total > 8 * MB) break;
    }
    await stop();
    console.log(`[bp] policy off: buffered ${(total / MB).toFixed(1)} MB after ${Date.now() - t0} ms`);
    expect(total).toBeGreaterThan(4 * MB);
    expect(value(await metrics(gwB), 'ep_gw_slow_disconnects_total')).toBe(0);
    c.ws.terminate();
  });

  it('50 healthy clients keep 4 Hz and a flat send delay while a stalled one exists [G36.isolation]', async () => {
    const healthy = await Promise.all(Array.from({ length: 50 }, () => openWs(gwA)));
    for (const h of healthy) h.send({ type: 'subscribe', id: 'one', metric: 'count', window: '1m', types: ['bp.0'] });
    await Promise.all(healthy.map((h) => h.next((f) => f.type === 'snapshot')));
    const stalled = await heavyClient(gwA);
    socketOf(stalled).pause();
    const stop = startLoad();
    // Until the stalled client is paused: how long its socket takes to fill depends on the kernel's loopback buffers
    // (a fixed 1.5 s was not always enough), then a 2 s window, inside the 3 s grace.
    const t0 = Date.now();
    while (value(await metrics(gwA), 'ep_gw_paused_connections') !== 1) {
      if (Date.now() - t0 > 8_000) throw new Error('the stalled client was never paused');
      await sleep(100);
    }
    const m0 = await metrics(gwA);
    const counts0 = healthy.map((h) => h.frames.filter((f) => f.type === 'update').length);
    await sleep(2000); // inside the grace: the stalled client is paused, not yet closed
    const m1 = await metrics(gwA);
    const counts1 = healthy.map((h) => h.frames.filter((f) => f.type === 'update').length);
    await stop();
    const perClient = counts1.map((n, i) => n - counts0[i]);
    const delayP99 = p99(m0, m1, 'ep_gw_send_delay_seconds');
    console.log(`[bp] isolation: paused after ${Date.now() - t0 - 2000} ms; healthy frames in 2 s min ${Math.min(...perClient)} max ${Math.max(...perClient)}, send delay p99 <= ${delayP99 * 1000} ms, paused ${value(m1, 'ep_gw_paused_connections')}`);
    expect(value(m1, 'ep_gw_paused_connections')).toBe(1);
    expect(Math.min(...perClient)).toBeGreaterThanOrEqual(6); // 4 Hz x 2 s = 8, one late tick at each end
    expect(delayP99).toBeLessThanOrEqual(0.05);
    for (const h of healthy) h.close();
    stalled.ws.terminate();
  });

  it('SSE stalled reader: the same policy (paused, then closed after the grace) [G36.sse]', async () => {
    const subs = Array.from({ length: 10 }, (_, i) => bigSpec(i));
    const m0 = await metrics(gwA);
    const sse = await sseConnect(`${gwA.url}/v1/realtime/sse?ticket=${encodeURIComponent(await ticket())}&subs=${encodeURIComponent(JSON.stringify(subs))}`);
    await sse.next((e) => e.event === 'snapshot' && JSON.parse(e.data).sub === 'big9');
    sse.pause();
    const stop = startLoad();
    const t0 = Date.now();
    let closed = 0;
    while (Date.now() - t0 < 12_000) {
      await sleep(300);
      closed = value(await metrics(gwA), 'ep_gw_slow_disconnects_total', { transport: 'sse' }) - value(m0, 'ep_gw_slow_disconnects_total', { transport: 'sse' });
      if (closed > 0) break;
    }
    await stop();
    const m1 = await metrics(gwA);
    console.log(`[bp] stalled sse: closed after ${Date.now() - t0} ms`);
    expect(closed).toBe(1);
    expect(value(m1, 'ep_gw_slow_disconnects_total', { transport: 'sse', reason: 'grace' }) - value(m0, 'ep_gw_slow_disconnects_total', { transport: 'sse', reason: 'grace' })).toBe(1);
    sse.resume();
    sse.close();
  });

  it('a slow but alive client recovers: one merged update per subscription after resuming, values equal the state', async () => {
    const c = await heavyClient(gwA);
    const m0 = await metrics(gwA);
    const stop = startLoad();
    await sleep(500);
    socketOf(c).pause();
    // Until the gateway has paused it (the kernel buffers fill first), then a little longer, well inside the 3 s grace.
    const t0 = Date.now();
    while (value(await metrics(gwA), 'ep_gw_paused_connections') === 0) {
      if (Date.now() - t0 > 10_000) throw new Error('the gateway never paused the client');
      await sleep(50);
    }
    await sleep(500);
    socketOf(c).resume();
    await sleep(1000);
    await stop();
    await sleep(1000); // the last records and frames
    const m1 = await metrics(gwA);
    expect(value(m1, 'ep_gw_pauses_total') - value(m0, 'ep_gw_pauses_total')).toBeGreaterThanOrEqual(1);
    expect(value(m1, 'ep_gw_slow_disconnects_total') - value(m0, 'ep_gw_slow_disconnects_total')).toBe(0);
    // Per subscription, seq has no gap (pending was flushed as updates, never dropped) and the view equals the state.
    const fresh = await openWs(gwA);
    fresh.send({ type: 'subscribe', ...bigSpec(0) });
    const snap = await fresh.next((f) => f.type === 'snapshot');
    const state = Object.fromEntries(snap.data.map((d: any) => [d.key, d.v]));
    for (let i = 0; i < 10; i++) {
      const frames = c.frames.filter((f) => f.sub === `big${i}`);
      expect(frames.map((f) => f.seq)).toEqual(frames.map((_, j) => j + 1));
      const view: Record<string, number> = {};
      for (const f of frames) for (const d of f.data) view[d.key] = d.v;
      expect(view).toEqual(state);
    }
    c.close();
    fresh.close();
  });
});
