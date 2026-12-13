// S9-F4 against real Kafka and real sockets (plan step 5.7): sequence numbers, resume after a reconnect, resync after a
// gap. A gateway process of the suite's own on a private topic, reached through a DropProxy (src/drop-proxy.ts) that
// can lose single WebSocket frames or reset every connection. Needs make up.

import { randomBytes } from 'node:crypto';
import { AggregateProducer, DropProxy, ResumingClient, createKey, createTenant, issueTicket, snapshotView, sseConnect, wsConnect } from '../src/index.js';
import type { AggregateInput, SubSpec, TestKey, WsClient } from '../src/index.js';
import { GatewayProcess, createTestTopic, deleteTestTopic } from '../src/gateway-process.js';

const TOPIC = `rt-test-rs-${randomBytes(3).toString('hex')}`;
const PORT = 8129;
const M = 60_000;
const NOW = Date.now();
const T0 = NOW - (NOW % M) - 2 * M;
const TYPES = ['rs.a', 'rs.b', 'rs.c'];
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

let gw: GatewayProcess;
let proxy: DropProxy;
let proxyPort: number;
let producer: AggregateProducer;
let tenant: string;
let key: TestKey;
let otherKey: TestKey;
let version = 2;

async function ticket(k: TestKey = key): Promise<string> {
  for (;;) {
    const t = await issueTicket(k.key);
    if (t.status === 201) return t.ticket!;
    if (t.status !== 429) throw new Error(`ticket ${t.status}`);
    await sleep(500);
  }
}

/** A WS through the proxy (hello not consumed: ResumingClient reads it). */
async function connectWs(k: TestKey = key): Promise<WsClient> {
  const r = await wsConnect(`ws://127.0.0.1:${proxyPort}/v1/realtime/ws?ticket=${encodeURIComponent(await ticket(k))}`);
  if (!r.client) throw new Error(`refused ${r.rejectedStatus} ${JSON.stringify(r.rejectedBody)}`);
  return r.client;
}

const SPECS: SubSpec[] = [
  { id: 'cnt', metric: 'count', window: '1m', types: TYPES },
  { id: 'one', metric: 'count', window: '1m', types: ['rs.a'] },
];

/** One record per (type, window) of the last 5 windows, every value new. */
async function publishRound(): Promise<void> {
  version += 2;
  const recs: AggregateInput[] = [];
  for (let w = 0; w < 5; w++) for (const type of TYPES) recs.push({ tenant_id: tenant, type, window: '1m', window_start: T0 - w * M, window_end: T0 - w * M + M, cnt: version + w, version });
  await producer.publish(recs);
}

function startLoad(everyMs = 100): () => Promise<void> {
  let running = true;
  const done = (async () => {
    while (running) {
      await publishRound();
      await sleep(everyMs);
    }
  })();
  return async () => {
    running = false;
    await done;
  };
}

/** What a new subscriber would get now (directly, not through the proxy). */
async function freshView(spec: SubSpec): Promise<Map<string, number | null>> {
  const r = await wsConnect(`ws://127.0.0.1:${PORT}/v1/realtime/ws?ticket=${encodeURIComponent(await ticket())}`);
  const c = r.client!;
  await c.next((f) => f.type === 'hello');
  c.send({ type: 'subscribe', ...spec });
  const snap = await c.next((f) => f.type === 'snapshot');
  c.ws.terminate();
  return snapshotView(snap);
}

/** Waits until every subscription's view equals a fresh snapshot (the last throttled frames may be in flight). */
async function converged(c: ResumingClient, ms = 5000): Promise<void> {
  const t0 = Date.now();
  for (;;) {
    let ok = true;
    for (const s of c.specs) {
      const want = Object.fromEntries(await freshView(s));
      const got = Object.fromEntries(c.views.get(s.id)!);
      if (JSON.stringify(Object.entries(want).sort()) !== JSON.stringify(Object.entries(got).sort())) ok = false;
      if (!ok && Date.now() - t0 > ms) expect(got, `view of ${s.id}`).toEqual(want);
    }
    if (ok) return;
    await sleep(250);
  }
}

async function metrics(): Promise<string> {
  return (await fetch(`${gw.url}/metrics`)).text();
}
function value(text: string, name: string, labels: Record<string, string> = {}): number {
  let sum = 0;
  for (const line of text.split('\n')) {
    const m = new RegExp(`^${name}(\\{[^}]*\\})? (\\S+)$`).exec(line);
    if (m && Object.entries(labels).every(([k, v]) => (m[1] ?? '').includes(`${k}="${v}"`))) sum += Number(m[2]);
  }
  return sum;
}
/** Until the gateway has noticed the reset and holds the session for resume. */
async function detached(n = 1): Promise<void> {
  const t0 = Date.now();
  while (value(await metrics(), 'ep_gw_detached_sessions') < n) {
    if (Date.now() - t0 > 3000) throw new Error('the session was not detached');
    await sleep(50);
  }
}

beforeAll(async () => {
  await createTestTopic(TOPIC, 3);
  producer = new AggregateProducer(TOPIC);
  await producer.start();
  tenant = await createTenant('rtrs');
  key = await createKey(tenant);
  otherKey = await createKey(await createTenant('rtrs2'));
  gw = new GatewayProcess(PORT, {
    GW_INSTANCE_ID: 'gw-rs', AGGREGATES_TOPIC: TOPIC, GW_REVOCATION: 'off', GW_CONNECT_RATE_PER_IP: '500', GW_CONNECT_BURST_PER_IP: '500',
    GW_CONNECT_RATE_PER_TENANT: '500', GW_CONNECT_BURST_PER_TENANT: '500', GW_RESUME_TTL_MS: '2000',
  });
  await gw.start();
  await gw.waitReady();
  proxy = new DropProxy({ host: '127.0.0.1', port: PORT });
  proxyPort = await proxy.start();
  await publishRound();
  await sleep(500);
});

afterAll(async () => {
  await proxy?.stop();
  await gw?.stop();
  await producer?.stop();
  await deleteTestTopic(TOPIC);
});

describe('resume (real sockets)', () => {
  it('WS: the network drops, reconnect with resume -> resumed, no snapshot, no gap or duplicate, view = state [G37.resume]', async () => {
    const c = new ResumingClient(() => connectWs(), SPECS);
    await c.open();
    const stop = startLoad();
    await sleep(800);
    proxy.kill();
    await detached();
    await sleep(500); // changes while away: pending on the server
    await c.open();
    await sleep(800);
    await stop();
    await converged(c);
    const after = c.log.slice(c.log.findIndex((x) => x.type === 'resumed'));
    expect(after.filter((x) => x.type === 'resumed')).toHaveLength(2);
    expect(c.log.filter((x) => x.type === 'snapshot')).toHaveLength(2); // only the first connection's
    expect(c.log.filter((x) => x.action === 'gap')).toEqual([]);
    expect(c.log.filter((x) => x.action === 'ignore')).toEqual([]);
    expect(value(await metrics(), 'ep_gw_resumes_total', { transport: 'ws', result: 'resumed' })).toBeGreaterThanOrEqual(2);
    c.close();
  });

  it('after GW_RESUME_TTL_MS -> snapshot resumed:false expired', async () => {
    const c = new ResumingClient(() => connectWs(), SPECS.slice(0, 1));
    await c.open();
    proxy.kill();
    await detached();
    await sleep(3200); // TTL 2 s + one sweep
    await c.open();
    expect(c.log.at(-1)).toMatchObject({ type: 'snapshot', reason: 'expired' });
    expect(value(await metrics(), 'ep_gw_resume_evictions_total', { reason: 'ttl' })).toBeGreaterThanOrEqual(1);
    c.close();
  });

  it('another tenant presenting the session -> tenant_mismatch, nothing of the first tenant [G34.resume]', async () => {
    const c = new ResumingClient(() => connectWs(), SPECS.slice(0, 1));
    await c.open();
    proxy.kill();
    await detached();
    const thief = await connectWs(otherKey);
    await thief.next((f) => f.type === 'hello');
    thief.send({ type: 'subscribe', ...SPECS[0], resume: { session: c.session, boot: c.boot, seq: 1 } });
    const snap = await thief.next((f) => f.type === 'snapshot');
    expect(snap).toMatchObject({ resumed: false, reason: 'tenant_mismatch', data: [] });
    expect(thief.frames.some((f) => f.type === 'resumed' || f.type === 'update')).toBe(false);
    thief.ws.terminate();
    await c.open(); // the owner still resumes
    expect(c.log.at(-1)).toMatchObject({ type: 'resumed' });
    c.close();
  });
});

describe('resync (real sockets)', () => {
  it('a lost update -> the client sees the gap, asks resync, gets a snapshot (reason client) and ends equal to the state [G37.gap]', async () => {
    const c = new ResumingClient(() => connectWs(), SPECS.slice(0, 1));
    await c.open();
    let armed = true;
    proxy.drop = (t) => armed && t.startsWith('{"type":"update"') && !(armed = false);
    const stop = startLoad();
    await sleep(1500);
    await stop();
    proxy.drop = () => false;
    await converged(c);
    expect(proxy.dropped).toBeGreaterThanOrEqual(1);
    const gap = c.log.findIndex((x) => x.action === 'gap');
    expect(gap).toBeGreaterThan(0);
    expect(c.log.slice(gap).find((x) => x.type === 'snapshot')).toMatchObject({ reason: 'client', action: 'apply' });
    expect(c.resyncsAsked).toBe(1);
    c.close();
  });

  it('a resync flood -> error resync_limited, at most one snapshot per interval', async () => {
    const c = await connectWs();
    await c.next((f) => f.type === 'hello');
    c.send({ type: 'subscribe', ...SPECS[1] });
    await c.next((f) => f.type === 'snapshot');
    for (let i = 0; i < 10; i++) c.send({ type: 'resync', sub: 'one' });
    await c.next((f) => f.type === 'error' && f.code === 'resync_limited');
    await sleep(300);
    expect(c.frames.filter((f) => f.type === 'snapshot' && f.reason === 'client')).toHaveLength(1);
    expect(c.frames.filter((f) => f.type === 'error' && f.code === 'resync_limited').length).toBeGreaterThanOrEqual(1);
    c.ws.terminate();
  });
});

describe('SSE resume (real sockets)', () => {
  const subs = encodeURIComponent(JSON.stringify(SPECS));
  const sseUrl = (t: string, extra = '') => `${gw.url}/v1/realtime/sse?ticket=${encodeURIComponent(t)}&subs=${subs}${extra}`;

  it('reconnect with the ep_rt cookie + Last-Event-ID -> resumed; without the cookie -> 401; new ticket + last_event_id -> resumed', async () => {
    const url = sseUrl(await ticket());
    const one = await sseConnect(url);
    expect(one.status).toBe(200);
    const setCookie = one.headers.getSetCookie().find((c) => c.startsWith('ep_rt='))!;
    expect(setCookie).toMatch(/; Path=\/v1\/realtime; HttpOnly; SameSite=Strict; Max-Age=\d+$/);
    const cookie = setCookie.split(';')[0];
    const stop = startLoad();
    await one.next((e) => e.event === 'update');
    one.close();
    await detached();
    await sleep(400);
    const last = one.lastEventId!;
    expect(last).toMatch(/^[0-9a-f]{12}\.[A-Za-z0-9_-]{22}\.\d+,\d+$/);
    const two = await sseConnect(url, { cookie, 'last-event-id': last });
    expect(two.status).toBe(200);
    await two.next((e) => e.event === 'update');
    expect(two.events.filter((e) => e.event === 'resumed')).toHaveLength(2);
    expect(two.events.filter((e) => e.event === 'snapshot')).toHaveLength(0);
    // seqs continue where the first connection stopped
    const lastSeqs = last.split('.')[2].split(',').map(Number);
    const firstUpdate = two.events.find((e) => e.event === 'update')!;
    const data = JSON.parse(firstUpdate.data);
    expect(data.seq).toBe(lastSeqs[SPECS.findIndex((s) => s.id === data.sub)] + 1);
    two.close();
    await detached();
    const three = await sseConnect(url, { 'last-event-id': two.lastEventId! });
    expect(three.status).toBe(401);
    three.close();
    const four = await sseConnect(sseUrl(await ticket(), `&last_event_id=${encodeURIComponent(two.lastEventId!)}`));
    await four.next((e) => e.event === 'resumed');
    expect(four.events.filter((e) => e.event === 'snapshot')).toHaveLength(0);
    four.close();
    await stop();
  });
});

describe('property: seeded drops and reconnects under load', () => {
  it('the client always ends equal to the state, never applying on a wrong base [G37.base]', async () => {
    let x = 0x5eed;
    const rnd = () => ((x = (x * 1103515245 + 12345) % 2 ** 31) / 2 ** 31);
    const c = new ResumingClient(() => connectWs(), SPECS);
    await c.open();
    const stop = startLoad(80);
    let kills = 0;
    let drops = 0;
    for (let round = 0; round < 8; round++) {
      await sleep(300 + Math.floor(rnd() * 600));
      if (rnd() < 0.5) {
        kills++;
        proxy.kill();
        await detached();
        await sleep(Math.floor(rnd() * 500));
        await c.open();
      } else {
        drops++;
        let armed = true;
        proxy.drop = (t) => armed && t.startsWith('{"type":"update"') && !(armed = false);
        await sleep(400);
        proxy.drop = () => false;
      }
    }
    await sleep(2500); // past the resync interval, so the last gap's resync is not limited
    await stop();
    await converged(c, 8000);
    console.log(`[resume] property: ${kills} resets, ${drops} lost frames, ${c.resyncsAsked} resyncs, ${c.log.filter((l) => l.type === 'resumed').length} resumed subscriptions`);
    // An `ignore` is only allowed while a resync is outstanding (updates between the gap and its snapshot).
    for (let i = 0; i < c.log.length; i++) {
      const l = c.log[i];
      if (l.action !== 'ignore') continue;
      const before = c.log.slice(0, i).filter((y) => y.sub === l.sub);
      const lastGap = before.map((y) => y.action).lastIndexOf('gap');
      const lastBase = before.findLastIndex((y) => y.type === 'snapshot' || y.type === 'resync');
      expect(lastGap, `ignored frame ${JSON.stringify(l)} without a pending resync`).toBeGreaterThan(lastBase);
    }
    c.close();
  });
});
