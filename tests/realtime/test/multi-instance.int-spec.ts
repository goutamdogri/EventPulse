// S9-F6 against make up (plan step 8.6): gw-1 (:8120) and gw-2 (:8121) behind the Envoy edge (:8080), and gateways of
// the suite's own on :8122 / :8124 (the edge lists those ports too; absent, they fail their health check and get no
// traffic). Every instance reads all of aggregates.out (ADR 0036), so the suite publishes to the real topic.
//
//   - 200 WebSocket clients through the edge: least-request puts at least 30% on each of gw-1 and gw-2
//   - gw-1 and gw-2 hold the same data
//   - drain: new handshakes never fail (the edge retries a draining refusal elsewhere), open connections get goaway
//     after the grace, closes 1012 spread over the drain window, clients resume through the edge on another instance
//     with a correct snapshot, the drained instance exits 0
//   - a (re)started instance gets traffic only once ready (warm-up done)
//   - SSE through the edge: first event at once (nothing buffers it), the session cookie reconnects on any instance
//   - an edge idle timeout below the heartbeat cuts a quiet stream; traffic keeps it open
//
// Edge-side facts (health flags) come from Envoy's admin /clusters, exposed on :9902 in compose (testRoutes).

import { randomBytes } from 'node:crypto';
import { AggregateProducer, EDGE_URL, GW2_URL, GW_URL, ResumingClient, createKey, createTenant, issueTicket, snapshotView, sseConnect, toWs, wsConnect } from '../src/index.js';
import type { AggregateInput, SubSpec, TestKey, WsClient } from '../src/index.js';
import { GatewayProcess } from '../src/gateway-process.js';

const EDGE_ADMIN = process.env.EDGE_ADMIN_URL ?? 'http://localhost:9902';
const M = 60_000;
const NOW = Date.now();
const T0 = NOW - (NOW % M) - 2 * M;
const TYPE = `mi.${randomBytes(3).toString('hex')}`;
const SPEC: SubSpec = { id: 'c', metric: 'count', window: '1m', types: [TYPE] };
const TENANTS = 20;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Generous connect limits for the suite's own gateways (every edge client comes from one IP, the Docker bridge). */
const OPEN_LIMITS = { GW_CONNECT_RATE_PER_IP: '1000', GW_CONNECT_BURST_PER_IP: '1000', GW_CONNECT_RATE_PER_TENANT: '100', GW_CONNECT_BURST_PER_TENANT: '100' };

let keys: TestKey[] = [];
let tenants: string[] = [];
let producer: AggregateProducer;
let next = 0;

/** A ticket for the next tenant (round robin over TENANTS: query-api issues 2/s, burst 10, per tenant). */
async function ticket(i = next++ % TENANTS, base = EDGE_URL): Promise<string> {
  for (;;) {
    const t = await issueTicket(keys[i].key, base);
    if (t.status === 201) return t.ticket!;
    if (t.status !== 429) throw new Error(`ticket ${t.status}`);
    await sleep(Number(t.retryAfter ?? 1) * 500);
  }
}

/** A WebSocket (hello read) at baseHttp; 429 (connect rate) is waited out with a new ticket. */
async function openWs(baseHttp: string, i = next++ % TENANTS): Promise<{ c: WsClient; hello: any }> {
  for (;;) {
    const r = await wsConnect(`${toWs(baseHttp)}/v1/realtime/ws?ticket=${encodeURIComponent(await ticket(i))}`);
    if (r.client) return { c: r.client, hello: await r.client.next((f) => f.type === 'hello') };
    if (r.rejectedStatus !== 429) throw new Error(`refused ${r.rejectedStatus} ${JSON.stringify(r.rejectedBody)}`);
    await sleep(Number(r.retryAfter ?? 1) * 1000);
  }
}

/** The edge's view of a realtime_gateway host (by port): healthy, or the flags it has. */
async function edgeHealth(port: number, cluster = 'realtime_gateway'): Promise<string> {
  const text = await (await fetch(`${EDGE_ADMIN}/clusters`)).text();
  const line = text.split('\n').find((l) => l.startsWith(`${cluster}::`) && l.includes(`:${port}::health_flags::`));
  return line?.split('::health_flags::')[1] ?? 'absent';
}

async function waitEdge(port: number, want: (flags: string) => boolean, timeoutMs = 20_000): Promise<number> {
  const t0 = Date.now();
  while (Date.now() - t0 < timeoutMs) {
    if (want(await edgeHealth(port))) return Date.now() - t0;
    await sleep(100);
  }
  throw new Error(`edge: :${port} not in the wanted state after ${timeoutMs} ms (${await edgeHealth(port)})`);
}

async function counter(base: string, name: string, labels: string): Promise<number> {
  const text = await (await fetch(`${base}/metrics`)).text();
  const m = new RegExp(`^${name}\\{${labels}\\} (\\d+(?:\\.\\d+)?)$`, 'm').exec(text);
  return m ? Number(m[1]) : 0;
}

/** One record per tenant for the last 3 windows. */
async function publish(version: number): Promise<void> {
  const recs: AggregateInput[] = [];
  for (const tenant of tenants) for (let w = 0; w < 3; w++) recs.push({ tenant_id: tenant, type: TYPE, window: '1m', window_start: T0 - w * M, window_end: T0 - w * M + M, cnt: version * 10 + w, version });
  await producer.publish(recs);
}

/** What a fresh subscriber of tenant i gets from the gateway at base (directly). */
async function freshView(base: string, i: number): Promise<Map<string, number | null>> {
  const { c } = await openWs(base, i);
  c.send({ type: 'subscribe', ...SPEC });
  const snap = await c.next((f) => f.type === 'snapshot' && f.sub === SPEC.id);
  c.close();
  return snapshotView(snap);
}

beforeAll(async () => {
  for (const [name, url] of [['gw-1', `${GW_URL}/readyz`], ['gw-2', `${GW2_URL}/readyz`], ['edge', `${EDGE_ADMIN}/ready`]]) {
    const r = await fetch(url).catch(() => null);
    if (!r || r.status !== 200) throw new Error(`${name} not ready (${url}): make up (GW_INSTANCES=2, the edge)`);
  }
  expect(await edgeHealth(8120)).toBe('healthy');
  expect(await edgeHealth(8121)).toBe('healthy');
  for (let i = 0; i < TENANTS; i++) {
    const t = await createTenant('rtmi');
    tenants.push(t);
    keys.push(await createKey(t));
  }
  producer = new AggregateProducer();
  await producer.start();
  await publish(1);
}, 120_000);

afterAll(async () => {
  await producer?.stop();
});

describe('two instances behind the edge (step 8)', () => {
  it('200 WebSocket clients through the edge: at least 30% on each of gw-1 and gw-2', async () => {
    const open: WsClient[] = [];
    const by = new Map<string, number>();
    // 10 at a time: each instance's per-IP connect limit (10/s, burst 30) is waited out on 429
    for (let i = 0; i < 200; i += 10) {
      const batch = await Promise.all(Array.from({ length: 10 }, () => openWs(EDGE_URL)));
      for (const { c, hello } of batch) {
        open.push(c);
        by.set(hello.instance, (by.get(hello.instance) ?? 0) + 1);
      }
    }
    for (const c of open) c.close();
    expect([...by.keys()].sort()).toEqual(['gw-1', 'gw-2']);
    expect(by.get('gw-1')!).toBeGreaterThanOrEqual(60);
    expect(by.get('gw-2')!).toBeGreaterThanOrEqual(60);
  });

  it('gw-1 and gw-2 hold the same data (each reads all of aggregates.out)', async () => {
    await publish(2);
    const want = new Map([0, 1, 2].map((w) => [String(T0 - w * M), 20 + w]));
    for (const i of [0, 7, 19]) {
      let a = new Map<string, number | null>();
      let b = new Map<string, number | null>();
      for (let t = 0; t < 50; t++) {
        a = await freshView(GW_URL, i);
        b = await freshView(GW2_URL, i);
        if ([...a.values()].every((v) => v !== null && v >= 20) && [...b.values()].every((v) => v !== null && v >= 20) && a.size === 3 && b.size === 3) break;
        await sleep(200);
      }
      expect(a).toEqual(b);
      expect([...a.values()].sort()).toEqual([...want.values()].sort());
    }
  });
});

describe('drain through the edge (step 8.3)', () => {
  const GRACE = 5_000;
  const WINDOW = 6_000;
  let gw3: GatewayProcess;

  beforeAll(async () => {
    gw3 = new GatewayProcess(8122, { GW_INSTANCE_ID: 'gw-3', GW_DRAIN_GRACE_MS: String(GRACE), GW_DRAIN_MS: String(WINDOW), GW_SHUTDOWN_TIMEOUT_MS: '15000', ...OPEN_LIMITS });
    await gw3.start();
    await gw3.waitReady();
    await waitEdge(8122, (f) => f === 'healthy');
  }, 90_000);

  afterAll(async () => {
    await gw3?.stop(20_000);
  });

  it('goaway after the grace, closes 1012 spread over the window, clients resume elsewhere through the edge, exit 0', async () => {
    // 40 clients on gw-3 itself (directly: the drain is the gateway's), each reconnecting through the edge
    const clients: ResumingClient[] = [];
    for (let i = 0; i < 40; i++) {
      const n = i % TENANTS;
      let first = true;
      const rc = new ResumingClient(async () => {
        const base = first ? 'http://127.0.0.1:8122' : EDGE_URL;
        first = false;
        const r = await wsConnect(`${toWs(base)}/v1/realtime/ws?ticket=${encodeURIComponent(await ticket(n))}`);
        if (!r.client) throw new Error(`refused ${r.rejectedStatus} ${JSON.stringify(r.rejectedBody)}`);
        return r.client;
      }, [SPEC]);
      await rc.open();
      expect(rc.client.frames.find((f) => f.type === 'hello').instance).toBe('gw-3');
      clients.push(rc);
    }
    const before = (await counter(GW_URL, 'ep_gw_reconnects_total', 'transport="ws"')) + (await counter(GW2_URL, 'ep_gw_reconnects_total', 'transport="ws"'));

    const t0 = Date.now();
    const stopped = gw3.stop(25_000).then((code) => ({ code, at: Date.now() - t0 }));

    // new handshakes through the edge during the whole drain: none fails, none lands on gw-3
    const probes: Promise<{ instance: string; at: number }>[] = [];
    const probing = (async () => {
      while (Date.now() - t0 < GRACE + WINDOW) {
        probes.push(openWs(EDGE_URL).then(({ c, hello }) => (c.close(), { instance: hello.instance, at: Date.now() - t0 })));
        await sleep(500);
      }
    })();

    const results = await Promise.all(
      clients.map(async (rc) => {
        const c = rc.client;
        const goaway = await c.next((f) => f.type === 'goaway', GRACE + WINDOW + 5_000);
        const goawayAt = Date.now() - t0;
        const edgeAtGoaway = await edgeHealth(8122);
        const closed = await c.closed;
        const closedAt = Date.now() - t0;
        await rc.open(); // through the edge, with resume
        const hello = rc.client.frames.find((f) => f.type === 'hello');
        return { goaway, goawayAt, edgeAtGoaway, closed, closedAt, instance: hello.instance, view: rc.views.get(SPEC.id)!, n: clients.indexOf(rc) % TENANTS };
      }),
    );
    await probing;
    const probed = await Promise.all(probes);
    const exit = await stopped;

    for (const r of results) {
      expect(r.goawayAt).toBeGreaterThanOrEqual(GRACE - 100); // open connections untouched during the grace
      expect(r.edgeAtGoaway).not.toBe('healthy'); // the edge stopped routing here before anyone reconnects
      expect(r.goaway.reconnect_after_ms).toBeGreaterThanOrEqual(0);
      expect(r.goaway.reconnect_after_ms).toBeLessThanOrEqual(WINDOW);
      expect(r.closed.code).toBe(1012);
      expect(r.closedAt).toBeGreaterThanOrEqual(r.goawayAt + r.goaway.reconnect_after_ms - 150); // when announced
      expect(r.instance).not.toBe('gw-3');
    }
    const ats = results.map((r) => r.closedAt);
    expect(Math.max(...ats) - Math.min(...ats)).toBeGreaterThanOrEqual(0.8 * WINDOW);
    // resumed on another boot: a snapshot, and the view equals what a fresh subscriber of that tenant gets
    for (const r of results.slice(0, 5)) expect(r.view).toEqual(await freshView(GW_URL, r.n));
    expect(probed.length).toBeGreaterThan(15);
    for (const p of probed) expect(p.instance).not.toBe('gw-3');
    expect(exit.code).toBe(0);
    expect(exit.at).toBeLessThan(GRACE + WINDOW + 3_000);
    const after = (await counter(GW_URL, 'ep_gw_reconnects_total', 'transport="ws"')) + (await counter(GW2_URL, 'ep_gw_reconnects_total', 'transport="ws"'));
    expect(after - before).toBeGreaterThanOrEqual(40);
    for (const rc of clients) rc.close();
  });
});

describe('a (re)started instance and edge timeouts (gw-4, :8124)', () => {
  let gw4: GatewayProcess;

  afterAll(async () => {
    await gw4?.stop();
  });

  it('gets traffic only after its warm-up (the edge health-checks /readyz)', async () => {
    // heartbeats every 60 s: the idle-timeout test below uses the same instance
    gw4 = new GatewayProcess(8124, { GW_INSTANCE_ID: 'gw-4', GW_HEARTBEAT_MS: '60000', ...OPEN_LIMITS });
    const t0 = Date.now();
    let readyAt = Infinity;
    let healthyAt = Infinity;
    const landed: { at: number; instance: string }[] = [];
    let watching = true;
    const watch = (async () => {
      while (watching) {
        const [ready, flags] = await Promise.all([fetch(`${gw4.url}/readyz`).then((r) => r.status === 200, () => false), edgeHealth(8124)]);
        if (ready && readyAt === Infinity) readyAt = Date.now() - t0;
        if (flags === 'healthy' && healthyAt === Infinity) healthyAt = Date.now() - t0;
        await sleep(50);
      }
    })();
    const load = (async () => {
      while (watching) {
        const { c, hello } = await openWs(EDGE_URL);
        landed.push({ at: Date.now() - t0, instance: hello.instance });
        // stays open: least-request then prefers the newcomer once it is healthy
        if (hello.instance !== 'gw-4') setTimeout(() => c.close(), 20_000).unref();
        else c.close();
        await sleep(200);
      }
    })();
    await gw4.start();
    await gw4.waitReady();
    for (let i = 0; i < 300 && !landed.some((l) => l.instance === 'gw-4'); i++) await sleep(100);
    watching = false;
    await Promise.all([watch, load]);

    expect(healthyAt).toBeGreaterThanOrEqual(readyAt);
    const onGw4 = landed.filter((l) => l.instance === 'gw-4');
    expect(onGw4.length).toBeGreaterThan(0);
    expect(Math.min(...onGw4.map((l) => l.at))).toBeGreaterThanOrEqual(readyAt);
  });

  it('an edge idle timeout below the heartbeat cuts a quiet stream; traffic keeps one open', async () => {
    // /_edge-test/realtime-idle/ -> gw-4 only, idle_timeout 2 s; gw-4 heartbeats every 60 s
    const quiet = await wsConnect(`${toWs(EDGE_URL)}/_edge-test/realtime-idle/ws?ticket=${encodeURIComponent(await ticket())}`);
    expect(quiet.client).toBeDefined();
    const t0 = Date.now();
    const busy = await wsConnect(`${toWs(EDGE_URL)}/_edge-test/realtime-idle/ws?ticket=${encodeURIComponent(await ticket())}`);
    const pinger = setInterval(() => busy.client!.send({ type: 'ping', ts: Date.now() }), 500);
    const cut = await quiet.client!.closed;
    const after = Date.now() - t0;
    expect(cut.code).toBe(1006); // the edge reset it: no close frame from the gateway
    expect(after).toBeGreaterThanOrEqual(1_800);
    expect(after).toBeLessThan(4_000);
    await sleep(3_000); // 5 s in all, well past the 2 s idle timeout
    clearInterval(pinger);
    expect(busy.client!.ws.readyState).toBe(busy.client!.ws.OPEN);
    busy.client!.close();
  });
});

describe('default edge timeouts keep a quiet stream (step 8.2)', () => {
  it('a WebSocket with no subscriptions survives 35 s through the edge: past the edge-wide 30 s stream idle timeout', async () => {
    // the realtime route's idle_timeout (120 s) replaces the listener's stream_idle_timeout (30 s), and the gateway's
    // protocol pings (every 15 s) count as traffic
    const { c } = await openWs(EDGE_URL);
    let closedAt = 0;
    void c.closed.then(() => (closedAt = Date.now()));
    await sleep(35_000);
    expect(closedAt).toBe(0);
    c.send({ type: 'ping', ts: Date.now() });
    expect(await c.next((f) => f.type === 'pong', 2_000)).toMatchObject({ type: 'pong' });
    c.close();
  }, 60_000);
});

describe('SSE through the edge (step 8.6)', () => {
  const subs = encodeURIComponent(JSON.stringify([SPEC]));

  it('first event within 200 ms (the edge does not buffer the stream), then the cookie reconnects on any instance', async () => {
    const t = await ticket(3);
    const t0 = performance.now();
    const a = await sseConnect(`${EDGE_URL}/v1/realtime/sse?ticket=${encodeURIComponent(t)}&subs=${subs}`);
    expect(a.status).toBe(200);
    const hello = JSON.parse((await a.next((e) => e.event === 'hello', 2_000)).data);
    expect(performance.now() - t0).toBeLessThan(200);
    await a.next((e) => e.event === 'snapshot');
    const cookie = /^(ep_rt=[^;]+)/.exec(a.headers.get('set-cookie') ?? '')?.[1] ?? '';
    expect(cookie).not.toBe('');
    const lastId = a.lastEventId!;
    a.close();
    // the cookie is signed with the shared key ring: the OTHER instance accepts it directly, and the edge too
    const other = hello.instance === 'gw-1' ? GW2_URL : GW_URL;
    const before = await counter(other, 'ep_gw_reconnects_total', 'transport="sse"');
    for (const base of [other, EDGE_URL]) {
      const b = await sseConnect(`${base}/v1/realtime/sse?subs=${subs}`, { cookie, 'last-event-id': lastId });
      expect(b.status).toBe(200);
      await b.next((e) => e.event === 'hello');
      await b.next((e) => e.event === 'snapshot' || e.event === 'resumed');
      b.close();
    }
    expect(await counter(other, 'ep_gw_reconnects_total', 'transport="sse"')).toBeGreaterThan(before);
  });
});
