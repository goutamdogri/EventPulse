// In-process WS and SSE through the real HTTP server (step 1): handshake over the wire, frames, limits, session age,
// revocation, shutdown. The cross-process version against Redis, Kafka and query-api is tests/realtime.
import { request } from 'node:http';
import WebSocket from 'ws';
import type { Gateway } from './gateway.js';
import { testGateway, ticketFor } from './testing.js';

interface Client {
  ws: WebSocket;
  frames: any[];
  next(pred?: (f: any) => boolean, ms?: number): Promise<any>;
  closed: Promise<{ code: number; reason: string }>;
  send(v: unknown): void;
}

function connect(port: number, ticket: string | null, headers: Record<string, string> = {}): Promise<Client | { status: number; body: any }> {
  return new Promise((resolve) => {
    const ws = new WebSocket(`ws://127.0.0.1:${port}/v1/realtime/ws${ticket === null ? '' : `?ticket=${encodeURIComponent(ticket)}`}`, { headers });
    const frames: any[] = [];
    const waiters: { pred: (f: any) => boolean; resolve: (f: any) => void }[] = [];
    ws.on('unexpected-response', (_req, res) => {
      let body = '';
      res.on('data', (c) => (body += c));
      res.on('end', () => resolve({ status: res.statusCode!, body: JSON.parse(body || 'null'), ...(res.headers['retry-after'] ? { retryAfter: res.headers['retry-after'] } : {}) }));
    });
    ws.on('message', (d) => {
      const f = JSON.parse(d.toString());
      frames.push(f);
      for (const w of [...waiters]) if (w.pred(f)) {
        waiters.splice(waiters.indexOf(w), 1);
        w.resolve(f);
      }
    });
    const closed = new Promise<{ code: number; reason: string }>((r) => ws.on('close', (code, reason) => r({ code, reason: reason.toString() })));
    ws.on('error', () => undefined);
    ws.on('open', () =>
      resolve({
        ws,
        frames,
        closed,
        send: (v) => ws.send(typeof v === 'string' ? v : JSON.stringify(v)),
        next: (pred = () => true, ms = 2000) =>
          new Promise((res, rej) => {
            const hit = frames.find(pred);
            if (hit) {
              frames.splice(frames.indexOf(hit), 1);
              return res(hit);
            }
            const t = setTimeout(() => rej(new Error('timeout waiting for a frame')), ms);
            waiters.push({ pred, resolve: (f) => (clearTimeout(t), frames.splice(frames.indexOf(f), 1), res(f)) });
          }),
      }),
    );
  });
}

const isClient = (c: Client | { status: number }): c is Client => 'ws' in c;
async function open(port: number, tenant = 'acme', headers: Record<string, string> = {}): Promise<Client> {
  const c = await connect(port, ticketFor(tenant), headers);
  if (!isClient(c)) throw new Error(`refused: ${JSON.stringify(c)}`);
  await c.next((f) => f.type === 'hello');
  return c;
}
const sub = (id: string, o: Record<string, unknown> = {}) => ({ type: 'subscribe', id, metric: 'count', window: '1m', types: ['order.created'], ...o });
const pingPong = async (c: Client, ts: number) => {
  c.send({ type: 'ping', ts });
  return c.next((f) => f.type === 'pong' && f.ts === ts);
};
const metric = async (port: number, re: RegExp) => {
  const text = await (await fetch(`http://127.0.0.1:${port}/metrics`)).text();
  const m = text.split('\n').find((l) => re.test(l));
  return m ? Number(m.split(' ').pop()) : 0;
};

describe('WebSocket (step 1)', () => {
  let gw: Gateway;
  let port: number;
  let lines: string[];
  const start = async (env: Record<string, string> = {}) => {
    ({ gw, lines } = testGateway(env));
    port = await gw.start();
  };
  afterEach(async () => {
    await gw.stop('test');
  });

  it('valid ticket: hello with session, boot, limits; ping -> pong with server_time', async () => {
    await start();
    const c = await connect(port, ticketFor());
    if (!isClient(c)) throw new Error('refused');
    const hello = await c.next((f) => f.type === 'hello');
    expect(hello).toMatchObject({ protocol: 1, boot: gw.boot, instance: 'gw-test', heartbeat_ms: 15000, max_hz: 4, limits: { max_subs: 20, max_types_per_sub: 50, max_frame_bytes: 4096, client_msg_rate: 20 } });
    expect(hello.session).toMatch(/^[A-Za-z0-9_-]{22}$/);
    const pong = await pingPong(c, 42);
    expect(pong.server_time).toBeGreaterThan(0);
    expect(gw.sessions.size).toBe(1);
    expect(await metric(port, /^ep_gw_connections\{transport="ws"\}/)).toBe(1);
    expect(await metric(port, /^ep_gw_handshakes_total\{transport="ws",result="ok"\}/)).toBe(1);
    c.ws.close();
    await c.closed;
    await new Promise((r) => setTimeout(r, 50));
    expect(gw.sessions.size).toBe(0);
  });

  it('refusals are plain HTTP before the upgrade: replayed 401, no ticket 401, bad origin 403, __probe 403', async () => {
    await start();
    const t = ticketFor();
    expect(isClient(await connect(port, t))).toBe(true);
    expect(await connect(port, t)).toMatchObject({ status: 401, body: { reason: 'replayed' } });
    expect(await connect(port, null)).toMatchObject({ status: 401, body: { reason: 'bad_ticket' } });
    expect(await connect(port, ticketFor(), { origin: 'https://evil.example' })).toMatchObject({ status: 403, body: { reason: 'origin' } });
    expect(await connect(port, ticketFor('__probe'))).toMatchObject({ status: 403, body: { reason: 'forbidden' } });
    expect(await metric(port, /^ep_gw_handshakes_total\{transport="ws",result="replayed"\}/)).toBe(1);
  });

  it('the ticket never reaches the log', async () => {
    await start();
    const t = ticketFor();
    await connect(port, t);
    await connect(port, t); // refused: logged as debug
    expect(lines.join('\n')).not.toContain(t.split('.')[2]);
    expect(lines.join('\n')).not.toContain(t.split('.')[1]);
  });

  it('a tenant field in a frame -> error forbidden, counted, connection kept', async () => {
    await start();
    const c = await open(port);
    c.send({ ...sub('s1'), tenant: 'globex' });
    expect(await c.next((f) => f.type === 'error')).toMatchObject({ code: 'forbidden', sub: 's1' });
    c.send({ type: 'ping', tenant_id: 'globex' });
    expect(await c.next((f) => f.type === 'error')).toMatchObject({ code: 'forbidden' });
    await pingPong(c, 1); // still open
    expect(await metric(port, /^ep_gw_forbidden_total\{reason="client_tenant"\}/)).toBe(2);
  });

  it('subscribe: no reply in step 1 (snapshot is step 2); duplicate id bad_request; the 21st -> error limit', async () => {
    await start();
    const c = await open(port);
    for (let i = 1; i <= 20; i++) c.send(sub(`s${i}`));
    await pingPong(c, 1); // frames are processed in order: every subscribe before this was accepted
    expect(c.frames.filter((f) => f.type === 'error')).toEqual([]);
    expect(await metric(port, /^ep_gw_subscriptions\{channel="aggregates"\}/)).toBe(20);
    c.send(sub('s21'));
    expect(await c.next((f) => f.type === 'error')).toMatchObject({ code: 'limit', sub: 's21' });
    c.send(sub('s1'));
    expect(await c.next((f) => f.type === 'error')).toMatchObject({ code: 'bad_request', sub: 's1' });
    c.send({ type: 'unsubscribe', id: 's1' });
    c.send({ type: 'unsubscribe', id: 'nope' });
    expect(await c.next((f) => f.type === 'error')).toMatchObject({ code: 'bad_request', sub: 'nope' });
    expect(await metric(port, /^ep_gw_subscriptions\{channel="aggregates"\}/)).toBe(19);
    c.ws.close();
    await c.closed;
    await new Promise((r) => setTimeout(r, 50));
    expect(await metric(port, /^ep_gw_subscriptions\{channel="aggregates"\}/)).toBe(0);
  });

  it('a frame over GW_MAX_CLIENT_FRAME_BYTES -> close 1009', async () => {
    await start();
    const c = await open(port);
    c.send(JSON.stringify({ type: 'ping', pad: 'x'.repeat(5 * 1024) }));
    expect((await c.closed).code).toBe(1009);
  });

  it('5 invalid frames -> close 4400', async () => {
    await start();
    const c = await open(port);
    for (let i = 0; i < 5; i++) c.send('{nope');
    expect((await c.closed).code).toBe(4400);
    expect(c.frames.filter((f) => f.type === 'error' && f.code === 'bad_request')).toHaveLength(5);
  });

  it('frame flood: error limit, then 3 breaches in 10 s -> close 4008', async () => {
    await start({ GW_CLIENT_MSG_RATE: '1', GW_CLIENT_MSG_BURST: '2' });
    const c = await open(port);
    for (let i = 0; i < 10; i++) c.send({ type: 'ping', ts: i });
    expect((await c.closed).code).toBe(4008);
    expect(c.frames.filter((f) => f.type === 'error' && f.code === 'limit').length).toBeGreaterThanOrEqual(1);
    expect(await metric(port, /^ep_gw_closes_total\{code="4008"\}/)).toBe(1);
  });

  it('per-tenant connection cap: the next one is 429, another tenant still connects', async () => {
    await start({ GW_MAX_CONN_PER_TENANT: '2' });
    await open(port);
    await open(port);
    expect(await connect(port, ticketFor())).toMatchObject({ status: 429, body: { reason: 'tenant_connections' } });
    await open(port, 'globex');
  });

  it('IP connect flood -> 429 rate_ip with Retry-After', async () => {
    await start({ GW_CONNECT_RATE_PER_IP: '1', GW_CONNECT_BURST_PER_IP: '3' });
    for (let i = 0; i < 3; i++) await open(port);
    expect(await connect(port, ticketFor())).toMatchObject({ status: 429, body: { reason: 'rate_ip' }, retryAfter: '1' });
  });

  it('node cap -> 503 node_full', async () => {
    await start({ GW_MAX_CONNECTIONS: '1' });
    await open(port);
    expect(await connect(port, ticketFor('globex'))).toMatchObject({ status: 503, body: { reason: 'node_full' } });
  });

  it('Redis down (closed policy): new connections 503 and readyz 503; open sessions keep working', async () => {
    const t = testGateway();
    gw = t.gw;
    port = await gw.start();
    const c = await open(port);
    t.replay.down = true;
    expect(await connect(port, ticketFor())).toMatchObject({ status: 503, body: { reason: 'redis_down' } });
    expect((await fetch(`http://127.0.0.1:${port}/readyz`)).status).toBe(503);
    await pingPong(c, 7);
    t.replay.down = false;
    expect(isClient(await connect(port, ticketFor()))).toBe(true);
  });

  it('revocation closes the sessions of that key only, with 4010', async () => {
    await start();
    const a = await open(port);
    const b = await connect(port, ticketFor('acme', { kh: 'fedcba9876543210' }));
    if (!isClient(b)) throw new Error('refused');
    expect(gw.revoke({ keyHash: '0123456789abcdef' + '0'.repeat(48), tenant: 'acme' })).toBe(1);
    expect((await a.closed).code).toBe(4010);
    await pingPong(b, 3);
    expect(gw.revoke({ keyHash: 'f'.repeat(64), tenant: 'acme' })).toBe(0);
    expect(await metric(port, /^ep_gw_revocations_total\{result="closed"\}/)).toBe(1);
    expect(await metric(port, /^ep_gw_revocations_total\{result="none"\}/)).toBe(1);
  });

  it('session age: error reauth then close 4012', async () => {
    await start({ GW_MAX_SESSION_AGE_MS: '1000' });
    const c = await open(port);
    const closed = await c.closed;
    expect(closed.code).toBe(4012);
    expect(c.frames.find((f) => f.type === 'error')).toMatchObject({ code: 'reauth' });
  });

  it('a peer that stops answering pings is terminated after 2 heartbeats', async () => {
    await start({ GW_HEARTBEAT_MS: '200' });
    const c = await open(port);
    // Stop the client's automatic pong replies.
    (c.ws as any)._receiver.removeAllListeners('ping');
    (c.ws as any).pong = () => undefined;
    const t0 = Date.now();
    const closed = await c.closed;
    expect(Date.now() - t0).toBeLessThan(2000);
    expect(closed.code).toBe(1006); // terminated, no close frame
  });

  it('shutdown (step 8): goaway, then close 1012 at the announced moment', async () => {
    await start();
    const c = await open(port);
    await gw.stop('SIGTERM');
    expect(await c.next((f) => f.type === 'goaway')).toMatchObject({ type: 'goaway', reconnect_after_ms: 0 });
    expect((await c.closed).code).toBe(1012);
    expect(await gw.metrics.registry.metrics()).toMatch(/^ep_gw_drain_closed_total\{transport="ws"\} 1$/m);
  });

  it('drain (step 8): handshakes refused at once (503 draining), open connections left alone for the grace, then closes spread over GW_DRAIN_MS', async () => {
    await start({ GW_DRAIN_GRACE_MS: '300', GW_DRAIN_MS: '800', GW_SHUTDOWN_TIMEOUT_MS: '3000' });
    const cs = await Promise.all(Array.from({ length: 12 }, () => open(port)));
    const t0 = Date.now();
    const stopped = gw.stop('SIGTERM');
    expect(await connect(port, ticketFor())).toMatchObject({ status: 503, body: { reason: 'draining' } });
    const goaways = await Promise.all(cs.map((c) => c.next((f) => f.type === 'goaway', 2000).then((f) => ({ f, at: Date.now() - t0 }))));
    for (const g of goaways) expect(g.at).toBeGreaterThanOrEqual(280); // not before the grace
    const closes = await Promise.all(cs.map((c, i) => c.closed.then((x) => ({ code: x.code, at: Date.now() - t0, after: goaways[i].f.reconnect_after_ms }))));
    for (const x of closes) {
      expect(x.code).toBe(1012);
      expect(x.after).toBeGreaterThanOrEqual(0);
      expect(x.after).toBeLessThanOrEqual(800);
      expect(x.at).toBeGreaterThanOrEqual(300 + x.after - 30); // closed when announced, not before
    }
    const ats = closes.map((x) => x.at);
    expect(Math.max(...ats) - Math.min(...ats)).toBeGreaterThan(300); // spread, not one wall
    await stopped;
  });

  it('GET on the WS path without upgrade -> 426', async () => {
    await start();
    expect((await fetch(`http://127.0.0.1:${port}/v1/realtime/ws`)).status).toBe(426);
  });
});

describe('SSE (step 1)', () => {
  let gw: Gateway;
  let port: number;
  beforeEach(async () => {
    ({ gw } = testGateway());
    port = await gw.start();
  });
  afterEach(async () => {
    await gw.stop('test');
  });

  /** Reads events until `count` events or the stream ends. */
  function sse(path: string, headers: Record<string, string> = {}, count = 1): Promise<{ status: number; headers: any; events: { event: string; data: any }[]; body?: any }> {
    return new Promise((resolve, reject) => {
      const req = request({ host: '127.0.0.1', port, path, headers }, (res) => {
        if (res.statusCode !== 200) {
          let b = '';
          res.on('data', (c) => (b += c));
          res.on('end', () => resolve({ status: res.statusCode!, headers: res.headers, events: [], body: JSON.parse(b) }));
          return;
        }
        let buf = '';
        const events: { event: string; data: any }[] = [];
        const done = () => {
          req.destroy();
          resolve({ status: 200, headers: res.headers, events });
        };
        res.on('data', (c) => {
          buf += c;
          let i;
          while ((i = buf.indexOf('\n\n')) >= 0) {
            const block = buf.slice(0, i);
            buf = buf.slice(i + 2);
            const ev = /^event: (.+)$/m.exec(block)?.[1];
            const data = /^data: (.+)$/m.exec(block)?.[1];
            if (ev && data) events.push({ event: ev, data: JSON.parse(data) });
            if (events.length >= count) return done();
          }
        });
        res.on('end', done);
      });
      req.on('error', reject);
      req.end();
    });
  }
  const subs = (v: unknown) => encodeURIComponent(JSON.stringify(v));
  const spec = { id: 's1', metric: 'count', window: '1m', types: ['order.created'] };

  it('valid ticket + subs: event-stream headers, hello event, subscriptions registered', async () => {
    const r = await sse(`/v1/realtime/sse?ticket=${encodeURIComponent(ticketFor())}&subs=${subs([spec, { ...spec, id: 's2' }])}`, { origin: 'http://localhost:5173' });
    expect(r.status).toBe(200);
    expect(r.headers['content-type']).toContain('text/event-stream');
    expect(r.headers['cache-control']).toBe('no-cache, no-transform');
    expect(r.headers['x-accel-buffering']).toBe('no');
    expect(r.headers['access-control-allow-origin']).toBe('http://localhost:5173');
    expect(r.events[0]).toMatchObject({ event: 'hello', data: { type: 'hello', boot: gw.boot } });
  });

  it('same checks as WS: replayed 401, bad origin 403', async () => {
    const t = encodeURIComponent(ticketFor());
    expect((await sse(`/v1/realtime/sse?ticket=${t}&subs=${subs([spec])}`)).status).toBe(200);
    expect(await sse(`/v1/realtime/sse?ticket=${t}&subs=${subs([spec])}`)).toMatchObject({ status: 401, body: { reason: 'replayed' } });
    expect(await sse(`/v1/realtime/sse?ticket=${encodeURIComponent(ticketFor())}&subs=${subs([spec])}`, { origin: 'https://evil.example' })).toMatchObject({ status: 403, body: { reason: 'origin' } });
  });

  it('subs are validated like WS frames, before the ticket is spent; a tenant field is 403', async () => {
    const t = encodeURIComponent(ticketFor());
    expect(await sse(`/v1/realtime/sse?ticket=${t}`)).toMatchObject({ status: 400, body: { reason: 'bad_request' } });
    expect(await sse(`/v1/realtime/sse?ticket=${t}&subs=${subs([{ ...spec, metric: 'p99' }])}`)).toMatchObject({ status: 400 });
    expect(await sse(`/v1/realtime/sse?ticket=${t}&subs=${subs([spec, spec])}`)).toMatchObject({ status: 400, body: { message: expect.stringContaining('duplicate') } });
    expect(await sse(`/v1/realtime/sse?ticket=${t}&subs=${subs(Array.from({ length: 21 }, (_, i) => ({ ...spec, id: `s${i}` })))}`)).toMatchObject({ status: 400 });
    expect(await sse(`/v1/realtime/sse?ticket=${t}&subs=${subs([{ ...spec, tenant_id: 'globex' }])}`)).toMatchObject({ status: 403, body: { reason: 'forbidden' } });
    expect((await sse(`/v1/realtime/sse?ticket=${t}&subs=${subs([spec])}`)).status).toBe(200); // still unused
  });

  it('revocation ends the stream with a close event carrying 4010', async () => {
    const p = sse(`/v1/realtime/sse?ticket=${encodeURIComponent(ticketFor())}&subs=${subs([spec])}`, {}, 4); // hello, status, snapshot, close
    await new Promise((r) => setTimeout(r, 100));
    expect(gw.revoke({ keyHash: '0123456789abcdef' + '0'.repeat(48), tenant: 'acme' })).toBe(1);
    const r = await p;
    expect(r.events.map((e) => e.event)).toEqual(['hello', 'status', 'snapshot', 'close']);
    expect(r.events[3]).toEqual({ event: 'close', data: { type: 'close', code: 4010, reason: 'api key revoked' } });
    await new Promise((r) => setTimeout(r, 50));
    expect(gw.sessions.size).toBe(0);
  });
});

describe('data path in-process (step 2)', () => {
  let gw: Gateway;
  let port: number;
  beforeEach(async () => {
    ({ gw } = testGateway({ GW_RETAIN_1M: '3' }));
    port = await gw.start();
  });
  afterEach(async () => {
    await gw.stop('test');
  });

  const M = 60_000;
  const T0 = 1_800_000_000_000 - (1_800_000_000_000 % M);
  const agg = (o: Record<string, unknown>) => ({
    tenant_id: 'acme', type: 'order.created', window: '1m', window_start: T0, window_end: T0 + M, src_partition: 0, cnt: 1, value_cnt: 0, sum_value: 0,
    min_value: null, max_value: null, version: 2, is_final: false, watermark_ms: null, emitted_at: T0, ...o,
  });

  it('subscribe -> snapshot, then updates; another tenant sees nothing of it', async () => {
    gw.store.apply(agg({ cnt: 2, version: 4 }) as any);
    const c = await open(port);
    const other = await open(port, 'globex');
    c.send(sub('s1'));
    other.send(sub('s1'));
    expect(await c.next((f) => f.type === 'snapshot')).toMatchObject({ sub: 's1', seq: 1, data: [{ key: `order.created|${T0}`, v: 2, f: false }] });
    expect(await other.next((f) => f.type === 'snapshot')).toMatchObject({ data: [] });
    gw.store.apply(agg({ src_partition: 1, cnt: 3, version: 6 }) as any);
    expect(await c.next((f) => f.type === 'update')).toMatchObject({ seq: 2, data: [{ v: 5 }] });
    await pingPong(other, 1);
    expect(other.frames.filter((f) => f.type === 'update')).toEqual([]);
    expect(await metric(port, /^ep_gw_frames_out_total\{transport="ws",type="update"\}/)).toBe(1);
  });

  it('WS and SSE deliver identical snapshot and update data for the same subscription', async () => {
    const script = [
      agg({ cnt: 1, version: 2 }),
      agg({ src_partition: 1, cnt: 2, version: 4 }),
      agg({ cnt: 3, version: 6, is_final: true, kind: 'final' }),
      agg({ window_start: T0 + M, window_end: T0 + 2 * M, cnt: 1 }),
      agg({ type: 'order.paid', cnt: 7 }),
      agg({ window_start: T0 + 3 * M, window_end: T0 + 4 * M, cnt: 4 }), // evicts T0
      agg({ cnt: 1, version: 1 }), // stale: nothing
    ];
    gw.store.apply(script[0] as any);
    const spec = { id: 's1', metric: 'count', window: '1m', types: ['order.created', 'order.paid'] };
    const ws = await open(port);
    ws.send({ type: 'subscribe', ...spec });
    const wsSnapshot = await ws.next((f) => f.type === 'snapshot');
    const events: { event: string; data: any }[] = [];
    const req = request({ host: '127.0.0.1', port, path: `/v1/realtime/sse?ticket=${encodeURIComponent(ticketFor())}&subs=${encodeURIComponent(JSON.stringify([spec]))}` }, (res) => {
      let buf = '';
      res.on('data', (ch) => {
        buf += ch;
        let i;
        while ((i = buf.indexOf('\n\n')) >= 0) {
          const block = buf.slice(0, i);
          buf = buf.slice(i + 2);
          const ev = /^event: (.+)$/m.exec(block)?.[1];
          const data = /^data: (.+)$/m.exec(block)?.[1];
          if (ev && data) events.push({ event: ev, data: JSON.parse(data) });
        }
      });
    });
    req.end();
    while (!events.some((e) => e.event === 'snapshot')) await new Promise((r) => setTimeout(r, 10));
    // Step 3: frames are throttled (4/s); one record per period gives one frame each. Both subscriptions are in the
    // same group (same tenant, spec, metric, types, rate), so they get the very same frames.
    for (const r of script.slice(1)) {
      gw.store.apply(r as any);
      await new Promise((r) => setTimeout(r, 300));
    }
    await pingPong(ws, 99);
    await new Promise((r) => setTimeout(r, 100));
    req.destroy();
    const norm = (fs: any[]) => fs.filter((f) => f.type === 'snapshot' || f.type === 'update').map(({ type, seq, data, remove }) => ({ type, seq, data, remove }));
    const viaWs = norm([wsSnapshot, ...ws.frames]);
    const viaSse = norm(events.map((e) => e.data));
    expect(viaSse.length).toBeGreaterThan(4);
    expect(viaSse).toEqual(viaWs); // same snapshot data, same sequence of updates
    expect(viaSse[0].type).toBe('snapshot');
    expect(viaSse.some((f) => f.remove?.includes(`order.created|${T0}`))).toBe(true);
  });

  it('readyz waits for the source warm-up', async () => {
    let warm = false;
    const t = testGateway();
    const g2 = new (gw.constructor as any)(t.gw.cfg, t.gw.log, { replay: t.replay, source: () => ({ get warmedUp() { return warm; }, start: async () => {}, stop: async () => {}, stats: () => ({}) }) });
    const p2 = await g2.start();
    expect((await fetch(`http://127.0.0.1:${p2}/readyz`)).status).toBe(503);
    expect(((await (await fetch(`http://127.0.0.1:${p2}/readyz`)).json()) as any).checks.warmup).toBe(false);
    warm = true;
    expect((await fetch(`http://127.0.0.1:${p2}/readyz`)).status).toBe(200);
    await g2.stop('test');
  });
});

describe('resume and resync in-process (step 5)', () => {
  let gw: Gateway;
  let port: number;
  beforeEach(async () => {
    ({ gw } = testGateway({ GW_RATE_HZ: '0', GW_RESYNC_MIN_INTERVAL_MS: '1000' }));
    port = await gw.start();
  });
  afterEach(async () => {
    await gw.stop('test');
  });

  const M = 60_000;
  const T0 = 1_800_000_000_000 - (1_800_000_000_000 % M);
  const agg = (o: Record<string, unknown>) => ({
    tenant_id: 'acme', type: 'order.created', window: '1m', window_start: T0, window_end: T0 + M, src_partition: 0, cnt: 1, value_cnt: 0, sum_value: 0,
    min_value: null, max_value: null, version: 2, is_final: false, watermark_ms: null, emitted_at: T0, ...o,
  });

  /** A raw SSE request: events with their ids, the response headers, and a way to cut the connection. */
  function sse(path: string, headers: Record<string, string> = {}) {
    const events: { id?: string; event: string; data: any }[] = [];
    let status = 0;
    let resHeaders: Record<string, any> = {};
    const req = request({ host: '127.0.0.1', port, path, headers }, (res) => {
      status = res.statusCode!;
      resHeaders = res.headers;
      let buf = '';
      res.on('data', (ch) => {
        buf += ch;
        let i;
        while ((i = buf.indexOf('\n\n')) >= 0) {
          const block = buf.slice(0, i);
          buf = buf.slice(i + 2);
          const ev = /^event: (.+)$/m.exec(block)?.[1];
          const data = /^data: (.+)$/m.exec(block)?.[1];
          const id = /^id: (.+)$/m.exec(block)?.[1];
          if (ev && data) events.push({ id, event: ev, data: JSON.parse(data) });
        }
      });
    });
    req.on('error', () => undefined);
    req.end();
    const until = async (pred: () => boolean, ms = 2000) => {
      const t0 = Date.now();
      while (!pred()) {
        if (Date.now() - t0 > ms) throw new Error('timeout');
        await new Promise((r) => setTimeout(r, 10));
      }
    };
    return { events, get status() { return status; }, get headers() { return resHeaders; }, until, cut: () => req.destroy() };
  }

  it('WS: drop and reconnect with resume -> resumed, the missed frames, no snapshot, nothing lost or doubled', async () => {
    const c = await open(port);
    c.send(sub('s1'));
    await c.next((f) => f.type === 'snapshot');
    const hello = { session: '', boot: gw.boot };
    gw.store.apply(agg({ cnt: 1 }) as any);
    const first = await c.next((f) => f.type === 'update'); // seq 2, the client applied it
    // The session id is in the first client's hello; it was consumed by open(): read it from the registry instead.
    hello.session = [...(gw as any).sessions.all()][0].id;
    c.ws.terminate();
    await c.closed;
    // Until the server has seen the close too (until then, frames still go to the dead socket and are replayed
    // from the ring on resume, which the unit tests cover).
    while (gw.index.resumes.size === 0) await new Promise((r) => setTimeout(r, 5));
    gw.store.apply(agg({ cnt: 2, version: 4 }) as any);
    gw.store.apply(agg({ cnt: 3, version: 6 }) as any);
    const n = await open(port);
    n.send(sub('s1', { resume: { ...hello, seq: first.seq } }));
    expect(await n.next((f) => f.type === 'resumed')).toEqual({ type: 'resumed', sub: 's1', from: 2 });
    const u = await n.next((f) => f.type === 'update');
    expect(u).toMatchObject({ seq: 3, data: [{ v: 3 }] }); // what changed while away, as one update (pending)
    await pingPong(n, 1);
    expect(n.frames.filter((f) => f.type === 'snapshot')).toEqual([]);
    expect(await metric(port, /^ep_gw_resumes_total\{transport="ws",result="resumed"\}/)).toBe(1);
  });

  it('WS: resume of another tenant session -> snapshot tenant_mismatch', async () => {
    const c = await open(port);
    c.send(sub('s1'));
    await c.next((f) => f.type === 'snapshot');
    const session = [...(gw as any).sessions.all()][0].id;
    c.ws.terminate();
    await c.closed;
    const thief = await open(port, 'globex');
    thief.send(sub('s1', { resume: { session, boot: gw.boot, seq: 1 } }));
    expect(await thief.next((f) => f.type === 'snapshot')).toMatchObject({ seq: 1, resumed: false, reason: 'tenant_mismatch', data: [] });
  });

  it('client resync -> snapshot reason client; a second within the interval -> error resync_limited', async () => {
    const c = await open(port);
    c.send(sub('s1'));
    await c.next((f) => f.type === 'snapshot');
    c.send({ type: 'resync', sub: 's1' });
    expect(await c.next((f) => f.type === 'snapshot')).toMatchObject({ seq: 2, reason: 'client' });
    c.send({ type: 'resync', sub: 's1' });
    expect(await c.next((f) => f.type === 'error')).toMatchObject({ code: 'resync_limited', sub: 's1' });
  });

  it('SSE: event ids carry the seq vector; reconnect with the cookie + Last-Event-ID resumes; without the cookie -> 401', async () => {
    const subs = encodeURIComponent(JSON.stringify([{ id: 'a', metric: 'count', window: '1m', types: ['order.created'] }, { id: 'b', metric: 'sum', window: '1m', types: ['order.created'] }]));
    const path = `/v1/realtime/sse?ticket=${encodeURIComponent(ticketFor())}&subs=${subs}`;
    const one = sse(path);
    await one.until(() => one.events.filter((e) => e.event === 'snapshot').length === 2);
    const cookie = String(one.headers['set-cookie']).split(';')[0];
    expect(String(one.headers['set-cookie'])).toMatch(/^ep_rt=rt1\.[^;]+; Path=\/v1\/realtime; HttpOnly; SameSite=Strict; Max-Age=\d+$/);
    gw.store.apply(agg({ cnt: 4 }) as any);
    await one.until(() => one.events.filter((e) => e.event === 'update').length === 2);
    const last = one.events.at(-1)!;
    const session = one.events[0].data.session;
    expect(last.id).toBe(`${gw.boot}.${session}.2,2`);
    one.cut();
    await new Promise((r) => setTimeout(r, 50));
    gw.store.apply(agg({ cnt: 5, version: 4 }) as any);
    // EventSource: same URL (used ticket) + cookie + Last-Event-ID.
    const two = sse(path, { cookie, 'last-event-id': last.id! });
    await two.until(() => two.events.filter((e) => e.event === 'update').length === 2);
    expect(two.status).toBe(200);
    expect(two.events.map((e) => e.event)).toEqual(['hello', 'status', 'resumed', 'update', 'resumed', 'update']);
    expect(two.events.filter((e) => e.event === 'update').map((e) => [e.data.sub, e.data.seq])).toEqual([['a', 3], ['b', 3]]);
    expect(two.events.at(-1)!.id).toBe(`${gw.boot}.${two.events[0].data.session}.3,3`);
    two.cut();
    // Without the cookie the used ticket is refused.
    const three = sse(path, { 'last-event-id': two.events.at(-1)!.id! });
    await three.until(() => three.status !== 0);
    expect(three.status).toBe(401);
    // A new ticket + last_event_id in the query string also resumes (a new EventSource after a 401).
    const four = sse(`/v1/realtime/sse?ticket=${encodeURIComponent(ticketFor())}&subs=${subs}&last_event_id=${encodeURIComponent(two.events.at(-1)!.id!)}`);
    await four.until(() => four.events.filter((e) => e.event === 'resumed').length === 2);
    expect(four.events.filter((e) => e.event === 'snapshot')).toEqual([]);
    four.cut();
  });

  it('SSE: a cookie of another session cannot resume a Last-Event-ID session it does not own', async () => {
    const subs = encodeURIComponent(JSON.stringify([{ id: 'a', metric: 'count', window: '1m', types: ['order.created'] }]));
    const victim = sse(`/v1/realtime/sse?ticket=${encodeURIComponent(ticketFor())}&subs=${subs}`);
    await victim.until(() => victim.events.some((e) => e.event === 'snapshot'));
    const victimId = victim.events.at(-1)!.id!;
    victim.cut();
    const other = sse(`/v1/realtime/sse?ticket=${encodeURIComponent(ticketFor())}&subs=${subs}`);
    await other.until(() => other.events.some((e) => e.event === 'snapshot'));
    const cookie = String(other.headers['set-cookie']).split(';')[0];
    other.cut();
    const mix = sse(`/v1/realtime/sse?ticket=used&subs=${subs}`, { cookie, 'last-event-id': victimId });
    await mix.until(() => mix.events.some((e) => e.event === 'snapshot'));
    expect(mix.events.map((e) => e.event)).toEqual(['hello', 'status', 'snapshot']); // a plain snapshot: no resume was attempted
    expect(mix.events[2].data.resumed).toBeUndefined();
    mix.cut();
  });
});

describe('status and data age in-process (step 6)', () => {
  let gw: Gateway;
  let port: number;
  const M = 60_000;
  const T0 = 1_800_000_000_000 - (1_800_000_000_000 % M);
  const probe = (emitted_at: number) => ({ tenant_id: '__probe', type: 'freshness_marker', window: '1m', window_start: T0, window_end: T0 + M, src_partition: 0, cnt: 1, value_cnt: 0, sum_value: 0, min_value: null, max_value: null, version: 2, is_final: false, watermark_ms: emitted_at - 1500, emitted_at });
  const freshnessCalls: string[] = [];
  const fakeFetch = (async (url: string, init: RequestInit) => {
    freshnessCalls.push(`${url} ${new Headers(init.headers).get('authorization') === 'Bearer qk' ? 'auth' : 'noauth'}`);
    return new Response(JSON.stringify({ enabled: true, paths: { processor: { p50_s: 0.8, p99_s: 2.1 } } }), { status: 200 });
  }) as unknown as typeof fetch;

  beforeEach(async () => {
    freshnessCalls.length = 0;
    ({ gw } = testGateway({ GW_QUERY_API_URL: 'http://qa.test', GW_QUERY_API_KEY: 'qk' }, [], fakeFetch));
    port = await gw.start();
    await new Promise((r) => setTimeout(r, 20)); // the first freshness poll
  });
  afterEach(async () => {
    await gw.stop('test');
  });

  it('WS: status right after hello; data frames carry ts and cells dts', async () => {
    gw.pipeline.onRecord(probe(Date.now()) as any, true);
    const c = await open(port);
    const st = await c.next((f) => f.type === 'status');
    expect(st).toMatchObject({ pipeline: 'live', watermark_ms: expect.any(Number), gateway: { instance: expect.any(String), draining: false }, freshness: { p50_s: 0.8, p99_s: 2.1 } });
    expect(Math.abs(st.ts - Date.now())).toBeLessThan(1000);
    expect(freshnessCalls).toEqual(['http://qa.test/v1/freshness auth']);
    gw.store.apply({ tenant_id: 'acme', type: 'order.created', window: '1m', window_start: T0, window_end: T0 + M, src_partition: 0, cnt: 3, value_cnt: 0, sum_value: 0, min_value: null, max_value: null, version: 2, is_final: false, watermark_ms: null, emitted_at: T0 + 777 } as any);
    c.send(sub('s1'));
    const snap = await c.next((f) => f.type === 'snapshot');
    expect(snap.ts).toEqual(expect.any(Number));
    expect(snap.data[0].dts).toBe(T0 + 777);
  });

  it('SSE: status is the second event', async () => {
    const res = await fetch(`http://127.0.0.1:${port}/v1/realtime/sse?ticket=${encodeURIComponent(ticketFor())}&subs=${encodeURIComponent(JSON.stringify([{ id: 'a', metric: 'count', window: '1m', types: ['x'] }]))}`);
    const reader = res.body!.getReader();
    let text = '';
    while (!text.includes('event: snapshot')) text += new TextDecoder().decode((await reader.read()).value);
    await reader.cancel();
    expect([...text.matchAll(/^event: (\w+)$/gm)].map((m) => m[1])).toEqual(['hello', 'status', 'snapshot']);
    expect(text).toMatch(/"pipeline":"unknown"/); // no probe seen
  });

  it('GET /v1/realtime/status: no auth, no tenant data', async () => {
    gw.pipeline.onRecord(probe(Date.now()) as any, true);
    const c = await open(port);
    const res = await fetch(`http://127.0.0.1:${port}/v1/realtime/status`);
    const body = await res.json();
    expect(res.status).toBe(200);
    expect(body).toEqual({
      instance: expect.any(String), boot: gw.boot, ready: true, draining: false, pipeline: 'live', watermark_ms: expect.any(Number),
      last_probe_at: expect.any(Number), connections: 1, warmup_done_at: expect.any(String), freshness: { p50_s: 0.8, p99_s: 2.1 },
    });
    c.ws.terminate();
  });

  it('metrics: pipeline status gauge, probe age, data age', async () => {
    gw.pipeline.onRecord(probe(Date.now() - 3000) as any, true);
    gw.status.tick();
    expect(await metric(port, /^ep_gw_pipeline_status\{status="live"\}/)).toBe(1);
    expect(await metric(port, /^ep_gw_pipeline_status\{status="stalled"\}/)).toBe(0);
    expect(await metric(port, /^ep_gw_probe_age_seconds/)).toBeGreaterThanOrEqual(3);
    expect(await metric(port, /^ep_gw_freshness_fetches_total\{result="ok"\}/)).toBe(1);
  });
});
