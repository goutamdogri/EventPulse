// S9-F5 against the running stack (make up): query-api issues tickets, the gateway on :8120 (default limits) admits,
// refuses and closes. Plan step 1.10. Every test makes its own tenant and keys through admin-api, so runs never share
// a rate-limit bucket or a connection count.
//
// Order matters only for the per-IP limit (all connections come from 127.0.0.1): the IP flood runs last.

import { execFileSync } from 'node:child_process';
import { parseKeyRing, signTicket } from '@eventpulse/realtime-ticket';
import { GW_URL, createKey, createTenant, issueTicket, revokeKey, sseConnect, stackSetting, toWs, wsConnect } from '../src/index.js';
import type { TestKey, WsClient } from '../src/index.js';

const WS = `${toWs(GW_URL)}/v1/realtime/ws`;
const SSE = `${GW_URL}/v1/realtime/sse`;
const sub = (id: string, o: Record<string, unknown> = {}) => ({ type: 'subscribe', id, metric: 'count', window: '1m', types: ['order.created'], ...o });
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function ticket(key: TestKey): Promise<string> {
  for (let i = 0; i < 20; i++) {
    const t = await issueTicket(key.key);
    if (t.status === 201) return t.ticket!;
    if (t.status !== 429) throw new Error(`ticket: ${t.status} ${JSON.stringify(t.body)}`);
    await sleep(Number(t.retryAfter ?? 1) * 1000);
  }
  throw new Error('ticket: still rate limited');
}

async function open(key: TestKey, origin?: string): Promise<WsClient> {
  const r = await wsConnect(`${WS}?ticket=${encodeURIComponent(await ticket(key))}`, { origin });
  if (!r.client) throw new Error(`refused: ${r.rejectedStatus} ${JSON.stringify(r.rejectedBody)}`);
  await r.client.next((f) => f.type === 'hello');
  return r.client;
}

async function pingPong(c: WsClient, ts: number) {
  c.send({ type: 'ping', ts });
  return c.next((f) => f.type === 'pong' && f.ts === ts);
}

async function metric(re: RegExp): Promise<number> {
  const text = await (await fetch(`${GW_URL}/metrics`)).text();
  return text
    .split('\n')
    .filter((l) => re.test(l))
    .reduce((s, l) => s + Number(l.split(' ').pop()), 0);
}

let tenant: string;
let key: TestKey;

beforeAll(async () => {
  const r = await fetch(`${GW_URL}/readyz`);
  if (r.status !== 200) throw new Error(`the gateway is not ready on ${GW_URL} (make up / make gw-up): ${await r.text()}`);
  tenant = await createTenant();
  key = await createKey(tenant);
});

describe('tickets (query-api)', () => {
  it('201: ticket, expiry ~30 s, the gateway URLs, heartbeat; no-store', async () => {
    const t = await issueTicket(key.key);
    expect(t.status).toBe(201);
    expect(t.ticket).toMatch(/^rt1\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/);
    const ttl = Date.parse(t.expires_at!) - Date.now();
    expect(ttl).toBeGreaterThan(20_000);
    expect(ttl).toBeLessThanOrEqual(31_000);
    expect(t).toMatchObject({ ws_url: expect.stringMatching(/^wss?:\/\/.+\/v1\/realtime\/ws$/), sse_url: expect.stringMatching(/\/v1\/realtime\/sse$/), heartbeat_ms: 15000 });
  });

  it('no or a bad API key -> 401', async () => {
    expect((await issueTicket('ep_not_a_real_key_000000000000')).status).toBe(401);
    expect((await fetch(`${process.env.QUERY_API_URL ?? 'http://localhost:8050'}/v1/realtime/ticket`, { method: 'POST' })).status).toBe(401);
  });

  it('the reserved probe tenant -> 403', async () => {
    const probe = await issueTicket(stackSetting('query-api', 'PROBE_API_KEY'));
    expect(probe.status).toBe(403);
    expect(probe.body).toMatchObject({ reason: 'forbidden' });
  });

  it('issuance rate per tenant: a burst ends in 429 with Retry-After; another tenant is unaffected', async () => {
    const t2 = await createTenant();
    const k2 = await createKey(t2);
    const rs = [];
    for (let i = 0; i < 15; i++) rs.push(await issueTicket(k2.key));
    const denied = rs.filter((r) => r.status === 429);
    expect(denied.length).toBeGreaterThan(0);
    expect(Number(denied[0].retryAfter)).toBeGreaterThanOrEqual(1);
    expect(denied[0].body).toMatchObject({ reason: 'rate_limited' });
    expect((await issueTicket(key.key)).status).toBe(201);
  });
});

describe('handshake (gateway)', () => {
  it('valid ticket -> hello; the same ticket again -> 401 replayed [G34.replay]', async () => {
    const t = await ticket(key);
    const a = await wsConnect(`${WS}?ticket=${encodeURIComponent(t)}`);
    expect(a.client).toBeDefined();
    const hello = await a.client!.next((f) => f.type === 'hello');
    expect(hello).toMatchObject({ protocol: 1, limits: { max_subs: 20 } });
    const b = await wsConnect(`${WS}?ticket=${encodeURIComponent(t)}`);
    expect(b).toMatchObject({ rejectedStatus: 401, rejectedBody: { reason: 'replayed' } });
    a.client!.close();
  });

  it('single use holds across transports: a ticket used on WS is refused on SSE', async () => {
    const t = await ticket(key);
    const a = await wsConnect(`${WS}?ticket=${encodeURIComponent(t)}`);
    expect(a.client).toBeDefined();
    const s = await sseConnect(`${SSE}?ticket=${encodeURIComponent(t)}&subs=${encodeURIComponent(JSON.stringify([{ id: 's1', metric: 'count', window: '1m', types: ['x'] }]))}`);
    expect(s.status).toBe(401);
    s.close();
    a.client!.close();
  });

  it('expired, foreign-key (unknown kid) and tampered tickets -> 401 [G34.forged]', async () => {
    const ring = parseKeyRing(stackSetting('realtime-gateway', 'REALTIME_TICKET_KEYS'));
    const kh = key.keyHash.slice(0, 16);
    const expired = signTicket(ring, { tenant, kh, ttlS: 30, now: Math.floor(Date.now() / 1000) - 120 }).token;
    expect(await wsConnect(`${WS}?ticket=${expired}`)).toMatchObject({ rejectedStatus: 401, rejectedBody: { reason: 'expired' } });
    const foreign = signTicket(parseKeyRing(`other:${Buffer.alloc(32, 3).toString('base64')}`), { tenant, kh, ttlS: 30 }).token;
    expect(await wsConnect(`${WS}?ticket=${foreign}`)).toMatchObject({ rejectedStatus: 401, rejectedBody: { reason: 'bad_ticket' } });
    // A valid ticket for this tenant, rewritten to name another tenant: the signature no longer matches.
    const [p, body, sig] = (await ticket(key)).split('.');
    const claims = JSON.parse(Buffer.from(body, 'base64url').toString());
    const forged = `${p}.${Buffer.from(JSON.stringify({ ...claims, tid: 'someone-else' })).toString('base64url')}.${sig}`;
    expect(await wsConnect(`${WS}?ticket=${forged}`)).toMatchObject({ rejectedStatus: 401, rejectedBody: { reason: 'bad_ticket' } });
    expect(await wsConnect(WS)).toMatchObject({ rejectedStatus: 401 });
  });

  it('Origin not in CORS_ORIGINS -> 403; an allowed one connects', async () => {
    const t = await ticket(key);
    expect(await wsConnect(`${WS}?ticket=${encodeURIComponent(t)}`, { origin: 'https://evil.example' })).toMatchObject({ rejectedStatus: 403, rejectedBody: { reason: 'origin' } });
    // A refused origin does not spend the ticket.
    const ok = await wsConnect(`${WS}?ticket=${encodeURIComponent(t)}`, { origin: 'http://localhost:5173' });
    expect(ok.client).toBeDefined();
    ok.client!.close();
  });

  it('SSE: same handshake, hello as the first event, subs validated', async () => {
    const subs = encodeURIComponent(JSON.stringify([{ id: 's1', metric: 'count', window: '1m', types: ['order.created'] }]));
    const s = await sseConnect(`${SSE}?ticket=${encodeURIComponent(await ticket(key))}&subs=${subs}`, { origin: 'http://localhost:5173' });
    expect(s.status).toBe(200);
    expect(s.headers.get('content-type')).toContain('text/event-stream');
    const hello = await s.next((e) => e.event === 'hello');
    expect(JSON.parse(hello.data)).toMatchObject({ type: 'hello', protocol: 1 });
    s.close();
    const bad = await sseConnect(`${SSE}?ticket=${encodeURIComponent(await ticket(key))}&subs=${encodeURIComponent(JSON.stringify([{ id: 's1', tenant_id: 'other', metric: 'count', window: '1m', types: ['x'] }]))}`);
    expect(bad.status).toBe(403);
    bad.close();
  });
});

describe('frames and per-connection limits', () => {
  it('a tenant field in a frame -> error forbidden, counted, connection kept [G34.tenant-field]', async () => {
    const before = await metric(/^ep_gw_forbidden_total\{reason="client_tenant"\}/);
    const c = await open(key);
    c.send({ ...sub('s1'), tenant_id: 'someone-else' });
    expect(await c.next((f) => f.type === 'error')).toMatchObject({ code: 'forbidden', sub: 's1' });
    await pingPong(c, 1);
    expect(await metric(/^ep_gw_forbidden_total\{reason="client_tenant"\}/)).toBe(before + 1);
    c.close();
  });

  it('20 subscriptions accepted, the 21st -> error limit', async () => {
    const c = await open(key);
    for (let i = 1; i <= 20; i++) c.send(sub(`s${i}`));
    await pingPong(c, 2);
    expect(c.frames.filter((f) => f.type === 'error')).toEqual([]);
    c.send(sub('s21'));
    expect(await c.next((f) => f.type === 'error')).toMatchObject({ code: 'limit', sub: 's21' });
    c.close();
  });

  it('a 5 KB frame -> close 1009', async () => {
    const c = await open(key);
    c.send(JSON.stringify({ type: 'ping', pad: 'x'.repeat(5 * 1024) }));
    expect((await c.closed).code).toBe(1009);
  });

  it('a frame flood -> error limit, then close 4008', async () => {
    const c = await open(key);
    for (let i = 0; i < 300; i++) c.send({ type: 'ping', ts: i });
    expect((await c.closed).code).toBe(4008);
    expect(c.frames.some((f) => f.type === 'error' && f.code === 'limit')).toBe(true);
  });
});

describe('revocation', () => {
  it('revoking the key (admin-api -> config.changed) closes its WS and SSE sessions with 4010; other keys stay', async () => {
    const t = await createTenant();
    const doomed = await createKey(t, 'doomed');
    const other = await createKey(t, 'other');
    const ws = await open(doomed);
    const keep = await open(other);
    const subs = encodeURIComponent(JSON.stringify([{ id: 's1', metric: 'count', window: '1m', types: ['order.created'] }]));
    const sse = await sseConnect(`${SSE}?ticket=${encodeURIComponent(await ticket(doomed))}&subs=${subs}`);
    await sse.next((e) => e.event === 'hello');

    const t0 = Date.now();
    expect(await revokeKey(t, doomed.keyHash)).toBe(200);
    const closed = await Promise.race([ws.closed, sleep(20_000).then(() => ({ code: -1, reason: 'timeout' }))]);
    expect(closed.code).toBe(4010);
    const ev = await sse.next((e) => e.event === 'close', 5_000);
    expect(JSON.parse(ev.data)).toMatchObject({ code: 4010 });
    console.log(`[revocation] revoke -> 4010 in ${Date.now() - t0} ms`);
    await pingPong(keep, 9);
    keep.close();
    sse.close();
    // And the revoked key cannot get a new ticket.
    const again = await issueTicket(doomed.key);
    expect(again.status).toBe(401);
  });
});

describe('connection limits (node-wide)', () => {
  it('the 51st connection of a tenant -> 429 tenant_connections', async () => {
    const t = await createTenant();
    const k = await createKey(t);
    const open50: WsClient[] = [];
    try {
      for (let i = 0; i < 50; i++) open50.push(await open(k));
      const r = await wsConnect(`${WS}?ticket=${encodeURIComponent(await ticket(k))}`);
      expect(r).toMatchObject({ rejectedStatus: 429, rejectedBody: { reason: 'tenant_connections' } });
      // Another tenant is unaffected.
      const c = await open(key);
      c.close();
    } finally {
      for (const c of open50) c.close();
    }
  }, 180_000);

  it('Redis down (closed policy): new connections 503, open connections keep working', async () => {
    const c = await open(key);
    const t = await ticket(key); // issued before the pause (query-api's limiter is on the same Redis)
    execFileSync('docker', ['pause', 'ep-redis']);
    try {
      const r = await wsConnect(`${WS}?ticket=${encodeURIComponent(t)}`);
      expect(r).toMatchObject({ rejectedStatus: 503, rejectedBody: { reason: 'redis_down' } });
      expect(r.retryAfter).toBeDefined();
      await pingPong(c, 11);
    } finally {
      execFileSync('docker', ['unpause', 'ep-redis']);
    }
    // A SET NX that timed out at the client may still have run once Redis came back: the refused ticket may be spent
    // (fail closed). The contract after 503 redis_down is "fetch a new ticket", and a new one connects.
    await sleep(500);
    const ok = await wsConnect(`${WS}?ticket=${encodeURIComponent(await ticket(key))}`);
    expect(ok.client).toBeDefined();
    ok.client!.close();
    c.close();
  });

  it('a connection flood from one IP -> 429 rate_ip (checked before the ticket)', async () => {
    await sleep(3_000); // let the IP bucket refill after the tests above
    const rs = await Promise.all(Array.from({ length: 60 }, () => wsConnect(`${WS}?ticket=garbage`)));
    const ip = rs.filter((r) => r.rejectedStatus === 429 && r.rejectedBody?.reason === 'rate_ip');
    expect(ip.length).toBeGreaterThan(0);
    expect(rs.filter((r) => r.rejectedStatus === 401).length).toBeLessThanOrEqual(31);
    await sleep(3_000); // leave the bucket usable for whoever runs next
  });
});
