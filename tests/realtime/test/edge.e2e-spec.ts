// S9-F6 end to end through the Envoy edge only (plan step 8.6), against make up: events POSTed to :8080 (ingest-api),
// the ticket from :8080 (query-api), and the stream from :8080 (gw-1 or gw-2). What a browser behind the edge does.

import { randomBytes, randomUUID } from 'node:crypto';
import { EDGE_URL, issueTicket, stackSetting, toWs, wsConnect } from '../src/index.js';
import type { WsClient } from '../src/index.js';

const M = 60_000;
const TYPE = `rt.edge.${randomBytes(3).toString('hex')}`;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
let apiKey = '';

async function openWs(): Promise<{ c: WsClient; hello: any }> {
  const t = await issueTicket(apiKey, EDGE_URL);
  if (t.status !== 201) throw new Error(`ticket through the edge: ${t.status}`);
  const r = await wsConnect(`${toWs(EDGE_URL)}/v1/realtime/ws?ticket=${encodeURIComponent(t.ticket!)}`);
  if (!r.client) throw new Error(`refused ${r.rejectedStatus}`);
  return { c: r.client, hello: await r.client.next((f) => f.type === 'hello') };
}

beforeAll(async () => {
  const r = await fetch(`${EDGE_URL}/v1/realtime/ticket`, { method: 'POST' }).catch(() => null);
  if (!r) throw new Error(`the edge does not answer (${EDGE_URL}): make up`);
  // ingest-api in dev authenticates with its static API_KEYS: its first real tenant (pipeline.e2e-spec.ts does the same)
  const pick = stackSetting('ingest-api', 'API_KEYS')
    .split(',')
    .map((p) => ({ key: p.slice(0, p.lastIndexOf(':')).trim(), tenant: p.slice(p.lastIndexOf(':') + 1).trim() }))
    .find((p) => p.tenant && !p.tenant.startsWith('__'));
  if (!pick) throw new Error('no tenant in ingest-api API_KEYS');
  apiKey = pick.key;
});

describe('everything through the edge (:8080)', () => {
  it('events POSTed to the edge arrive as a rising count on a WebSocket opened through the edge', async () => {
    const { c, hello } = await openWs();
    expect(['gw-1', 'gw-2']).toContain(hello.instance);
    c.send({ type: 'subscribe', id: 'cnt', metric: 'count', window: '1m', types: [TYPE] });
    await c.next((f) => f.type === 'snapshot' && f.sub === 'cnt');
    const N = 10;
    for (let i = 0; i < N; i++) {
      const r = await fetch(`${EDGE_URL}/v1/events`, {
        method: 'POST',
        headers: { authorization: `Bearer ${apiKey}`, 'content-type': 'application/json', 'idempotency-key': randomUUID() },
        body: JSON.stringify({ event_id: randomUUID(), type: TYPE, occurred_at: new Date(Date.now() - (i % 2) * M).toISOString(), schema_version: 1, payload: { value: i } }),
      });
      expect(r.status).toBe(202);
    }
    const cells = new Map<string, number>();
    const t0 = Date.now();
    for (;;) {
      for (const f of c.frames) if (f.sub === 'cnt' && (f.type === 'snapshot' || f.type === 'update')) for (const d of f.data) cells.set(d.key, d.v ?? 0);
      if ([...cells.values()].reduce((s, v) => s + v, 0) >= N) break;
      if (Date.now() - t0 > 60_000) throw new Error(`count stuck at ${[...cells.values()].reduce((s, v) => s + v, 0)} of ${N}`);
      await sleep(200);
    }
    expect([...cells.values()].reduce((s, v) => s + v, 0)).toBe(N);
    c.close();
  });

  it('the Stage 9 reads reach query-api through the edge (types, alerts, rules), the rest stays inside', async () => {
    const h = { authorization: `Bearer ${apiKey}` };
    const from = encodeURIComponent(new Date(Date.now() - 3_600_000).toISOString());
    const to = encodeURIComponent(new Date().toISOString());
    for (const path of [`/v1/types?from=${from}&to=${to}`, '/v1/alerts', '/v1/rules', '/v1/usage']) expect((await fetch(`${EDGE_URL}${path}`, { headers: h })).status, path).toBe(200);
    // the dashboard route (GET / and /assets/*) opens nothing else: the services' own endpoints stay inside
    for (const path of ['/metrics', '/healthz', '/readyz', '/debug/stats', '/index.html', '/v1/nope'])
      expect((await fetch(`${EDGE_URL}${path}`)).status, path).toBe(404);
    expect((await fetch(`${EDGE_URL}/`, { method: 'POST' })).status, 'POST /').toBe(404);
  });
});
