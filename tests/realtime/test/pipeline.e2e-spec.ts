// S9-F1 end to end (plan step 2.8), against make up: events through ingest-api -> events.raw -> processor ->
// aggregates.out -> the gateway on :8120 -> a WebSocket client. Then the PRD "Consistency" test: once quiet, the
// gateway's cells equal GET /v1/aggregates?source=processor (ClickHouse, Path B) for the same windows.

import { randomBytes, randomUUID } from 'node:crypto';
import { GW_URL, QUERY_API_URL, issueTicket, stackSetting, toWs, wsConnect } from '../src/index.js';
import type { TestKey, WsClient } from '../src/index.js';

const INGEST_URL = process.env.INGEST_URL ?? 'http://localhost:8000';
const M = 60_000;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

let tenant: string;
let key: TestKey;
const TYPE = `rt.e2e.${randomBytes(3).toString('hex')}`;

async function openWs(): Promise<WsClient> {
  const t = await issueTicket(key.key);
  if (t.status !== 201) throw new Error(`ticket ${t.status}`);
  const r = await wsConnect(`${toWs(GW_URL)}/v1/realtime/ws?ticket=${encodeURIComponent(t.ticket!)}`);
  if (!r.client) throw new Error(`refused ${r.rejectedStatus}`);
  await r.client.next((f) => f.type === 'hello');
  return r.client;
}

async function post(value: number, occurredAt: Date): Promise<void> {
  const r = await fetch(`${INGEST_URL}/v1/events`, {
    method: 'POST',
    headers: { authorization: `Bearer ${key.key}`, 'content-type': 'application/json' },
    body: JSON.stringify({ event_id: randomUUID(), type: TYPE, occurred_at: occurredAt.toISOString(), schema_version: 1, payload: { value } }),
  });
  if (r.status !== 202) throw new Error(`ingest ${r.status} ${await r.text()}`);
}

/** cell key -> latest value, applying snapshot, updates and removes in order. */
function cellsOf(c: WsClient, sub: string): Map<string, { ws: number; v: number | null; f: boolean }> {
  const cells = new Map<string, { ws: number; v: number | null; f: boolean }>();
  for (const f of c.frames) {
    if (f.sub !== sub || (f.type !== 'snapshot' && f.type !== 'update')) continue;
    for (const k of f.remove ?? []) cells.delete(k);
    for (const d of f.data) cells.set(d.key, { ws: d.ws, v: d.v, f: d.f });
  }
  return cells;
}

const total = (cells: Map<string, { v: number | null }>) => [...cells.values()].reduce((s, c) => s + (c.v ?? 0), 0);

beforeAll(async () => {
  for (const [name, url] of [['gateway', `${GW_URL}/readyz`], ['ingest-api', `${INGEST_URL}/healthz`], ['query-api', `${QUERY_API_URL}/healthz`]]) {
    const r = await fetch(url).catch(() => null);
    if (!r || r.status !== 200) throw new Error(`${name} not ready (${url}): make up`);
  }
  // ingest-api in dev authenticates with its static API_KEYS (AUTH_SOURCE=env): use its first real tenant (seeded
  // into Postgres too, so query-api accepts the same key). The event type is unique per run.
  const pairs = stackSetting('ingest-api', 'API_KEYS').split(',').map((p) => {
    const i = p.lastIndexOf(':');
    return { key: p.slice(0, i).trim(), tenant: p.slice(i + 1).trim() };
  });
  const pick = pairs.find((p) => p.tenant && !p.tenant.startsWith('__'));
  if (!pick) throw new Error('no tenant in ingest-api API_KEYS');
  tenant = pick.tenant;
  key = { key: pick.key, keyHash: '' };
});

describe('pipeline -> gateway (make up)', () => {
  it('ingested events show up as a rising count over WS, and the gateway agrees with the Query API [G37.query-api]', async () => {
    const c = await openWs();
    c.send({ type: 'subscribe', id: 'cnt', metric: 'count', window: '1m', types: [TYPE] });
    c.send({ type: 'subscribe', id: 'sum', metric: 'sum', window: '1m', types: [TYPE] });
    expect(await c.next((f) => f.type === 'snapshot' && f.sub === 'cnt')).toMatchObject({ data: [] });

    // 30 events spread over the current and the previous minute (two windows), values 1..30.
    const now = Date.now();
    const N = 30;
    let expectedSum = 0;
    for (let i = 1; i <= N; i++) {
      await post(i, new Date(now - (i % 2) * M));
      expectedSum += i;
    }

    // The count rises to N (the processor emits early versions, so it may climb in steps).
    const t0 = Date.now();
    while (total(cellsOf(c, 'cnt')) < N) {
      if (Date.now() - t0 > 60_000) throw new Error(`gateway count stuck at ${total(cellsOf(c, 'cnt'))} of ${N}`);
      await sleep(200);
    }
    const counts = c.frames.filter((f) => f.sub === 'cnt' && f.type === 'update').length;
    console.log(`[e2e] count reached ${N} after ${Date.now() - t0} ms, ${counts} updates`);
    expect(total(cellsOf(c, 'cnt'))).toBe(N);

    // Consistency: wait until ClickHouse (Path B) has all of it, then compare window by window.
    const from = new Date(now - 3 * M).toISOString();
    const to = new Date(now + 2 * M).toISOString();
    let rows: any[] = [];
    const t1 = Date.now();
    for (;;) {
      const r = await fetch(`${QUERY_API_URL}/v1/aggregates?window=1m&source=processor&type=${encodeURIComponent(TYPE)}&from=${encodeURIComponent(from)}&to=${encodeURIComponent(to)}`, { headers: { authorization: `Bearer ${key.key}` } });
      expect(r.status).toBe(200);
      rows = ((await r.json()) as any).rows;
      if (rows.reduce((s, x) => s + x.cnt, 0) === N) break;
      if (Date.now() - t1 > 90_000) throw new Error(`query api has ${rows.reduce((s, x) => s + x.cnt, 0)} of ${N}`);
      await sleep(1000);
    }
    await sleep(2000); // let any final / late versions reach both sides

    // A fresh subscription's snapshot (the gateway's current state) vs the Query API's rows.
    const fresh = await openWs();
    fresh.send({ type: 'subscribe', id: 'cnt', metric: 'count', window: '1m', types: [TYPE] });
    fresh.send({ type: 'subscribe', id: 'sum', metric: 'sum', window: '1m', types: [TYPE] });
    const snapCnt = await fresh.next((f) => f.type === 'snapshot' && f.sub === 'cnt');
    const snapSum = await fresh.next((f) => f.type === 'snapshot' && f.sub === 'sum');
    const gwByStart = Object.fromEntries(snapCnt.data.map((d: any) => [d.ws, d.v]));
    const gwSumByStart = Object.fromEntries(snapSum.data.map((d: any) => [d.ws, d.v]));
    const qByStart = Object.fromEntries(rows.map((r) => [Date.parse(r.window_start), r.cnt]));
    const qSumByStart = Object.fromEntries(rows.map((r) => [Date.parse(r.window_start), r.sum]));
    expect(gwByStart).toEqual(qByStart);
    expect(gwSumByStart).toEqual(qSumByStart);
    expect(Object.values(gwSumByStart).reduce((a: number, b: any) => a + b, 0)).toBe(expectedSum);
    // And the live view of the first client converged to the same.
    expect(Object.fromEntries([...cellsOf(c, 'cnt').values()].map((x) => [x.ws, x.v]))).toEqual(qByStart);
    c.close();
    fresh.close();
  });
});
