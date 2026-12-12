// S9-F7 (plan step 7.3): the query-api endpoints of the dashboard's Explore view, on the running stack (make up):
// GET /v1/types, the max_points guard of /v1/aggregates, and CORS for the dashboard's dev server. /v1/alerts,
// /v1/alerts/history and /v1/rules are in alerts.int-spec.ts (they need a rule that fired).

import { randomBytes } from 'node:crypto';
import { QUERY_API_URL, ingestTenant, postEvent } from '../src/index.js';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const { key } = ingestTenant();
const get = async (path: string, headers: Record<string, string> = {}) => {
  const r = await fetch(`${QUERY_API_URL}${path}`, { headers: { authorization: `Bearer ${key}`, ...headers } });
  return { status: r.status, headers: r.headers, body: await r.json().catch(() => null) };
};
const iso = (ms: number) => new Date(ms).toISOString();

describe('dashboard API (S9-F7)', () => {
  it('GET /v1/types lists the types of the range with their counts (processor path)', async () => {
    const type = `types.test.${randomBytes(3).toString('hex')}`;
    for (let i = 0; i < 3; i++) await postEvent(key, type, i);
    const from = iso(Date.now() - 10 * 60_000);
    let hit: any;
    for (let i = 0; i < 60 && !hit; i++) {
      const r = await get(`/v1/types?from=${from}&to=${iso(Date.now() + 60_000)}`);
      expect(r.status).toBe(200);
      hit = r.body.types.find((t: any) => t.type === type);
      if (!hit) await sleep(1000);
      else expect(r.body).toMatchObject({ window: '1m', meta: { source: 'processor' } });
    }
    expect(hit).toMatchObject({ type, cnt: 3 });
    expect(Date.parse(hit.last_window_start)).toBeGreaterThan(Date.now() - 5 * 60_000);
    // same range rules as /v1/aggregates
    expect((await get(`/v1/types?from=${iso(Date.now() - 3 * 86_400_000)}&to=${iso(Date.now())}`)).status).toBe(400);
    expect((await get(`/v1/types?window=1h&from=${iso(Date.now() - 3 * 86_400_000)}&to=${iso(Date.now())}`)).status).toBe(200);
  });

  it('max_points: too many windows x types is a 400 with suggested_window', async () => {
    const from = iso(Date.now() - 47 * 3_600_000); // inside the 1m range limit (48 h): 2820 windows x 8 types
    const to = iso(Date.now());
    const types = Array.from({ length: 8 }, (_, i) => `t${i}`).join(',');
    const r = await get(`/v1/aggregates?window=1m&from=${from}&to=${to}&type=${types}`);
    expect(r.status).toBe(400);
    expect(r.body).toMatchObject({ statusCode: 400, reason: 'too_many_points', max_points: 20000, suggested_window: '1h' });
    expect(r.body.points).toBeGreaterThan(20000);
    expect((await get(`/v1/aggregates?window=1h&from=${from}&to=${to}&type=${types}`)).status).toBe(200);
  });

  it('CORS: an allowed origin gets the preflight and the response headers; another origin gets none', async () => {
    const pre = (origin: string) =>
      fetch(`${QUERY_API_URL}/v1/alerts`, { method: 'OPTIONS', headers: { origin, 'access-control-request-method': 'GET', 'access-control-request-headers': 'authorization' } });
    const ok = await pre('http://localhost:5173');
    expect(ok.status).toBe(204);
    expect(ok.headers.get('access-control-allow-origin')).toBe('http://localhost:5173');
    expect(ok.headers.get('access-control-allow-methods')).toBe('GET,POST');
    expect(ok.headers.get('access-control-allow-headers')).toBe('authorization,content-type,x-request-id');
    expect(ok.headers.get('access-control-max-age')).toBe('600');
    const bad = await pre('https://evil.example');
    expect(bad.headers.get('access-control-allow-origin')).toBeNull();
    // the actual request: the header only for the allowed origin
    expect((await get('/v1/rules', { origin: 'http://localhost:5173' })).headers.get('access-control-allow-origin')).toBe('http://localhost:5173');
    expect((await get('/v1/rules', { origin: 'https://evil.example' })).headers.get('access-control-allow-origin')).toBeNull();
  });
});
