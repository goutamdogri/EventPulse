// S4-F8 e2e: what the endpoints return. Range edges, correctness against the SQL reference (both sources, every
// window spec), keyset pagination, validation and the response metadata.
import { randomUUID } from 'node:crypto';
import { fetchAggregates } from '@eventpulse/agg-queries';
import { insertRaw, spawnQueryApi, waitReady, writePathB, writer } from './helpers.js';
import type { Ev, QueryApiProcess } from './helpers.js';

const id = randomUUID().slice(0, 8);
const G = `qapi_g_${id}`; // generated fixture
const E = `qapi_e_${id}`; // edges
const key = `kq_${randomUUID()}`;
const keyE = `ke_${randomUUID()}`;
const w = writer();
let api: QueryApiProcess;

// 3000 events over two hours across midnight, 4 types, values with nulls and negatives (multiples of 0.25: exact sums).
const RANGE = { from: '2026-11-27T23:00:00Z', to: '2026-11-28T01:00:00Z' };
function fixture(): Ev[] {
  let s = 42;
  const rand = () => ((s = (s * 1103515245 + 12345) % 2 ** 31) / 2 ** 31);
  return Array.from({ length: 3000 }, () => {
    const r = rand();
    return { tenant: G, id: randomUUID(), type: ['click', 'view', 'buy', 'scroll'][Math.floor(rand() * 4)], at: Date.parse(RANGE.from) + Math.floor(rand() * 7_200_000), value: r < 0.15 ? null : (Math.floor(rand() * 1100) - 100) / 4 };
  });
}
const events = fixture();

const edges: Ev[] = [
  { tenant: E, id: randomUUID(), type: 'x', at: Date.parse('2026-11-28T10:00:00.000Z'), value: 1 }, // at from: in
  { tenant: E, id: randomUUID(), type: 'x', at: Date.parse('2026-11-28T10:00:59.999Z'), value: 2 }, // window edge: still 10:00
  { tenant: E, id: randomUUID(), type: 'x', at: Date.parse('2026-11-28T10:01:00.000Z'), value: 3 }, // next window
  { tenant: E, id: randomUUID(), type: 'x', at: Date.parse('2026-11-28T10:59:59.999Z'), value: 4 }, // last ms: in
  { tenant: E, id: randomUUID(), type: 'x', at: Date.parse('2026-11-28T11:00:00.000Z'), value: 5 }, // at to: out
];

beforeAll(async () => {
  await insertRaw(w, [...events, ...edges]);
  await writePathB(w, G, RANGE, ['1m|view@2026-11-28T00:30:00.000Z']);
  await writePathB(w, E, { from: '2026-11-28T09:00:00Z', to: '2026-11-28T12:00:00Z' });
  api = spawnQueryApi({ AUTH_SOURCE: 'env', API_KEYS: `${key}:${G},${keyE}:${E}`, QUERY_MAX_RESULT_ROWS: '50000' });
  await waitReady(api);
});
afterAll(async () => {
  await api.stop();
  await w.close();
});

const qs = (o: Record<string, string | string[]>) => {
  const u = new URLSearchParams();
  for (const [k, v] of Object.entries(o)) for (const x of [v].flat()) u.append(k, x);
  return `?${u}`;
};

describe('aggregates vs the SQL reference', () => {
  it.each([
    ['processor', '1m'],
    ['processor', '1h'],
    ['processor', '5m_s1m'],
    ['mv', '1m'],
    ['mv', '1h'],
    ['mv', '5m_s1m'],
  ])('source=%s window=%s: every window equal (count, value count, sum, min, max, avg)', async (source, window) => {
    const r = await api.get(`/v1/aggregates${qs({ window, source, ...RANGE })}`, key);
    expect(r.status, JSON.stringify(r.body)).toBe(200);
    const ref = await fetchAggregates(w, 'reference', { tenant: G, window, ...RANGE });
    expect(r.body.rows.length).toBe(ref.length);
    const got = r.body.rows.map((x: any) => [x.type, x.window_start, x.cnt, x.value_cnt, x.sum, x.min, x.max, x.avg]);
    const want = ref.map((x) => [x.type, x.windowStart, x.cnt, x.valueCnt, x.sum, x.min, x.max, x.valueCnt ? x.sum / x.valueCnt : null]);
    expect(got).toEqual(want);
    for (const x of r.body.rows) expect(Date.parse(x.window_end) - Date.parse(x.window_start)).toBe(window === '1h' ? 3_600_000 : window === '1m' ? 60_000 : 300_000);
    expect(r.body.rows.every((x: any) => (source === 'mv' ? x.is_final === null : typeof x.is_final === 'boolean'))).toBe(true);
  });

  it('type filter (repeatable), final_only, meta (read_rows, elapsed, watermark), aligned range in the response', async () => {
    const r = await api.get(`/v1/aggregates${qs({ window: '1m', from: '2026-11-28T00:00:30Z', to: '2026-11-28T01:59:10+01:00', type: ['view', 'buy'] })}`, key); // +01:00 -> 00:59:10Z
    expect(r.status).toBe(200);
    expect(r.body).toMatchObject({ window: '1m', source: 'processor', from: '2026-11-28T00:00:00.000Z', to: '2026-11-28T01:00:00.000Z', requested: { from: '2026-11-28T00:00:30.000Z', to: '2026-11-28T00:59:10.000Z' } });
    expect(new Set(r.body.rows.map((x: any) => x.type))).toEqual(new Set(['view', 'buy']));
    expect(r.body.meta.read_rows).toBeGreaterThan(0);
    expect(typeof r.body.meta.elapsed_ms).toBe('number');
    expect(r.body.meta.watermark_ms).toBe(Date.parse(RANGE.to));
  });

  it('final_only drops the windows not every partition has fired', async () => {
    const all = await api.get(`/v1/aggregates${qs({ window: '1m', ...RANGE, type: 'view' })}`, key);
    const fin = await api.get(`/v1/aggregates${qs({ window: '1m', ...RANGE, type: 'view', final_only: 'true' })}`, key);
    const open = all.body.rows.filter((x: any) => !x.is_final).map((x: any) => x.window_start);
    expect(open).toEqual(['2026-11-28T00:30:00.000Z']);
    expect(fin.body.rows.length).toBe(all.body.rows.length - 1);
    expect(fin.body.rows.map((x: any) => x.window_start)).not.toContain('2026-11-28T00:30:00.000Z');
  });

  it('top types: ranked by count, equal to the reference', async () => {
    const r = await api.get(`/v1/aggregates/top-types${qs({ ...RANGE, limit: '3' })}`, key);
    const ref = await w.query<{ type: string; n: string }>('SELECT type, count() AS n FROM events_raw FINAL WHERE tenant_id = {t:String} GROUP BY type ORDER BY n DESC, type LIMIT 3', { t: G });
    expect(r.body.types).toEqual(ref.map((x) => ({ type: x.type, cnt: Number(x.n) })));
  });
});

describe('range edges ([from, to), window edges)', () => {
  const R = { from: '2026-11-28T10:00:00Z', to: '2026-11-28T11:00:00Z' };

  it('raw: an event at from is in, at to is out, the last millisecond is in', async () => {
    const r = await api.get(`/v1/events${qs(R)}`, keyE);
    expect(r.body.events.map((e: any) => e.value)).toEqual([1, 2, 3, 4]);
    expect(r.body.events[0].occurred_at).toBe('2026-11-28T10:00:00.000Z');
  });

  it('1m windows: 10:00:59.999 is in the 10:00 window, 10:01:00.000 in the next; the window starting at to is out', async () => {
    const r = await api.get(`/v1/aggregates${qs({ window: '1m', ...R })}`, keyE);
    expect(r.body.rows.map((x: any) => [x.window_start, x.cnt, x.sum])).toEqual([
      ['2026-11-28T10:00:00.000Z', 2, 3],
      ['2026-11-28T10:01:00.000Z', 1, 3],
      ['2026-11-28T10:59:00.000Z', 1, 4],
    ]);
  });
});

describe('raw events: keyset pagination', () => {
  it('pages of 250 walk the whole range in (occurred_at, event_id) order, exactly once; the last page has no cursor', async () => {
    const seen: any[] = [];
    let cursor: string | null = null;
    let pages = 0;
    do {
      const r: { status: number; body: any } = await api.get(`/v1/events${cursor ? qs({ cursor, limit: '250' }) : qs({ ...RANGE, limit: '250' })}`, key);
      expect(r.status, JSON.stringify(r.body)).toBe(200);
      seen.push(...r.body.events);
      cursor = r.body.next_cursor;
      pages++;
    } while (cursor);
    expect(pages).toBe(12);
    expect(seen).toHaveLength(events.length);
    expect(new Set(seen.map((e) => e.event_id)).size).toBe(events.length);
    // Ordered by occurred_at (ties by event_id in ClickHouse's UUID order, which is not the string order: the cursor
    // compares in that same order, so pages never skip or repeat a tie).
    for (let i = 1; i < seen.length; i++) expect(seen[i].occurred_at >= seen[i - 1].occurred_at).toBe(true);
    const nulls = seen.filter((e) => e.value === null).length;
    expect(nulls).toBe(events.filter((e) => e.value === null).length);
  });

  it('40 events at the SAME millisecond, pages of 7: ties are cut by event_id, nothing skipped or repeated', async () => {
    const tie = `qapi_tie_${id}`;
    const k = `kt_${randomUUID()}`;
    const at = Date.parse('2026-11-28T12:00:00.000Z');
    const tied = Array.from({ length: 40 }, (_, i) => ({ tenant: tie, id: randomUUID(), type: 'x', at, value: i }));
    await insertRaw(w, tied);
    const p = spawnQueryApi({ AUTH_SOURCE: 'env', API_KEYS: `${k}:${tie}` });
    await waitReady(p);
    try {
      const got: string[] = [];
      let cursor: string | null = null;
      do {
        const r: { body: any } = await p.get(`/v1/events${cursor ? qs({ cursor, limit: '7' }) : qs({ from: '2026-11-28T12:00:00Z', to: '2026-11-28T12:00:01Z', limit: '7' })}`, k);
        got.push(...r.body.events.map((e: any) => e.event_id));
        cursor = r.body.next_cursor;
      } while (cursor);
      expect(got).toHaveLength(40);
      expect(new Set(got)).toEqual(new Set(tied.map((e) => e.id)));
    } finally {
      await p.stop();
    }
  });

  it('a type filter travels with the cursor; a cursor against another range, a tampered one: 400', async () => {
    const first = await api.get(`/v1/events${qs({ ...RANGE, type: 'buy', limit: '10' })}`, key);
    const next = await api.get(`/v1/events${qs({ cursor: first.body.next_cursor, limit: '10' })}`, key);
    expect([...first.body.events, ...next.body.events].every((e: any) => e.type === 'buy')).toBe(true);
    const other = await api.get(`/v1/events${qs({ cursor: first.body.next_cursor, from: '2026-11-28T00:00:00Z', to: '2026-11-28T00:30:00Z' })}`, key);
    expect(other.status).toBe(400);
    const c: string = first.body.next_cursor;
    const tampered = `${c.slice(0, 5)}${c[5] === 'A' ? 'B' : 'A'}${c.slice(6)}`;
    expect((await api.get(`/v1/events${qs({ cursor: tampered })}`, key)).body).toMatchObject({ statusCode: 400, message: 'invalid cursor' });
  });

  it('one event by id: the raw event with its payload', async () => {
    const e = events.find((x) => x.value !== null)!;
    const r = await api.get(`/v1/events/${e.id.toUpperCase()}`, key);
    expect(r.body.event).toMatchObject({ event_id: e.id, type: e.type, value: e.value, payload: { value: e.value }, occurred_at: new Date(e.at).toISOString() });
    expect((await api.get(`/v1/events/not-a-uuid`, key)).status).toBe(400);
  });
});

describe('validation: 400 with the error format', () => {
  it.each([
    [`/v1/aggregates${qs({ from: RANGE.from, to: RANGE.to })}`, /window is required/],
    [`/v1/aggregates${qs({ window: '1m', from: RANGE.to, to: RANGE.from })}`, /from must be before to/],
    [`/v1/aggregates${qs({ window: '1m', from: '2026-11-20T00:00:00Z', to: RANGE.to })}`, /too wide/],
    [`/v1/aggregates${qs({ window: '1m', from: '2026-11-28T00:00:00', to: RANGE.to })}`, /time zone/],
    [`/v1/aggregates${qs({ window: '1m', ...RANGE, source: 'mv', final_only: 'true' })}`, /final_only/],
    [`/v1/aggregates/top-types${qs({ ...RANGE, limit: '500' })}`, /limit/],
    [`/v1/events${qs({ from: '2026-11-26T00:00:00Z', to: RANGE.to })}`, /too wide for raw/],
    [`/v1/events${qs({ ...RANGE, limit: '5000' })}`, /limit/],
  ])('%s', async (path, msg) => {
    const r = await api.get(path, key);
    expect(r.status).toBe(400);
    expect(r.body).toMatchObject({ statusCode: 400, error: 'Bad Request' });
    expect(r.body.message).toMatch(msg);
  });
});

describe('metrics', () => {
  it('requests, latency, ClickHouse read rows per route', async () => {
    const m = await (await fetch(`http://localhost:${api.port}/metrics`)).text();
    expect(m).toMatch(/ep_query_api_requests_total\{route="aggregates",status="200"\} \d+/);
    expect(m).toMatch(/ep_query_api_requests_total\{route="aggregates",status="400"\} \d+/);
    expect(m).toMatch(/ep_query_api_clickhouse_read_rows_count\{route="events"\} \d+/);
    expect(m).toMatch(/ep_query_api_request_duration_seconds_bucket\{le="0.1",route="event"\}/);
  });
});
