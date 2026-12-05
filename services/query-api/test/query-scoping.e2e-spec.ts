// S4-F8 e2e: TENANT SCOPING. Two tenants with the same types and the same event ids (B has one event more). Tenant A
// queries every endpoint and never sees B; B's extra id is a 404 for A. The tenant comes only from the API key: a
// tenant_id parameter is ignored. And the row policy: the query_api user without the tenant setting sees nothing.
import { randomUUID } from 'node:crypto';
import pg from 'pg';
import { directoryUrlFromEnv } from '@eventpulse/pg';
import { hashKey } from '@eventpulse/tenant-auth';
import { insertRaw, reader, spawnQueryApi, waitReady, writePathB, writer } from './helpers.js';
import type { Ev, QueryApiProcess } from './helpers.js';

const id = randomUUID().slice(0, 8);
const A = `scope_a_${id}`;
const B = `scope_b_${id}`;
const keyA = `ka_${id}_${randomUUID()}`;
const keyB = `kb_${id}_${randomUUID()}`;
const T0 = Date.parse('2026-11-28T10:00:00Z');
const RANGE = { from: '2026-11-28T10:00:00Z', to: '2026-11-28T11:00:00Z' };
const N = 300;
const shared = Array.from({ length: N }, (_, i) => ({ id: randomUUID(), type: ['click', 'view', 'buy'][i % 3], at: T0 + i * 10_000, value: i % 7 }));
const onlyB: Ev = { tenant: B, id: randomUUID(), type: 'click', at: T0 + 5_000, value: 100 };

const w = writer();
const procs: QueryApiProcess[] = [];
let api: QueryApiProcess;
const db = new pg.Pool({ connectionString: process.env.DATABASE_URL, max: 2 });

beforeAll(async () => {
  await insertRaw(w, [...shared.map((e) => ({ ...e, tenant: A })), ...shared.map((e) => ({ ...e, tenant: B })), onlyB]);
  await writePathB(w, A, RANGE);
  await writePathB(w, B, RANGE);
  api = spawnQueryApi({ AUTH_SOURCE: 'env', API_KEYS: `${keyA}:${A},${keyB}:${B}` });
  procs.push(api);
  await waitReady(api);
});
afterAll(async () => {
  for (const p of procs) await p.stop();
  await w.close();
  await db.end();
});

const total = (rows: { cnt: number }[]) => rows.reduce((s, r) => s + r.cnt, 0);
const q = (o: Record<string, string>) => `?${new URLSearchParams({ ...RANGE, ...o })}`;

describe('tenant scoping', () => {
  it('[G17.aggregates] aggregates (both sources, every window) and top types: A sees N, B sees N + 1', async () => {
    for (const source of ['processor', 'mv']) {
      for (const window of ['1m', '1h']) {
        const a = await api.get(`/v1/aggregates${q({ window, source })}`, keyA);
        const b = await api.get(`/v1/aggregates${q({ window, source })}`, keyB);
        expect([a.status, b.status], `${source} ${window}`).toEqual([200, 200]);
        expect([total(a.body.rows), total(b.body.rows)], `${source} ${window}`).toEqual([N, N + 1]);
      }
      const ta = await api.get(`/v1/aggregates/top-types${q({ source, limit: '10' })}`, keyA);
      expect(total(ta.body.types)).toBe(N);
    }
  });

  it('[G17.raw-events] raw events: A pages through exactly its N events; B\'s extra event id is a 404 for A, a 200 for B', async () => {
    const ids: string[] = [];
    let cursor: string | null = null;
    do {
      const r: { status: number; body: any } = await api.get(`/v1/events${cursor ? `?cursor=${cursor}&limit=120` : q({ limit: '120' })}`, keyA);
      expect(r.status).toBe(200);
      ids.push(...r.body.events.map((e: any) => e.event_id));
      cursor = r.body.next_cursor;
    } while (cursor);
    expect(ids).toHaveLength(N);
    expect(ids).not.toContain(onlyB.id);
    expect((await api.get(`/v1/events/${onlyB.id}`, keyA)).status).toBe(404);
    expect((await api.get(`/v1/events/${onlyB.id}`, keyB)).body.event).toMatchObject({ event_id: onlyB.id, value: 100 });
    // A shared id resolves to the caller's own copy.
    expect((await api.get(`/v1/events/${shared[0].id}`, keyA)).status).toBe(200);
  });

  it('[G17.param-ignored] a tenant_id parameter is ignored: the key decides', async () => {
    const r = await api.get(`/v1/aggregates${q({ window: '1h', tenant_id: B, tenant: B })}`, keyA);
    expect(total(r.body.rows)).toBe(N);
  });

  it('[G17.auth] no key or an unknown key: 401 with the error format', async () => {
    for (const k of [undefined, 'nope']) {
      const r = await api.get(`/v1/aggregates${q({ window: '1m' })}`, k);
      expect(r.status).toBe(401);
      expect(r.body).toMatchObject({ statusCode: 401, message: 'Missing or invalid API key' });
    }
  });

  it('AUTH_SOURCE=postgres: a hashed key in api_keys works; revoked, it stops working', async () => {
    const tenant = `scope_pg_${id}`;
    const key = `kp_${randomUUID()}`;
    await db.query('INSERT INTO tenants (tenant_id, name) VALUES ($1, $1) ON CONFLICT DO NOTHING', [tenant]);
    await db.query('INSERT INTO api_keys (key_hash, tenant_id, label) VALUES ($1, $2, $3)', [hashKey(key), tenant, 'e2e']);
    await placeOnCore(tenant, hashKey(key)); // S6-F5: placed on s1 (where db writes) and the key indexed in the directory
    const p = spawnQueryApi({ AUTH_SOURCE: 'postgres', AUTH_CACHE_TTL_MS: '0', API_KEYS: '' });
    procs.push(p);
    await waitReady(p);
    expect((await p.get(`/v1/aggregates${q({ window: '1m' })}`, key)).status).toBe(200);
    expect((await p.get(`/v1/aggregates${q({ window: '1m' })}`, keyA)).status).toBe(401); // not in api_keys, no fallback
    await db.query('UPDATE api_keys SET revoked_at = now() WHERE key_hash = $1', [hashKey(key)]);
    expect((await p.get(`/v1/aggregates${q({ window: '1m' })}`, key)).status).toBe(401);
  });
});

/** S6-F5 (step 5c): the tenant's placement (s1, the core database `db` writes) and the key's index row. */
async function placeOnCore(tenant: string, keyHash: string) {
  const url = directoryUrlFromEnv(process.env);
  if (!url) return; // no directory: the single-database setup reads the core database anyway
  const d = new pg.Pool({ connectionString: url, max: 1 });
  try {
    await d.query("INSERT INTO tenant_placement (tenant_id, shard_id, epoch, status) VALUES ($1, 's1', (SELECT epoch FROM shard_map_epoch), 'active') ON CONFLICT DO NOTHING", [tenant]);
    await d.query('INSERT INTO api_key_index (key_hash, tenant_id) VALUES ($1, $2) ON CONFLICT DO NOTHING', [keyHash, tenant]);
  } finally {
    await d.end();
  }
}

describe('row policy (defense in depth)', () => {
  const r = reader();
  afterAll(() => r.close());

  it('[G17.row-policy] as query_api, a query WITHOUT a tenant WHERE reads only the tenant of SQL_tenant_id; without the setting, nothing', async () => {
    const count = async (settings: Record<string, string>) => Number((await r.query<{ n: string }>('SELECT count() AS n FROM events_raw', {}, settings as any))[0].n);
    expect(await count({ SQL_tenant_id: A })).toBe(N);
    expect(await count({ SQL_tenant_id: B })).toBe(N + 1);
    expect(await count({})).toBe(0);
    const tenants = await r.query<{ t: string }>('SELECT DISTINCT tenant_id AS t FROM agg_1m', {}, { SQL_tenant_id: A } as any);
    expect(tenants.map((x) => x.t)).toEqual([A]);
  });

  it('[G17.read-only] query_api cannot write and cannot lift its limits', async () => {
    await expect(r.command("INSERT INTO late_events (tenant_id) VALUES ('x')")).rejects.toThrow(/readonly/i);
    await expect(r.query('SELECT 1', {}, { max_execution_time: 600 } as any)).rejects.toThrow(/shouldn't be greater/);
  });
});
