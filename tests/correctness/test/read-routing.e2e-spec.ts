// S6-F2 (Stage 6, step 2b): read routing under real replica lag. admin-api, the outbox relay and ingest-api run as
// child processes against the TEST database through PgBouncer (DATABASE_URL), with the replica on (READ_REPLICA
// default on: PgBouncer eventpulse_test_ro). Lag is real: WAL replay is paused on the core replica for a few seconds
// in each test (it stalls the whole standby, dev and test databases) and always resumed.
//
// 1. admin read-your-writes: a GET right after a PUT reads the primary (new value); ?consistency=eventual may read
//    the replica and see the old one (documented, expected), and says so in X-EP-Read-Source
// 2. lag above REPLICA_MAX_LAG_MS: tolerant reads go to the primary (reason lag)
// 3. the cache populate race: an invalidation for version N arrives while the replica still has N-1; ingest-api's
//    cache loads N from the primary (reason min_version), never serves N-1 after it, and caches N
// 4. a key created while the replica is behind authenticates at once (reason not_found)
import { randomUUID } from 'node:crypto';
import pg from 'pg';
import { ADMIN_KEY, OutboxLane, waitHttpReady } from '../src/outbox.js';
import type { NodeProcess } from '../src/outbox.js';
import { createTopicNamed, deleteTopic, sleep } from '../../../services/sink-clickhouse/test/process-helpers.js';

// --- the replica: found through the primary marker in pg-directory, controlled directly (not through PgBouncer) ---
const direct = new URL(process.env.DATABASE_URL_DIRECT ?? process.env.DATABASE_URL!);
const nodeUrl = (port: number, db: string) => { const u = new URL(direct.toString()); u.port = String(port); u.pathname = `/${db}`; return u.toString(); };
const NODE_PORT: Record<string, number> = { postgres: 5434, 'postgres-replica': 5436 };
let replicaUrl = '';

async function q<T = any>(url: string, sql: string, params: unknown[] = []): Promise<T[]> {
  const c = new pg.Client({ connectionString: url });
  await c.connect();
  try {
    return (await c.query(sql, params)).rows as T[];
  } finally {
    await c.end();
  }
}
const pauseReplay = () => q(replicaUrl, 'SELECT pg_wal_replay_pause()');
const resumeReplay = () => q(replicaUrl, 'SELECT pg_wal_replay_resume()').catch(() => undefined);

async function withReplayPaused<T>(fn: () => Promise<T>): Promise<T> {
  await pauseReplay();
  try {
    return await fn();
  } finally {
    await resumeReplay();
  }
}

// --- HTTP helpers ---
async function call(p: NodeProcess, method: string, path: string, body?: unknown, auth = `Bearer ${ADMIN_KEY}`) {
  const r = await fetch(p.url(path), {
    method,
    headers: { authorization: auth, 'content-type': 'application/json', 'idempotency-key': randomUUID() },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(15_000),
  });
  return { status: r.status, body: await r.json().catch(() => null), source: r.headers.get('x-ep-read-source') };
}
async function metric(p: NodeProcess, re: RegExp): Promise<number> {
  const text = await (await fetch(p.url('/metrics'))).text();
  return text.split('\n').filter((l) => re.test(l)).reduce((s, l) => s + Number(l.split(' ').pop()), 0);
}
async function until(what: string, ok: () => Promise<boolean>, ms = 15_000) {
  const end = Date.now() + ms;
  while (Date.now() < end) {
    if (await ok().catch(() => false)) return;
    await sleep(100);
  }
  throw new Error(`timeout: ${what}`);
}
const LIMITS = (rate: number) => ({ rate_per_s: rate, burst: Math.ceil(rate) * 2, max_payload_bytes: 65_536, max_inflight: 64, action_rate_per_min: 60, action_concurrency: 4, max_rules: 100 });

describe('read routing under replica lag (S6-F2)', () => {
  let lane: OutboxLane;
  let admin: NodeProcess;
  let eventsTopic: string;
  const cfgPath = () => `/v1/admin/tenants/${lane.tenant}/config`;

  beforeAll(async () => {
    const marker = await q<{ node: string }>(nodeUrl(5437, 'directory'), "SELECT node FROM core_primary WHERE cluster = 'core'");
    const replicaNode = marker[0].node === 'postgres' ? 'postgres-replica' : 'postgres';
    replicaUrl = nodeUrl(NODE_PORT[replicaNode], 'eventpulse_test');
    const [{ r }] = await q<{ r: boolean }>(replicaUrl, 'SELECT pg_is_in_recovery() AS r');
    if (!r) throw new Error(`${replicaNode} is not a standby (scripts/pg-failover.sh status)`);
    await resumeReplay(); // a previous run that died mid-test
    lane = await OutboxLane.create(1, 's1'); // S6-F5: s1 is the shard with a replica (the core pair)
    eventsTopic = await createTopicNamed(`events-reads-${randomUUID()}`, 1);
    admin = lane.admin({ LAG_PROBE_MS: '250' });
    lane.relay();
    await waitHttpReady(admin);
    // ok AND fresh: the probe's first reading can see the heartbeat an earlier process wrote (here: the previous
    // test file's admin-api, a minute ago) before this admin-api's own first write has replicated; until then tolerant
    // reads (correctly) go to the primary
    await until('admin-api replica probe ok and fresh', async () => { const r = (await admin.json('/debug/stats')).replication.replica; return r?.ok === true && r.lagS < 1.5; });
  }, 120_000);

  afterAll(async () => {
    await resumeReplay();
    await lane?.cleanup();
    if (eventsTopic) await deleteTopic(eventsTopic);
  });

  it('[S6-F2.ryw] admin: create-then-get reads the primary; ?consistency=eventual may read the (stale) replica', async () => {
    expect((await call(admin, 'PUT', cfgPath(), { config: { retention_days: 3 } })).status).toBe(200);
    await until('the replica has retention_days 3', async () => (await call(admin, 'GET', `${cfgPath()}?consistency=eventual`)).body?.config?.retention_days === 3);

    await withReplayPaused(async () => {
      expect((await call(admin, 'PUT', cfgPath(), { config: { retention_days: 9 } })).status).toBe(200);
      const strong = await call(admin, 'GET', cfgPath());
      expect(strong.body.config.retention_days).toBe(9); // read-your-writes
      expect(strong.source).toBe('primary');
      const eventual = await call(admin, 'GET', `${cfgPath()}?consistency=eventual`);
      expect(eventual.source).toBe('replica'); // lag is still under REPLICA_MAX_LAG_MS: the replica answers ...
      expect(eventual.body.config.retention_days).toBe(3); // ... with the old value: what "eventual" means
    });
    expect((await call(admin, 'GET', `${cfgPath()}?consistency=sometimes`)).status).toBe(400);
  });

  it('[S6-F2.lag] above REPLICA_MAX_LAG_MS (3 s) tolerant reads go to the primary', async () => {
    const before = await metric(admin, /^ep_pg_read_route_total\{.*route="tenant_config.get".*reason="lag"/);
    await withReplayPaused(async () => {
      expect((await call(admin, 'PUT', cfgPath(), { config: { retention_days: 11 } })).status).toBe(200);
      await until('the probe sees lag above 3 s', async () => (await admin.json('/debug/stats')).replication.replica.lagS > 3.2, 10_000);
      const eventual = await call(admin, 'GET', `${cfgPath()}?consistency=eventual`);
      expect(eventual.source).toBe('primary');
      expect(eventual.body.config.retention_days).toBe(11);
    });
    expect(await metric(admin, /^ep_pg_read_route_total\{.*route="tenant_config.get".*reason="lag"/)).toBeGreaterThan(before);
  });

  it('[S6-F2.min-version] an invalidation for N while the replica has N-1: the cache loads N from the primary, never serves N-1 after it', async () => {
    // a huge lag limit: only the min-version check can keep the old snapshot out
    const ingest = lane.ingest({ KAFKA_TOPIC: eventsTopic, CFG_INVAL_PROBE_MS: '200', LAG_PROBE_MS: '250', REPLICA_MAX_LAG_MS: '600000', CACHE_L2: 'off' });
    await waitHttpReady(ingest);
    await until('invalidator ready', async () => { const s = await ingest.json('/debug/cache'); return s.invalidator?.ready && s.invalidator?.caughtUp; }, 30_000);
    await until('ingest probe ok and fresh', async () => { const r = (await ingest.json('/debug/cache')).replica; return r?.ok === true && r.lagS < 1.5; });
    const served = async () => (await ingest.json(`/debug/tenant-config/${lane.tenant}`)).limits.rate_per_s as number;
    expect((await call(admin, 'PUT', `/v1/admin/tenants/${lane.tenant}/limits`, LIMITS(21))).status).toBe(200);
    await until('rate 21 served and replicated', async () => (await served()) === 21 && (await q(replicaUrl, 'SELECT rate_per_s FROM tenant_limits WHERE tenant_id = $1', [lane.tenant]))[0]?.rate_per_s == 21);
    const minVersionBefore = await metric(ingest, /^ep_pg_read_route_total\{.*route="cfg.snapshot".*reason="min_version"/);

    await withReplayPaused(async () => {
      const put = await call(admin, 'PUT', `/v1/admin/tenants/${lane.tenant}/limits`, LIMITS(33));
      expect(put.status).toBe(200);
      // the replica really is behind: it still has the old limits
      expect(Number((await q(replicaUrl, 'SELECT rate_per_s FROM tenant_limits WHERE tenant_id = $1', [lane.tenant]))[0].rate_per_s)).toBe(21);
      const seen: number[] = [];
      await until('rate 33 served', async () => { const r = await served(); seen.push(r); return r === 33; }, 10_000);
      for (let i = 0; i < 10; i++) seen.push(await served()); // and it stays 33 (no reload from the stale replica)
      const firstNew = seen.indexOf(33);
      expect(seen.slice(firstNew).every((r) => r === 33)).toBe(true);
      const peek = await ingest.json(`/debug/cache?key=cfg:${lane.tenant}`);
      expect(peek.l1.v.limits.rate_per_s).toBe(33);
      expect(peek.l1.ver).toBeGreaterThanOrEqual(peek.minVersion);
    });
    expect(await metric(ingest, /^ep_pg_read_route_total\{.*route="cfg.snapshot".*reason="min_version"/)).toBeGreaterThan(minVersionBefore);
    await ingest.stop();
  });

  it('[S6-F2.new-key] a key created while the replica is behind authenticates at once (not found on the replica -> primary)', async () => {
    const ingest = lane.ingest({ KAFKA_TOPIC: eventsTopic, LAG_PROBE_MS: '250', REPLICA_MAX_LAG_MS: '600000', CACHE_L2: 'off', AUTH_NEG_TTL_MS: '60000' });
    await waitHttpReady(ingest);
    await until('ingest probe ok and fresh', async () => { const r = (await ingest.json('/debug/cache')).replica; return r?.ok === true && r.lagS < 1.5; });
    const before = await metric(ingest, /^ep_pg_read_route_total\{.*route="auth.api_key".*reason="not_found"/);
    await withReplayPaused(async () => {
      const created = await call(admin, 'POST', `/v1/admin/tenants/${lane.tenant}/api-keys`, { label: 'read-routing' });
      expect(created.status).toBe(201);
      expect((await q(replicaUrl, 'SELECT 1 FROM api_keys WHERE key_hash = $1', [created.body.key_hash])).length).toBe(0); // not on the replica yet
      const r = await call(ingest, 'POST', '/v1/events', {}, `Bearer ${created.body.api_key}`);
      expect(r.status).toBe(400); // authenticated (the empty body is then refused), not 401
    });
    expect(await metric(ingest, /^ep_pg_read_route_total\{.*route="auth.api_key".*reason="not_found"/)).toBeGreaterThan(before);
    await ingest.stop();
  });
});
