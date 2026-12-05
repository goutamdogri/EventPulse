// Stage 6 (step 5c, S6-F5): tenant data on the shards, through admin-api and the relay, against directory_test, the
// test shards (through PgBouncer), Kafka and Toxiproxy "pg-shard-3" (:15443 -> pg-shard-3:5432).
//
//   - the ring places new tenants over the three active shards (distribution asserted), never on the spare
//   - every admin endpoint works for a tenant on each shard, and its rows are on that shard only
//   - the relay relays every shard (one leader per database): a config change of a tenant on s2 reaches an invalidation
//     consumer; one shard's database cut does not stop the others
//   - scatter-gather (GET /v1/admin/tenants, /v1/admin/alerts): one shard slowed by Toxiproxy -> partial returns the
//     others within the timeout with X-EP-Partial; all-or-error -> 503; the gather takes about the slowest shard
//
// The slow / cut shard is a test-only registry entry (draining: it serves, takes no tenant) whose DSN is the s3 test
// database through Toxiproxy: it holds s3's rows, which the placement filter must not show twice.
import { randomUUID } from 'node:crypto';
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { ConfigInvalidator } from '@eventpulse/config-invalidator';
import { loadKafkaClientConfig } from '@eventpulse/kafka-config';
import { ConfigChangedSerde } from '@eventpulse/outbox';
import { RegistryClient } from '@eventpulse/schema';
import { openDirectory } from '@eventpulse/shard-router';
import type { DirectoryStore } from '@eventpulse/shard-router';
import pg from 'pg';
import { ADMIN_KEY, spawnService, waitHttpReady } from '../../correctness/src/outbox.js';
import type { NodeProcess } from '../../correctness/src/outbox.js';
import { createTopicNamed, deleteTopic, sleep } from '../../../services/sink-clickhouse/test/process-helpers.js';

const user = process.env.POSTGRES_USER;
const pass = process.env.POSTGRES_PASSWORD;
if (!user || !pass) throw new Error('POSTGRES_USER / POSTGRES_PASSWORD (infra/compose/.env)');
const cred = `${encodeURIComponent(user)}:${encodeURIComponent(pass)}`;
const DIRECTORY = `postgres://${cred}@localhost:6432/directory_test`;
const CORE = `postgres://${cred}@localhost:6432/eventpulse_test`;
const TOXI = process.env.TOXI_URL ?? 'http://localhost:8474';
const SLOW_DSN = 'postgres://localhost:15443/eventpulse_test'; // pg-shard-3 through Toxiproxy, directly (no PgBouncer)
const toxi = async (path: string, method: string, body?: object) => {
  const r = await fetch(`${TOXI}${path}`, { method, headers: { 'content-type': 'application/json' }, body: body ? JSON.stringify(body) : undefined });
  if (!r.ok && r.status !== 404) throw new Error(`toxiproxy ${method} ${path}: ${r.status} (make toxiproxy)`);
};
const setProxy = (enabled: boolean) => toxi('/proxies/pg-shard-3', 'POST', { enabled });
const latency = (ms: number) => toxi('/proxies/pg-shard-3/toxics', 'POST', { name: 'scatter_latency', type: 'latency', stream: 'downstream', attributes: { latency: ms, jitter: 0 } });
const noLatency = () => toxi('/proxies/pg-shard-3/toxics/scatter_latency', 'DELETE');

let admin: NodeProcess;
let topic: string;
let dir: DirectoryStore;
const procs: NodeProcess[] = [];
const created: string[] = [];
const slowShard = `s${9000 + Math.floor(Math.random() * 999)}`;

async function call(method: string, path: string, body?: unknown): Promise<{ status: number; body: any; headers: Headers; ms: number }> {
  const t0 = Date.now();
  const r = await fetch(admin.url(path), { method, headers: { authorization: `Bearer ${ADMIN_KEY}`, 'content-type': 'application/json', 'x-ep-operator': 'it-routing' }, body: body === undefined ? undefined : JSON.stringify(body) });
  return { status: r.status, body: await r.json().catch(() => null), headers: r.headers, ms: Date.now() - t0 };
}
async function createOn(shard: string | null, prefix = 'rt'): Promise<string> {
  const t = `${prefix}_${randomUUID().slice(0, 8)}`;
  if (shard) expect((await call('PUT', `/v1/admin/tenants/${t}/override`, { shard_id: shard, reason: 'routing test' })).status).toBe(200);
  const r = await call('POST', '/v1/admin/tenants', { tenant_id: t });
  expect(r.status).toBe(201);
  if (shard) expect(r.body.shard_id).toBe(shard);
  created.push(t);
  return t;
}
async function shardPool(shard: string): Promise<pg.Pool> {
  const s = (await dir.shards()).find((x) => x.shardId === shard)!;
  const u = new URL(s.dsnTxn);
  u.username = user!;
  u.password = pass!;
  return new pg.Pool({ connectionString: u.toString(), max: 1 });
}

beforeAll(async () => {
  topic = await createTopicNamed(`config-routing-${randomUUID()}`, 3);
  dir = openDirectory({ url: DIRECTORY, name: 'it-routing', max: 2 });
  await setProxy(true);
  await noLatency();
  admin = spawnService('admin-api', 'admin-api', { ADMIN_API_KEY: ADMIN_KEY, DATABASE_URL: CORE, DIRECTORY_URL: DIRECTORY, CONFIG_TOPIC: topic, DIRECTORY_CONFIG_TOPIC: `${topic}-directory` });
  procs.push(admin);
  await waitHttpReady(admin);
  const active = (await dir.shards()).filter((s) => s.state === 'active').map((s) => s.shardId).sort();
  if (active.join(',') !== 's1,s2,s3') throw new Error(`directory_test must have exactly s1..s3 active (make directory-seed-test), got ${active}`);
});

afterAll(async () => {
  await setProxy(true).catch(() => undefined);
  await noLatency().catch(() => undefined);
  await call('PATCH', `/v1/admin/shards/${slowShard}`, { state: 'retired' }).catch(() => undefined);
  await Promise.all(procs.map((p) => p.kill()));
  for (const s of ['s1', 's2', 's3']) {
    const p = await shardPool(s);
    for (const t of ['rules', 'webhook_endpoints', 'api_keys', 'tenant_limits', 'tenant_config', 'tenants']) await p.query(`DELETE FROM ${t} WHERE tenant_id = ANY($1)`, [created]).catch(() => undefined);
    await p.query('DELETE FROM outbox WHERE topic = $1', [topic]).catch(() => undefined);
    await p.end();
  }
  await dir.q('DELETE FROM api_key_index WHERE tenant_id = ANY($1)', [created]).catch(() => undefined);
  await dir.q('DELETE FROM tenant_override WHERE tenant_id = ANY($1)', [created]).catch(() => undefined);
  await dir.q('DELETE FROM tenant_placement WHERE tenant_id = ANY($1)', [created]).catch(() => undefined);
  await dir.o.pool.end();
  if (topic) await deleteTopic(topic);
});

describe('placement', () => {
  it('the ring places 60 new tenants over s1..s3 (each at least 18 %), none on the spare s4', async () => {
    const n = new Map<string, number>();
    for (let i = 0; i < 60; i++) {
      const t = await createOn(null, 'ring');
      const shard = (await call('GET', `/v1/admin/tenants/${t}/placement`)).body.placement.shardId;
      n.set(shard, (n.get(shard) ?? 0) + 1);
    }
    expect([...n.keys()].sort()).toEqual(['s1', 's2', 's3']);
    for (const s of ['s1', 's2', 's3']) expect(n.get(s)! / 60).toBeGreaterThanOrEqual(0.18);
  }, 120_000);
});

describe('every admin endpoint on every shard', () => {
  it.each(['s1', 's2', 's3'])('%s: config, limits, endpoints, rules, API keys, alerts, usage; rows on that shard only', async (shard) => {
    const t = await createOn(shard);
    const base = `/v1/admin/tenants/${t}`;
    expect((await call('PUT', `${base}/config`, { config: { retention_days: 30 } })).status).toBe(200);
    expect((await call('GET', `${base}/config`)).body).toMatchObject({ config: { retention_days: 30 } });
    expect((await call('PUT', `${base}/limits`, { rate_per_s: 10, burst: 20, max_payload_bytes: 4096, max_inflight: 8, action_rate_per_min: 30, action_concurrency: 2, max_rules: 5 })).status).toBe(200);
    expect((await call('GET', `${base}/limits`)).body).toMatchObject({ limits: { rate_per_s: 10 } });
    const ep = await call('POST', `${base}/endpoints`, { url: 'https://hooks.example.com/x' });
    expect([201, 503]).toContain(ep.status); // 503: no WEBHOOK_SECRET_KEY in this test's admin
    const rule = await call('POST', `${base}/rules`, { name: 'r', metric: 'count', event_type: 'e', window: '1m', condition: { op: '>', value: 1 }, action: { type: 'log' } });
    expect([201, 400]).toContain(rule.status);
    expect((await call('GET', `${base}/rules`)).status).toBe(200);
    const key = await call('POST', `${base}/api-keys`, { label: 'routing' });
    expect(key.status).toBe(201);
    expect((await call('GET', `${base}/api-keys`)).body.api_keys).toHaveLength(1);
    expect((await call('GET', `${base}/alerts`)).status).toBe(200);
    expect((await call('GET', `${base}/alerts/history`)).status).toBe(200);
    expect([200, 503]).toContain((await call('GET', `${base}/usage`)).status);
    expect((await call('DELETE', `${base}/api-keys/${key.body.key_hash}`)).status).toBe(200);
    // the rows are on the placement shard, and nowhere else
    for (const s of ['s1', 's2', 's3']) {
      const p = await shardPool(s);
      try {
        const counts = await Promise.all(['tenants', 'tenant_config', 'tenant_limits', 'api_keys'].map(async (tb) => (await p.query(`SELECT count(*)::int AS n FROM ${tb} WHERE tenant_id = $1`, [t])).rows[0].n));
        expect({ shard: s, counts }).toEqual({ shard: s, counts: s === shard ? [1, 1, 1, 1] : [0, 0, 0, 0] });
        // the config.changed events of this tenant went to the outbox of its shard
        const events = (await p.query('SELECT count(*)::int AS n FROM outbox WHERE aggregate_id = $1 AND topic = $2', [t, topic])).rows[0].n;
        if (s === shard) expect(events).toBeGreaterThanOrEqual(4);
        else expect(events).toBe(0);
      } finally {
        await p.end();
      }
    }
    // the key index follows: revoked in the directory too
    const idx = await dir.keys.lookup(key.body.key_hash);
    expect(idx).toMatchObject({ tenantId: t });
    expect(idx!.revokedAt).not.toBeNull();
  }, 60_000);

  it('unknown tenant (no placement): 404', async () => {
    expect((await call('GET', `/v1/admin/tenants/nobody_${randomUUID().slice(0, 6)}/config`)).status).toBe(404);
  });
});

describe('the relay over every shard', () => {
  it('a config change of a tenant on s2 reaches an invalidation consumer; a cut shard does not stop the others', async () => {
    // the test-only shard: s3's database through Toxiproxy, draining (never placed on)
    expect((await call('POST', '/v1/admin/shards', { shard_id: slowShard, dsn_txn: SLOW_DSN, dsn_session: SLOW_DSN })).status).toBe(201);
    expect((await call('PATCH', `/v1/admin/shards/${slowShard}`, { state: 'draining' })).status).toBe(200);
    const relay = spawnService('outbox-relay', 'outbox-relay', { DATABASE_URL: CORE, RELAY_SOURCES: 'directory', RELAY_TOPICS: topic, RELAY_LOCK_KEY: String(4_281_200 + Math.floor(Math.random() * 1000)), RELAY_POLL_MS: '50', RELAY_STANDBY_POLL_MS: '200', SHARD_MAP_POLL_MS: '300' });
    procs.push(relay);
    await waitHttpReady(relay);
    const serde = new ConfigChangedSerde(new RegistryClient({ url: process.env.SCHEMA_REGISTRY_URL ?? 'http://localhost:8081', timeoutMs: 3_000 }));
    await serde.init();
    const seen: string[] = [];
    const inv = new ConfigInvalidator({
      kafka: loadKafkaClientConfig(process.env, 'it-routing'),
      topic,
      service: 'it-routing',
      groupId: `it-routing-${randomUUID().slice(0, 6)}`,
      serde,
      targets: { cfg: { invalidate: async (k: string) => void seen.push(k), clearL1: () => undefined } as never },
      maxGapMs: 60_000,
      probeIntervalMs: 1_000,
    });
    await inv.start();
    try {
      await sleep(2_000);
      const sources = async () => Object.keys((await (await fetch(relay.url('/debug/stats'))).json()).sources ?? {});
      const deadline = Date.now() + 10_000;
      while (Date.now() < deadline && !(await sources()).includes(slowShard)) await sleep(200);
      expect(await sources()).toEqual(expect.arrayContaining(['directory', 's1', 's2', 's3', slowShard]));
      const onS2 = await createOn('s2', 'relay');
      expect((await call('PUT', `/v1/admin/tenants/${onS2}/config`, { config: { retention_days: 1 } })).status).toBe(200);
      const until = Date.now() + 15_000;
      while (Date.now() < until && !seen.includes(onS2)) await sleep(100);
      expect(seen).toContain(onS2);
      // cut the test shard's database: the others keep publishing
      await setProxy(false);
      await sleep(500);
      expect((await call('PUT', `/v1/admin/tenants/${onS2}/config`, { config: { retention_days: 2 } })).status).toBe(200);
      const onS1 = await createOn('s1', 'relay');
      expect((await call('PUT', `/v1/admin/tenants/${onS1}/config`, { config: { retention_days: 1 } })).status).toBe(200);
      const until2 = Date.now() + 15_000;
      while (Date.now() < until2 && !(seen.filter((k) => k === onS2).length >= 2 && seen.includes(onS1))) await sleep(100);
      expect(seen.filter((k) => k === onS2).length).toBeGreaterThanOrEqual(2);
      expect(seen).toContain(onS1);
      expect(relay.alive()).toBe(true);
    } finally {
      await setProxy(true);
      await inv.stop();
    }
  }, 90_000);
});

describe('scatter-gather', () => {
  it('one shard slowed: partial = the others within the timeout + X-EP-Partial; all-or-error = 503; the gather ~ the slowest shard', async () => {
    const known = await createOn('s3', 'scatter');
    // the slow shard is draining (it is scattered to), its rows are s3's: shown once, from s3
    await latency(1_500);
    try {
      const partial = await call('GET', '/v1/admin/tenants?mode=partial&timeout_ms=400');
      expect(partial.status).toBe(200);
      expect(partial.headers.get('x-ep-partial')).toBe('true');
      expect(partial.headers.get('x-ep-failed-shards')).toBe(slowShard);
      expect(partial.ms).toBeLessThan(1_200); // the timeout bounds it, not the slow shard
      expect(partial.body.partial).toBe(true);
      expect(partial.body.shards.find((s: any) => s.id === slowShard)).toMatchObject({ ok: false });
      expect(partial.body.tenants.filter((x: any) => x.tenant_id === known)).toEqual([expect.objectContaining({ shard_id: 's3' })]);
      const strict = await call('GET', '/v1/admin/tenants?mode=all-or-error&timeout_ms=400');
      expect(strict.status).toBe(503);
      expect(strict.body).toMatchObject({ error: 'scatter_incomplete', failed_shards: [slowShard] });
      expect((await call('GET', '/v1/admin/alerts?state=FIRING&mode=partial&timeout_ms=400')).headers.get('x-ep-partial')).toBe('true');
    } finally {
      await noLatency();
    }
    // within the timeout: the gather waits for the slowest shard (latency 150 ms on it)
    await latency(150);
    const samples: number[] = [];
    try {
      for (let i = 0; i < 20; i++) {
        const r = await call('GET', '/v1/admin/tenants?mode=all-or-error&timeout_ms=2000');
        expect(r.status).toBe(200);
        expect(r.body.partial).toBe(false);
        samples.push(r.body.shards.find((s: any) => s.id === slowShard).ms);
      }
    } finally {
      await noLatency();
    }
    const fast = await call('GET', '/v1/admin/tenants?mode=all-or-error&timeout_ms=2000');
    samples.sort((a, b) => a - b);
    const out = resolve(import.meta.dirname, '../../../docs/generated/scatter-gather.json');
    mkdirSync(dirname(out), { recursive: true });
    writeFileSync(out, `${JSON.stringify({ measured_at: new Date().toISOString(), what: 'GET /v1/admin/tenants scatter over 4 shards, one with +150 ms (Toxiproxy latency, each round trip)', slow_shard_ms: { p50: samples[10], p99: samples[19] }, other_shards_ms: fast.body.shards.filter((s: any) => s.id !== slowShard).map((s: any) => s.ms), caveat: 'one machine; relative, not capacity' }, null, 2)}\n`);
    expect(samples[10]).toBeGreaterThanOrEqual(150);
  }, 120_000);
});
