// Stage 6 (step 7a, S6-F7): hot-tenant salting against the real directory (directory_test through PgBouncer), Kafka,
// Redis (test database 15) and two ingest-api processes.
//
//   - a hot-list change is a directory change: epoch bump, audit row, config.changed kind=hot_list in the outbox
//   - manual vs auto: the detector never overrides or removes a manual entry
//   - two ingest nodes converge on a change by their poll (measured); a salted tenant's events are keyed
//     tenant:bucket over K buckets (uniform) and spread over Kafka partitions; unflagging returns to one partition
//   - the detector (Redis usage counters as the rate source) salts a flooding tenant within HOT_DETECT_FOR intervals,
//     keeps it salted between half the threshold and the threshold (hysteresis), unsalts it below half; one leader
import { randomUUID } from 'node:crypto';
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { Registry } from '@prometheus-io/client';
import { ConfigChangedSerde } from '@eventpulse/outbox';
import { RegistryClient } from '@eventpulse/schema';
import { HotTenants, openDirectory } from '@eventpulse/shard-router';
import type { DirectoryStore } from '@eventpulse/shard-router';
import { createRedis, redisConfigFromEnv } from '@eventpulse/redis';
import { HEADER_BUCKET, HEADER_SALT, saltBucket } from '@eventpulse/kafka-config';
import { TEST_REDIS_URL, spawnApi, waitApiReady } from '../../correctness/src/api-process.js';
import type { ApiProcess } from '../../correctness/src/api-process.js';
import { ADMIN_KEY, spawnService, waitHttpReady } from '../../correctness/src/outbox.js';
import type { NodeProcess } from '../../correctness/src/outbox.js';
import { createTopicNamed, deleteTopic, readTopic, sleep } from '../../../services/sink-clickhouse/test/process-helpers.js';
import { HotDetectMetrics, HotDetector, RedisUsageRateSource } from '../../../services/tenant-migrator/src/hot-detector.js';
import type { HotDetectConfig } from '../../../services/tenant-migrator/src/hot-detector.js';

const user = process.env.POSTGRES_USER;
const pass = process.env.POSTGRES_PASSWORD;
if (!user || !pass) throw new Error('POSTGRES_USER / POSTGRES_PASSWORD (infra/compose/.env)');
const cred = `${encodeURIComponent(user)}:${encodeURIComponent(pass)}`;
const DIRECTORY = `postgres://${cred}@localhost:6432/directory_test`;
const CORE = `postgres://${cred}@localhost:6432/eventpulse_test`;
const PARTITIONS = 8;
const REPORT = resolve(import.meta.dirname, '../../../docs/generated/salting.json');
const report: Record<string, unknown> = {
  caveat: 'Single machine: every Kafka broker, Postgres and Redis instance runs on one host (PRD section 2). Numbers show behaviour, not production capacity.',
  generated_at: new Date().toISOString(),
};

let serde: ConfigChangedSerde;
let store: DirectoryStore;
let hot: HotTenants;
let topic: string;
const apis: ApiProcess[] = [];
const procs: NodeProcess[] = [];
const tenants: string[] = [];
const tenant = (p: string) => {
  const t = `${p}-${randomUUID().slice(0, 8)}`;
  tenants.push(t);
  return t;
};

async function post(api: ApiProcess, apiKey: string, eventId = randomUUID()): Promise<number> {
  const r = await fetch(api.url('/v1/events'), {
    method: 'POST',
    headers: { authorization: `Bearer ${apiKey}`, 'content-type': 'application/json' },
    body: JSON.stringify({ event_id: eventId, type: 'salting.test', occurred_at: new Date().toISOString(), schema_version: 1, payload: { v: 1 } }),
  });
  return r.status;
}

async function hotListOf(api: ApiProcess): Promise<{ epoch: number; tenants: Record<string, number> }> {
  return (await fetch(api.url('/debug/hot-list'))).json();
}

/** ms until every node salts `t` with `k` (0 = unsalted). */
async function converged(t: string, k: number, timeoutMs = 10_000): Promise<number> {
  const t0 = Date.now();
  while (Date.now() - t0 < timeoutMs) {
    const lists = await Promise.all(apis.map(hotListOf));
    if (lists.every((l) => (l.tenants[t] ?? 0) === k)) return Date.now() - t0;
    await sleep(25);
  }
  throw new Error(`ingest nodes did not converge on ${t}=${k} within ${timeoutMs} ms`);
}

beforeAll(async () => {
  serde = new ConfigChangedSerde(new RegistryClient({ url: process.env.SCHEMA_REGISTRY_URL ?? 'http://localhost:8081', timeoutMs: 3_000 }));
  await serde.init();
  store = openDirectory({ url: DIRECTORY, name: 'it-salting', max: 3, encode: (e) => serde.encode(e), queryTimeoutMs: 3_000 });
  hot = new HotTenants(store);
  await store.q('SELECT 1 FROM hot_tenants LIMIT 1').catch(() => {
    throw new Error('directory_test has no hot_tenants table: make migrate-directory-test');
  });
  topic = await createTopicNamed(`salting-${randomUUID()}`, PARTITIONS);
});

afterAll(async () => {
  await Promise.all(apis.map((a) => a.stop()));
  await Promise.all(procs.map((p) => p.kill()));
  await store.q('DELETE FROM hot_tenants WHERE tenant_id = ANY($1)', [tenants]).catch(() => undefined);
  await store.o.pool.end().catch(() => undefined);
  if (topic) await deleteTopic(topic);
  mkdirSync(dirname(REPORT), { recursive: true });
  writeFileSync(REPORT, `${JSON.stringify(report, null, 2)}\n`);
});

describe('the hot list in the directory', () => {
  it('a manual salting is one directory change: epoch bump, audit row, config.changed kind=hot_list', async () => {
    const t = tenant('manual');
    const before = await store.epoch();
    const r = await hot.set(t, 8, 'manual', 'it-operator', { note: 'test' });
    expect(r.epoch).toBe(before + 1);
    expect(r.hot).toMatchObject({ tenantId: t, buckets: 8, source: 'manual', epoch: before + 1 });
    const audit = (await store.audit(5)).find((a) => a.epoch === r.epoch)!;
    expect(audit).toMatchObject({ operator: 'it-operator', action: 'set_hot_tenant' });
    const row = (await store.o.pool.query("SELECT headers, payload FROM outbox WHERE headers->>'kind' = 'hot_list' ORDER BY id DESC LIMIT 1")).rows[0];
    expect(row.headers).toMatchObject({ kind: 'hot_list', version: String(r.epoch) });
    expect(await serde.decode(row.payload)).toMatchObject({ kind: 'hot_list', version: r.epoch, entity: { action: 'set_hot_tenant', tenant_id: t, buckets: 8, source: 'manual' } });
    // the same value again is a no-op: no epoch bump
    expect((await hot.set(t, 8, 'manual', 'it-operator', { note: 'test' })).epoch).toBeNull();
  });

  it('the detector (source auto) never overrides nor removes a manual entry; an operator turns auto into manual', async () => {
    const m = tenant('pinned');
    await hot.set(m, 16, 'manual', 'it');
    expect((await hot.set(m, 8, 'auto', 'hot-detector')).hot).toBeNull();
    expect((await hot.unset(m, 'hot-detector', { onlySource: 'auto' })).removed).toBe(false);
    expect(await hot.get(m)).toMatchObject({ buckets: 16, source: 'manual' });

    const a = tenant('auto');
    await hot.set(a, 8, 'auto', 'hot-detector');
    await hot.set(a, 4, 'manual', 'it');
    expect(await hot.get(a)).toMatchObject({ buckets: 4, source: 'manual' });
    expect((await hot.unset(a, 'it')).removed).toBe(true);
    expect(await hot.get(a)).toBeNull();
  });

  it('K must be 1, 2, 4, 8, 16 or 32 (refused before anything is written)', async () => {
    const before = await store.epoch();
    await expect(hot.set(tenant('bad'), 6, 'manual', 'it')).rejects.toThrow(/buckets/);
    expect(await store.epoch()).toBe(before);
  });
});

describe('admin-api', () => {
  let admin: NodeProcess;
  const call = async (method: string, path: string, body?: unknown) => {
    const r = await fetch(admin.url(path), { method, headers: { authorization: `Bearer ${ADMIN_KEY}`, 'content-type': 'application/json', 'x-ep-operator': 'it-admin' }, body: body === undefined ? undefined : JSON.stringify(body) });
    return { status: r.status, body: await r.json().catch(() => null) };
  };
  beforeAll(async () => {
    admin = spawnService('admin-api', 'admin-api', { ADMIN_API_KEY: ADMIN_KEY, DATABASE_URL: CORE, DIRECTORY_URL: DIRECTORY, CONFIG_TOPIC: `${topic}-config` });
    procs.push(admin);
    await waitHttpReady(admin);
  });

  it('PUT / GET / DELETE /v1/admin/tenants/:id/salting and GET /v1/admin/hot-tenants', async () => {
    const t = tenant('admin');
    expect((await call('GET', `/v1/admin/tenants/${t}/salting`)).status).toBe(404);
    expect((await call('PUT', `/v1/admin/tenants/${t}/salting`, { buckets: 3 })).status).toBe(400);
    const put = await call('PUT', `/v1/admin/tenants/${t}/salting`, { buckets: 16, reason: 'launch day' });
    expect(put.status).toBe(200);
    expect(put.body).toMatchObject({ changed: true, hot_tenant: { tenant_id: t, buckets: 16, source: 'manual', reason: { note: 'launch day' } } });
    expect((await call('PUT', `/v1/admin/tenants/${t}/salting`, { buckets: 16, reason: 'launch day' })).body).toMatchObject({ changed: false, map_epoch: null });
    expect((await call('GET', `/v1/admin/tenants/${t}/salting`)).body).toMatchObject({ buckets: 16, source: 'manual', epoch: put.body.map_epoch });
    expect((await call('GET', '/v1/admin/hot-tenants')).body.hot_tenants).toContainEqual(expect.objectContaining({ tenant_id: t, buckets: 16 }));
    expect((await store.audit(10)).find((a) => a.epoch === put.body.map_epoch)).toMatchObject({ operator: 'it-admin', action: 'set_hot_tenant' });
    expect((await call('DELETE', `/v1/admin/tenants/${t}/salting`)).body).toMatchObject({ deleted: true });
    expect((await call('DELETE', `/v1/admin/tenants/${t}/salting`)).body).toMatchObject({ deleted: false, map_epoch: null });
  });
});

describe('the producer', () => {
  const apiKey = `salting-key-${randomUUID()}`;
  let t: string;

  beforeAll(async () => {
    t = tenant('hot');
    for (let i = 0; i < 2; i++) {
      const api = spawnApi({ KAFKA_TOPIC: topic, API_KEYS: `${apiKey}:${t}`, IDEM_KEY_PREFIX: `salt${i}${randomUUID().slice(0, 6)}`, DIRECTORY_URL: DIRECTORY, HOT_LIST_POLL_MS: '200', SERIALIZATION: 'json', USAGE_COUNTERS: 'false' });
      apis.push(api);
    }
    await Promise.all(apis.map((a) => waitApiReady(a)));
  });

  it('flagged hot (K=8): both nodes converge; events keyed tenant:bucket, uniform over the buckets, spread over partitions', async () => {
    const before = (await hotListOf(apis[0])).epoch;
    await hot.set(t, 8, 'manual', 'it');
    const ms = await converged(t, 8);
    expect((await hotListOf(apis[1])).epoch).toBeGreaterThan(before);

    const n = 800;
    const ids = Array.from({ length: n }, () => randomUUID());
    const statuses = await Promise.all(ids.map((id, i) => post(apis[i % 2], apiKey, id)));
    expect(statuses.every((s) => s === 202)).toBe(true);
    const recs = (await readTopic(topic, 20_000, (r) => r.filter((x) => x.key?.startsWith(`${t}:`)).length >= n)).filter((x) => x.key?.startsWith(`${t}:`));
    expect(recs).toHaveLength(n);

    // keys: tenant:bucket with bucket = murmur3(event_id) mod 8, and the salt headers
    const byId = new Map(recs.map((r) => [JSON.parse(r.value!.toString()).event_id as string, r]));
    for (const id of ids) {
      const r = byId.get(id)!;
      expect(r.key).toBe(`${t}:${saltBucket(id, 8)}`);
      expect(r.headers[HEADER_SALT]).toBe('8');
      expect(r.headers[HEADER_BUCKET]).toBe(String(saltBucket(id, 8)));
      expect(JSON.parse(r.value!.toString()).tenant_id).toBe(t);
    }
    // uniform over the 8 buckets: each within 35 % of the mean (n/8 = 100; binomial sd ~9.4)
    const perKey = new Map<string, number>();
    for (const r of recs) perKey.set(r.key!, (perKey.get(r.key!) ?? 0) + 1);
    expect(perKey.size).toBe(8);
    for (const c of perKey.values()) expect(Math.abs(c - n / 8)).toBeLessThan(0.35 * (n / 8));
    // a bucket key always maps to one partition (per-partition order and dedup per bucket hold)
    const keyPartitions = new Map<string, Set<number>>();
    for (const r of recs) keyPartitions.set(r.key!, (keyPartitions.get(r.key!) ?? new Set()).add(r.partition));
    for (const s of keyPartitions.values()) expect(s.size).toBe(1);
    // spread: the partitions used are exactly those of the 8 bucket keys (the partitioner hashes the keys, so two
    // buckets may share a partition: expected distinct ~ P(1 - (1 - 1/P)^K) = 5.25 for K = P = 8)
    const perPartition = new Map<number, number>();
    for (const r of recs) perPartition.set(r.partition, (perPartition.get(r.partition) ?? 0) + 1);
    const keyParts = new Set([...keyPartitions.values()].map((s) => [...s][0]));
    expect(new Set(perPartition.keys())).toEqual(keyParts);
    expect(perPartition.size).toBeGreaterThan(1);
    report.salted = {
      k: 8,
      partitions: PARTITIONS,
      events: n,
      converge_ms_two_nodes_poll_200ms: ms,
      
      per_bucket: Object.fromEntries([...perKey].sort()),
      per_partition: Object.fromEntries([...perPartition].sort((a, b) => a[0] - b[0])),
      distinct_partitions: perPartition.size,
      expected_distinct_partitions: +(PARTITIONS * (1 - (1 - 1 / PARTITIONS) ** 8)).toFixed(2),
      max_partition_share: +(Math.max(...perPartition.values()) / n).toFixed(3),
    };
  });

  it('a retry of the same event_id lands on the same key and partition', async () => {
    const id = randomUUID();
    expect(await post(apis[0], apiKey, id)).toBe(202);
    // a different node, an Idempotency-Key-less retry after the key expired would produce again: same bucket
    const r = await fetch(apis[1].url('/v1/events'), {
      method: 'POST',
      headers: { authorization: `Bearer ${apiKey}`, 'content-type': 'application/json', 'idempotency-key': `retry-${randomUUID()}` },
      body: JSON.stringify({ event_id: id.toUpperCase(), type: 'salting.test', occurred_at: new Date().toISOString(), schema_version: 1, payload: { v: 1 } }),
    });
    expect(r.status).toBe(202);
    const recs = (await readTopic(topic, 15_000, (rs) => rs.filter((x) => x.value && JSON.parse(x.value.toString()).event_id.toLowerCase() === id).length >= 2)).filter((x) => x.value && JSON.parse(x.value.toString()).event_id.toLowerCase() === id);
    expect(recs).toHaveLength(2);
    expect(recs[0].key).toBe(recs[1].key);
    expect(recs[0].partition).toBe(recs[1].partition);
  });

  it('unflagged: both nodes converge and the tenant is back on one key, one partition, no salt headers', async () => {
    await hot.unset(t, 'it');
    const ms = await converged(t, 0);
    const n = 100;
    const ids = Array.from({ length: n }, () => randomUUID());
    expect((await Promise.all(ids.map((id, i) => post(apis[i % 2], apiKey, id)))).every((s) => s === 202)).toBe(true);
    const want = new Set(ids);
    const recs = (await readTopic(topic, 15_000, (rs) => rs.filter((x) => x.value && want.has(JSON.parse(x.value.toString()).event_id)).length >= n)).filter((x) => x.value && want.has(JSON.parse(x.value.toString()).event_id));
    expect(recs).toHaveLength(n);
    expect(new Set(recs.map((r) => r.key))).toEqual(new Set([t]));
    expect(new Set(recs.map((r) => r.partition)).size).toBe(1);
    expect(recs.every((r) => r.headers[HEADER_SALT] === undefined)).toBe(true);
    report.unsalted = { converge_ms_two_nodes_poll_200ms: ms, events: n, partitions_used: 1 };
  });
});

describe('automatic detection', () => {
  const INTERVAL = 300;
  const cfg: HotDetectConfig = {
    enabled: true,
    intervalMs: INTERVAL,
    share: 0,
    partitionCapacityEps: 0,
    eventsPerS: 100,
    detectFor: 3,
    unsaltFor: 5,
    defaultBuckets: 8,
    rateSource: 'redis',
    prometheusUrl: '',
    promQuery: '',
    leaseMs: 2_000,
  };
  const day = () => new Date().toISOString().slice(0, 10).replaceAll('-', '');
  let redis: ReturnType<typeof createRedis>;
  let flood: NodeJS.Timeout | undefined;
  const detectors: HotDetector[] = [];

  beforeAll(async () => {
    redis = createRedis(redisConfigFromEnv({ REDIS_URL: TEST_REDIS_URL }), { profile: 'background', name: 'it-salting' });
    redis.on('error', () => undefined);
  });
  afterAll(async () => {
    clearInterval(flood);
    await Promise.all(detectors.map((d) => d.stop()));
    for (const t of tenants) await redis.del(`usage:{${t}}:${day()}`).catch(() => undefined);
    redis.disconnect();
  });

  /** Writes `eps` allowed events/s for tenant t into its usage counter (what ingest-api's UsageRecorder does). */
  function rate(t: string, eps: number) {
    clearInterval(flood);
    if (eps <= 0) return;
    flood = setInterval(() => void redis.hincrby(`usage:{${t}}:${day()}`, 'allowed', Math.round(eps / 10)), 100);
  }
  async function until(cond: () => Promise<boolean>, timeoutMs: number): Promise<number> {
    const t0 = Date.now();
    while (Date.now() - t0 < timeoutMs) {
      if (await cond()) return Date.now() - t0;
      await sleep(50);
    }
    throw new Error(`condition not met within ${timeoutMs} ms`);
  }

  it('one leader; salts a flooding tenant within HOT_DETECT_FOR intervals, keeps it between half and the threshold, unsalts below half', async () => {
    const t = tenant('flood');
    const mk = (owner: string) => {
      const d = new HotDetector(cfg, store, new RedisUsageRateSource(redis as any), owner, new HotDetectMetrics(new Registry()));
      detectors.push(d);
      return d;
    };
    const [a, b] = [mk(`it-a-${randomUUID().slice(0, 6)}`), mk(`it-b-${randomUUID().slice(0, 6)}`)];
    // the first tick of each: exactly one holds the lease (a stale lease from an earlier run expires within leaseMs)
    await until(async () => {
      await a.tick();
      await b.tick();
      return a.describe().leader !== b.describe().leader;
    }, 5_000);
    a.start();
    b.start();

    rate(t, 1_000); // 10 x the threshold
    const salted = await until(async () => (await hot.get(t))?.source === 'auto', 20 * INTERVAL);
    const row = (await hot.get(t))!;
    expect(row).toMatchObject({ buckets: 8, source: 'auto' });
    expect(row.reason).toMatchObject({ threshold_eps: 100, intervals: 3 });
    // first sample (no delta) + HOT_DETECT_FOR intervals, plus a tick of slack
    expect(salted).toBeLessThanOrEqual((cfg.detectFor + 2) * INTERVAL + 500);

    rate(t, 70); // between half (50) and the threshold (100): stays salted (hysteresis)
    await sleep((cfg.unsaltFor + 3) * INTERVAL);
    expect((await hot.get(t))?.source).toBe('auto');

    rate(t, 0);
    const unsalted = await until(async () => (await hot.get(t)) === null, 20 * INTERVAL);
    expect(unsalted).toBeGreaterThanOrEqual((cfg.unsaltFor - 1) * INTERVAL);

    const leader = [a, b].find((d) => d.describe().leader)!;
    expect(leader.describe().recent.map((r) => r.result)).toEqual(['unsalt', 'salt']);
    expect([a, b].filter((d) => d.describe().recent.length > 0)).toHaveLength(1);
    report.detection = {
      interval_ms: INTERVAL,
      threshold_eps: 100,
      detect_for: cfg.detectFor,
      unsalt_for: cfg.unsaltFor,
      flood_eps: 1_000,
      flood_to_salted_ms: salted,
      hysteresis_band_eps: 70,
      stop_to_unsalted_ms: unsalted,
    };
  });
});
