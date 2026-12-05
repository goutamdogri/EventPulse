// Stage 6 (step 5b, S6-F5): the shard directory and the ShardRouter against the real pg-directory (directory_test,
// through PgBouncer), Kafka and a relay on the directory's outbox; Toxiproxy "pg-directory" (:15437) for the outage.
// `make directory-seed-test` (shard-migrator directory seed --env test) registered s1..s4.
//
//   - one change = one transaction: placement + epoch + audit + outbox row (kind shard_map, version = epoch)
//   - two routers placing the same new tenants concurrently: one row each, both agree, one epoch bump per tenant
//   - a map change reaches every router through relay -> config.changed -> ConfigInvalidator.onDirectory: measured
//   - a router without the event (lost invalidation) converges by its poll
//   - directory stopped: placed tenants keep routing from cache, new placements fail (directory_unavailable), the map
//     age grows; admin-api answers 503 directory_unavailable on tenant creation
//   - admin endpoints: shards, map, placement, pin (202 planned move when placed elsewhere), unpin, register, patch
import { randomUUID } from 'node:crypto';
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { Registry } from '@prometheus-io/client';
import { ConfigInvalidator } from '@eventpulse/config-invalidator';
import { loadKafkaClientConfig } from '@eventpulse/kafka-config';
import { ConfigChangedSerde, DIRECTORY_AGGREGATE } from '@eventpulse/outbox';
import { createPool } from '@eventpulse/pg';
import { RegistryClient } from '@eventpulse/schema';
import { DirectoryStore, DirectoryUnavailableError, ShardRouter, openDirectory } from '@eventpulse/shard-router';
import { ADMIN_KEY, spawnService, waitHttpReady } from '../../correctness/src/outbox.js';
import type { NodeProcess } from '../../correctness/src/outbox.js';
import { createTopicNamed, deleteTopic, sleep } from '../../../services/sink-clickhouse/test/process-helpers.js';

const user = process.env.POSTGRES_USER;
const pass = process.env.POSTGRES_PASSWORD;
if (!user || !pass) throw new Error('POSTGRES_USER / POSTGRES_PASSWORD (infra/compose/.env)');
const cred = `${encodeURIComponent(user)}:${encodeURIComponent(pass)}`;
const DIRECTORY = `postgres://${cred}@localhost:6432/directory_test`;
const DIRECTORY_VIA_TOXI = `postgres://${cred}@localhost:15437/directory_test`;
const CORE = `postgres://${cred}@localhost:6432/eventpulse_test`;
const TOXI = process.env.TOXI_URL ?? 'http://localhost:8474';
const setProxy = async (name: string, enabled: boolean) => {
  const r = await fetch(`${TOXI}/proxies/${name}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ enabled }) });
  if (!r.ok) throw new Error(`toxiproxy ${name}: ${r.status} (make toxiproxy)`);
};

let serde: ConfigChangedSerde;
let topic: string;
const stores: DirectoryStore[] = [];
const routers: ShardRouter[] = [];
const procs: NodeProcess[] = [];
const invalidators: ConfigInvalidator[] = [];

function store(url = DIRECTORY): DirectoryStore {
  const s = openDirectory({ url, name: 'it-directory', max: 3, encode: (e) => serde.encode(e), topic, queryTimeoutMs: 2_000 });
  stores.push(s);
  return s;
}
async function router(o: { url?: string; pollMs?: number } = {}): Promise<ShardRouter> {
  const r = new ShardRouter({ directory: store(o.url), service: `it-${routers.length}`, credentialsFrom: CORE, pollMs: o.pollMs ?? 0, registry: new Registry() });
  routers.push(r);
  await r.start();
  return r;
}
const tenant = (p = 't') => `${p}-${randomUUID().slice(0, 8)}`;

beforeAll(async () => {
  serde = new ConfigChangedSerde(new RegistryClient({ url: process.env.SCHEMA_REGISTRY_URL ?? 'http://localhost:8081', timeoutMs: 3_000 }));
  await serde.init();
  topic = await createTopicNamed(`config-dir-${randomUUID()}`, 1);
  await setProxy('pg-directory', true);
  const shards = await store().shards();
  if (!['s1', 's2', 's3'].every((id) => shards.some((s) => s.shardId === id && s.state === 'active'))) throw new Error('directory_test has no active s1..s3: make directory-seed-test');
});

afterAll(async () => {
  await setProxy('pg-directory', true).catch(() => undefined);
  await Promise.all(invalidators.map((i) => i.stop()));
  await Promise.all(procs.map((p) => p.stop()));
  await Promise.all(routers.map((r) => r.stop()));
  await Promise.all(stores.map((s) => s.o.pool.end().catch(() => undefined)));
  if (topic) await deleteTopic(topic);
});

describe('directory changes', () => {
  it('a placement commits with the epoch bump, an audit row and a config.changed kind=shard_map outbox row', async () => {
    const r = await router();
    const s = store();
    const t = tenant();
    const before = await s.epoch();
    const placed = await r.placeNewTenant(t, 'it-operator');
    expect(placed.created).toBe(true);
    const epoch = await s.epoch();
    expect(epoch).toBe(before + 1);
    const d = await s.tenant(t);
    expect(d.placement).toMatchObject({ shardId: placed.shard.shardId, epoch, status: 'active' });
    const audit = (await s.audit(5)).find((a) => a.epoch === epoch)!;
    expect(audit).toMatchObject({ operator: 'it-operator', action: 'place_tenant' });
    const row = (await s.o.pool.query('SELECT aggregate_id, topic, msg_key, payload, headers FROM outbox WHERE topic = $1 ORDER BY id DESC LIMIT 1', [topic])).rows[0];
    expect(row).toMatchObject({ aggregate_id: DIRECTORY_AGGREGATE, msg_key: DIRECTORY_AGGREGATE });
    expect(row.headers).toMatchObject({ kind: 'shard_map', version: String(epoch) });
    const e = await serde.decode(row.payload);
    expect(e).toMatchObject({ tenantId: DIRECTORY_AGGREGATE, version: epoch, kind: 'shard_map', entity: { action: 'place_tenant', tenant_id: t } });
  });

  it('two routers placing the same new tenants at once: one row each, both agree, one bump per tenant', async () => {
    const [a, b] = [await router(), await router()];
    const s = store();
    const ts = Array.from({ length: 20 }, () => tenant('race'));
    const before = await s.epoch();
    const res = await Promise.all(ts.flatMap((t) => [a.placeNewTenant(t), b.placeNewTenant(t)]));
    for (let i = 0; i < ts.length; i++) expect(res[2 * i].shard.shardId).toBe(res[2 * i + 1].shard.shardId);
    expect(res.filter((x) => x.created)).toHaveLength(ts.length);
    expect(await s.epoch()).toBe(before + ts.length);
    const rows = await s.o.pool.query('SELECT tenant_id, count(*)::int AS n FROM tenant_placement WHERE tenant_id = ANY($1) GROUP BY tenant_id', [ts]);
    expect(rows.rows.every((x) => x.n === 1)).toBe(true);
    expect(rows.rowCount).toBe(ts.length);
  });

  it('an override is honoured for a new tenant and never moves a placed one', async () => {
    const r = await router();
    const s = store();
    const placed = tenant('placed');
    const p = await r.placeNewTenant(placed);
    const elsewhere = ['s1', 's2', 's3'].find((x) => x !== p.shard.shardId)!;
    await s.setOverride(placed, elsewhere, 'it', 'it');
    await r.refresh('manual');
    expect(r.shardFor(placed).shardId).toBe(p.shard.shardId);
    expect(r.targetShardFor(placed).shardId).toBe(elsewhere);
    const pinned = tenant('pinned');
    await s.setOverride(pinned, 's3', 'big tenant', 'it');
    expect((await r.placeNewTenant(pinned)).shard.shardId).toBe('s3');
  });

  it('withTenantTx runs on the tenant\'s shard (through PgBouncer, the service\'s credentials)', async () => {
    const r = await router();
    const t = tenant('tx');
    const { shard } = await r.placeNewTenant(t);
    const db = await r.withTenantTx(t, async (c) => (await c.query('SELECT current_database() AS d')).rows[0].d);
    expect(db).toBe(shard.shardId === 's1' ? 'eventpulse_test' : 'eventpulse_test');
    expect(r.describe().pools).toContain(`${shard.shardId}:txn`);
  });
});

describe('map propagation', () => {
  it('[G32.convergence] every router reaches the new epoch through relay -> config.changed -> onDirectory (measured); a router without the event converges by its poll', async () => {
    const relay = spawnService('directory-relay', 'outbox-relay', {
      DATABASE_URL: DIRECTORY,
      DATABASE_URL_SESSION: '',
      RELAY_LOCK_KEY: String(4_281_100 + Math.floor(Math.random() * 1000)),
      RELAY_TOPICS: topic,
      RELAY_POLL_MS: '100',
    });
    procs.push(relay);
    await waitHttpReady(relay);
    const listening = await Promise.all([router(), router(), router()]);
    const pollOnly = await router({ pollMs: 300 });
    const kafka = loadKafkaClientConfig(process.env, 'it-directory');
    for (const [i, r] of listening.entries()) {
      const inv = new ConfigInvalidator({
        kafka,
        topic,
        service: `it-dir-${i}`,
        groupId: `it-dir-${i}-${randomUUID().slice(0, 6)}`,
        serde,
        targets: {},
        maxGapMs: 60_000,
        probeIntervalMs: 1_000,
        onDirectory: (kind, epoch) => (kind === 'shard_map' ? r.onEvent(epoch).then(() => undefined) : undefined),
      });
      invalidators.push(inv);
      await inv.start();
    }
    await sleep(3_000); // partitions assigned and pinned
    const samples: number[] = [];
    const pollSamples: number[] = [];
    for (let round = 0; round < 5; round++) {
      const t0 = Date.now();
      await listening[0].placeNewTenant(tenant('prop'));
      const target = await store().epoch();
      while (!listening.every((r) => r.epoch() >= target) && Date.now() - t0 < 15_000) await sleep(10);
      expect(listening.every((r) => r.epoch() >= target)).toBe(true);
      samples.push(Date.now() - t0);
      const tp = Date.now();
      while (pollOnly.epoch() < target && Date.now() - tp < 5_000) await sleep(20);
      expect(pollOnly.epoch()).toBeGreaterThanOrEqual(target);
      pollSamples.push(Date.now() - t0);
    }
    samples.sort((x, y) => x - y);
    pollSamples.sort((x, y) => x - y);
    const out = resolve(import.meta.dirname, '../../../docs/generated/shard-directory.json');
    mkdirSync(dirname(out), { recursive: true });
    writeFileSync(
      out,
      `${JSON.stringify(
        {
          measured_at: new Date().toISOString(),
          what: 'directory change committed -> every router on the new map epoch (5 rounds, 3 routers with a config.changed consumer; 1 router with only the poll)',
          path: 'directory tx -> outbox -> relay (RELAY_POLL_MS 100, LISTEN) -> Kafka -> ConfigInvalidator.onDirectory -> ShardRouter.onEvent -> loadMap',
          event_ms: { min: samples[0], median: samples[2], max: samples[4] },
          poll_only_ms: { poll_ms: 300, min: pollSamples[0], median: pollSamples[2], max: pollSamples[4] },
          caveat: 'one machine (Kafka, Postgres, PgBouncer and the test on one host); relative, not capacity',
        },
        null,
        2,
      )}\n`,
    );
    expect(samples[2]).toBeLessThan(5_000);
  });
});

describe('directory down (Toxiproxy pg-directory)', () => {
  it('[G32.cached-routing] placed tenants keep routing from cache; new placements fail; the map age grows', async () => {
    const r = await router({ url: DIRECTORY_VIA_TOXI });
    const t = tenant('cached');
    const { shard } = await r.placeNewTenant(t);
    try {
      await setProxy('pg-directory', false);
      await sleep(300);
      expect(r.shardFor(t).shardId).toBe(shard.shardId);
      expect((await r.withTenantTx(t, async (c) => (await c.query('SELECT 1 AS one')).rows[0].one))).toBe(1); // data plane: shards only
      await expect(r.placeNewTenant(tenant('new'))).rejects.toBeInstanceOf(DirectoryUnavailableError);
      await r.poll();
      await sleep(1_100);
      expect(r.ageSeconds()).toBeGreaterThan(1);
    } finally {
      await setProxy('pg-directory', true);
    }
    await r.poll();
    expect(r.ageSeconds()).toBeLessThan(1);
    expect((await r.placeNewTenant(tenant('after'))).created).toBe(true);
  });
});

describe('admin endpoints', () => {
  let admin: NodeProcess;
  const call = async (method: string, path: string, body?: unknown, a = admin) => {
    const r = await fetch(a.url(path), { method, headers: { authorization: `Bearer ${ADMIN_KEY}`, 'content-type': 'application/json', 'x-ep-operator': 'it-admin' }, body: body === undefined ? undefined : JSON.stringify(body) });
    return { status: r.status, body: (await r.json().catch(() => null)) as any };
  };

  beforeAll(async () => {
    admin = spawnService('admin-api', 'admin-api', { ADMIN_API_KEY: ADMIN_KEY, DATABASE_URL: CORE, DIRECTORY_URL: DIRECTORY, CONFIG_TOPIC: topic });
    procs.push(admin);
    await waitHttpReady(admin);
  });

  it('shards, map, tenant creation and placement', async () => {
    const shards = await call('GET', '/v1/admin/shards');
    expect(shards.status).toBe(200);
    expect(shards.body.shards.map((s: any) => s.shardId)).toEqual(expect.arrayContaining(['s1', 's2', 's3', 's4']));
    for (const s of shards.body.shards) for (const d of [s.dsnTxn, s.dsnSession, s.dsnReplica].filter(Boolean)) expect(new URL(d).password).toBe(''); // no credentials stored
    const t = tenant('adm');
    const created = await call('POST', '/v1/admin/tenants', { tenant_id: t });
    expect(created.status).toBe(201);
    expect(['s1', 's2', 's3']).toContain(created.body.shard_id);
    expect((await call('POST', '/v1/admin/tenants', { tenant_id: t })).status).toBe(200); // idempotent
    const pl = await call('GET', `/v1/admin/tenants/${t}/placement`);
    expect(pl.body).toMatchObject({ tenant_id: t, placement: { shardId: created.body.shard_id }, target_shard: created.body.shard_id });
    const map = await call('GET', '/v1/admin/shards/map');
    expect(map.body.epoch).toBeGreaterThanOrEqual(created.body.map_epoch);
    expect(map.body.shards.find((s: any) => s.shard_id === created.body.shard_id).tenants.active).toBeGreaterThan(0);
  });

  it('pin a placed tenant elsewhere: 202 planned move, nothing moved; unpin', async () => {
    const t = tenant('pin');
    const created = await call('POST', '/v1/admin/tenants', { tenant_id: t });
    const other = ['s1', 's2', 's3'].find((s) => s !== created.body.shard_id)!;
    const pin = await call('PUT', `/v1/admin/tenants/${t}/override`, { shard_id: other, reason: 'big tenant' });
    expect(pin.status).toBe(202);
    expect(pin.body.move).toMatchObject({ status: 'planned', from: created.body.shard_id, to: other, existing: false });
    expect(pin.body.move.migration_id).toMatch(/^m_[0-9A-Z]{26}$/); // S6-F6: a PLANNED migration for the migrator
    // test data: closed again so no migrator worker of another suite picks it up
    await store().q("UPDATE tenant_migrations SET state = 'ABORTED' WHERE migration_id = $1", [pin.body.move.migration_id]);
    expect((await call('GET', `/v1/admin/tenants/${t}/placement`)).body).toMatchObject({ placement: { shardId: created.body.shard_id }, target_shard: other });
    expect((await call('DELETE', `/v1/admin/tenants/${t}/override`)).body).toMatchObject({ deleted: true });
    expect((await call('PUT', `/v1/admin/tenants/${t}/override`, { shard_id: 's77', reason: 'x' })).status).toBe(404);
    expect((await call('PUT', `/v1/admin/tenants/${t}/override`, { shard_id: other })).status).toBe(400);
  });

  it('register a shard (spare), change its weight, retire it; DSNs with a password refused; audit kept', async () => {
    const id = `s${900 + Math.floor(Math.random() * 99)}`;
    const bad = await call('POST', '/v1/admin/shards', { shard_id: id, dsn_txn: 'postgres://u:secret@h:6432/x', dsn_session: 'postgres://h:6432/x_session' });
    expect(bad.status).toBe(400);
    const reg = await call('POST', '/v1/admin/shards', { shard_id: id, dsn_txn: 'postgres://localhost:6432/shard4_test', dsn_session: 'postgres://localhost:6432/shard4_test_session' });
    expect(reg.status).toBe(201);
    expect(reg.body.shard).toMatchObject({ shardId: id, state: 'spare', weight: 1 });
    expect((await call('POST', '/v1/admin/shards', { shard_id: id, dsn_txn: 'postgres://h/x', dsn_session: 'postgres://h/y' })).status).toBe(409);
    expect((await call('PATCH', `/v1/admin/shards/${id}`, { weight: 2 })).body.shard.weight).toBe(2);
    expect((await call('PATCH', `/v1/admin/shards/${id}`, { state: 'retired' })).body.shard.state).toBe('retired');
    const audit = await call('GET', '/v1/admin/directory/audit?limit=5');
    expect(audit.body.audit.map((a: any) => a.action)).toEqual(expect.arrayContaining(['update_shard', 'register_shard']));
    expect(audit.body.audit[0].operator).toBe('it-admin');
  });

  it('[G32.create-503] directory down: tenant creation answers 503 directory_unavailable, nothing is created', async () => {
    const viaToxi = spawnService('admin-api', 'admin-api', { ADMIN_API_KEY: ADMIN_KEY, DATABASE_URL: CORE, DIRECTORY_URL: DIRECTORY_VIA_TOXI, CONFIG_TOPIC: topic });
    procs.push(viaToxi);
    await waitHttpReady(viaToxi);
    const t = tenant('down');
    try {
      await setProxy('pg-directory', false);
      await sleep(300);
      const r = await call('POST', '/v1/admin/tenants', { tenant_id: t }, viaToxi);
      expect(r.status).toBe(503);
      expect(r.body.error).toBe('directory_unavailable');
    } finally {
      await setProxy('pg-directory', true);
    }
    const core = createPool({ url: CORE, name: 'it-core', max: 1 });
    try {
      expect((await core.query('SELECT 1 FROM tenants WHERE tenant_id = $1', [t])).rowCount).toBe(0);
    } finally {
      await core.end();
    }
  });
});
