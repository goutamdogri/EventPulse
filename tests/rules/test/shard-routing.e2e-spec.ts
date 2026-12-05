// Stage 6 (step 5c, S6-F5): every service routes a tenant to its shard. One tenant PINNED on each of s1, s2, s3 (the
// directory placement); for each of them, through the real services:
//   - ingest-api (AUTH_SOURCE=postgres): its API key is found through api_key_index (directory) and its shard; a
//     revoked key stops working; an unknown key is 401
//   - query-api (AUTH_SOURCE=postgres): the same key authenticates
//   - rule-engine: the tenant's rules are read from its shard, its transitions written there (the golden run)
//   - outbox-relay over every shard (RELAY_SOURCES=directory): the actions written on each shard are published
//   - notifier: the endpoint is read on the tenant's shard, the webhook is delivered (signed), action_log written there
//   - no row of a tenant on any shard other than its placement (every tenant table scanned on every shard)
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { parseEnv } from 'node:util';
import { hashKey } from '@eventpulse/tenant-auth';
import { ADMIN_KEY, spawnService, waitHttpReady } from '../../correctness/src/outbox.js';
import type { NodeProcess } from '../../correctness/src/outbox.js';
import { createTopicNamed, deleteTopic, sleep } from '../../../services/sink-clickhouse/test/process-helpers.js';
import { NotifierLane } from '../src/notifier-harness.js';
import { RulesLane, THRESHOLD_RULE, golden, interleave, produce, script } from '../src/harness.js';
import type { Row } from '../src/harness.js';

const SHARDS = ['s1', 's2', 's3'];
const TENANT_TABLES = ['tenants', 'tenant_config', 'tenant_limits', 'api_keys', 'rules', 'webhook_endpoints', 'alerts', 'alert_transitions', 'actions', 'action_log'];
const strip = (rs: Row[]) => rs.map(({ reason: _r, ...x }) => x);

describe('tenant routing through every service (S6-F5 step 5c)', () => {
  let l: NotifierLane;
  let eventsTopic: string;
  const procs: NodeProcess[] = [];
  const t: { tenant: string; shard: string; key: string; rules: { id: string; def: any }[]; endpoint: string; path: string }[] = [];

  beforeAll(async () => {
    l = await NotifierLane.create();
    const router = l.rules.lane.tenants.router;
    if (!router) throw new Error('needs the shard directory (DATABASE_URL through PgBouncer)');
    for (const shard of SHARDS) {
      const tenant = await l.rules.lane.addTenant(`route_${shard}_${randomUUID().slice(0, 6)}`, shard);
      const path = `/route-${shard}`;
      const endpoint = await l.endpoint(path, {}, tenant);
      const r = await l.rules.call('POST', '/rules', THRESHOLD_RULE(endpoint), tenant);
      if (r.status !== 201) throw new Error(`rule: ${r.status} ${JSON.stringify(r.body)}`);
      const k = await l.rules.call('POST', '/api-keys', { label: 'routing' }, tenant);
      if (k.status !== 201) throw new Error(`api key: ${k.status} ${JSON.stringify(k.body)}`);
      t.push({ tenant, shard, key: k.body.api_key, rules: [{ id: r.body.rule_id, def: r.body.definition ?? r.body }], endpoint, path });
    }
    eventsTopic = await createTopicNamed(`events-route-${randomUUID()}`, 3);
  }, 180_000);

  afterAll(async () => {
    await Promise.all(procs.map((p) => p.kill()));
    if (eventsTopic) await deleteTopic(eventsTopic);
    await l?.cleanup();
  });

  it('placements: one tenant on each shard; its rows only there', async () => {
    const tenants = l.rules.lane.tenants;
    for (const x of t) expect(tenants.router!.shardFor(x.tenant).shardId).toBe(x.shard);
    for (const x of t) {
      for (const shard of SHARDS) {
        const pool = tenants.router!.pool(shard, 'txn');
        for (const table of TENANT_TABLES) {
          const n = (await pool.query(`SELECT count(*)::int AS n FROM ${table} WHERE tenant_id = $1`, [x.tenant])).rows[0].n;
          if (shard !== x.shard) expect({ tenant: x.tenant, shard, table, n }).toEqual({ tenant: x.tenant, shard, table, n: 0 });
          else if (['tenants', 'rules', 'webhook_endpoints', 'api_keys'].includes(table)) expect(n).toBeGreaterThan(0);
        }
      }
    }
  });

  it('ingest-api and query-api: each shard\'s key authenticates (api_key_index -> shard), a revoked one stops', async () => {
    const ingest = l.rules.lane.ingest({ KAFKA_TOPIC: eventsTopic, AUTH_SOURCE: 'postgres', API_KEYS: '', AUTH_CACHE_TTL_MS: '0' });
    // query-api's own test settings (its ClickHouse user query_api and the test databases)
    const qenv = parseEnv(readFileSync(resolve(import.meta.dirname, '../../../services/query-api/.env.test'), 'utf8')) as Record<string, string>;
    const query = spawnService('query-api', 'query-api', { ...qenv, DATABASE_URL: process.env.DATABASE_URL!, AUTH_SOURCE: 'postgres', API_KEYS: '', AUTH_CACHE_TTL_MS: '0', CONFIG_TOPIC: l.rules.lane.topic, FRESHNESS_PROBE: 'false' });
    procs.push(query);
    await Promise.all([waitHttpReady(ingest, 60_000), waitHttpReady(query, 60_000)]);
    const ev = () => ({ event_id: randomUUID(), type: 'route.test', occurred_at: new Date().toISOString(), schema_version: 1, payload: {} });
    const post = (key: string) => fetch(ingest.url('/v1/events'), { method: 'POST', headers: { authorization: `Bearer ${key}`, 'content-type': 'application/json' }, body: JSON.stringify(ev()) });
    const get = (key: string) => fetch(query.url('/v1/aggregates?window=1m'), { headers: { authorization: `Bearer ${key}` } });
    for (const x of t) {
      expect([x.shard, (await post(x.key)).status]).toEqual([x.shard, 202]);
      expect([x.shard, (await get(x.key)).status]).not.toEqual([x.shard, 401]);
    }
    expect((await post(`unknown_${randomUUID()}`)).status).toBe(401);
    expect((await get(`unknown_${randomUUID()}`)).status).toBe(401);
    // revoke the s2 tenant's key: shard row + index; no cache (TTL 0): 401 at once on both APIs
    const s2 = t.find((x) => x.shard === 's2')!;
    const rv = await l.rules.call('DELETE', `/api-keys/${hashKey(s2.key)}`, undefined, s2.tenant);
    expect(rv.status).toBe(200);
    expect((await post(s2.key)).status).toBe(401);
    expect((await get(s2.key)).status).toBe(401);
    expect((await post(t.find((x) => x.shard === 's3')!.key)).status).toBe(202); // the others unaffected
    await ingest.stop();
    await query.stop();
  }, 180_000);

  it('rule-engine + relay over every shard + notifier: each tenant\'s golden transitions on its shard, its webhooks delivered', async () => {
    const tenants = t.map((x) => x.tenant);
    // the relay over every shard (directory mode) for the actions; the lane's own relay keeps the lane shard's lock
    const relay = spawnService('outbox-relay', 'outbox-relay', {
      DATABASE_URL: process.env.DATABASE_URL!,
      RELAY_SOURCES: 'directory',
      RELAY_TOPICS: l.rules.actionsTopic,
      RELAY_LOCK_KEY: String(l.rules.lane.lockKey),
      RELAY_POLL_MS: '50',
      RELAY_STANDBY_POLL_MS: '200',
      SHARD_MAP_POLL_MS: '500',
    });
    procs.push(relay);
    await waitHttpReady(relay);
    await produce(l.rules.topic, interleave(...tenants.map((x) => script(x))));
    // whole batches: with grace 0, a tick between two tenants' finals of one window (same watermark) would close it for
    // the second tenant before its final arrives; the routing is what this test is about, not the tick timing
    const engine = l.rules.engine(`route-${randomUUID().slice(0, 6)}`, { RULE_TENANTS: tenants.join(','), RULE_MAX_BATCH: '500' });
    const notifier = l.notifier(`route-${randomUUID().slice(0, 6)}`, { ACTIONS_TOPIC: l.rules.actionsTopic });
    await waitHttpReady(notifier, 60_000);
    const wants = t.map((x) => golden(x.rules));
    const until = Date.now() + 90_000;
    let got: Row[][] = [];
    while (Date.now() < until) {
      got = await Promise.all(t.map((x) => l.rules.transitionsOf(x.tenant)));
      if (got.every((g, i) => JSON.stringify(strip(g)) === JSON.stringify(strip(wants[i])))) break;
      await sleep(500);
    }
    for (let i = 0; i < t.length; i++) expect({ shard: t[i].shard, transitions: strip(got[i]) }).toEqual({ shard: t[i].shard, transitions: strip(wants[i]) });
    // one webhook per FIRING / RESOLVED, delivered and signed, per shard's tenant
    for (let i = 0; i < t.length; i++) {
      const expected = RulesLane.actionKeys(wants[i]).length;
      const deadline = Date.now() + 60_000;
      while (Date.now() < deadline && l.sim.stats(t[i].path).effective < expected) await sleep(300);
      expect({ shard: t[i].shard, ...l.sim.stats(t[i].path) }).toMatchObject({ shard: t[i].shard, effective: expected, signatureInvalid: 0 });
      const log = (await l.rules.lane.tenants.poolOf(t[i].tenant).query("SELECT count(*)::int AS n FROM action_log WHERE tenant_id = $1 AND status = 'delivered'", [t[i].tenant])).rows[0].n;
      expect({ shard: t[i].shard, delivered: log }).toEqual({ shard: t[i].shard, delivered: expected });
    }
    const stats = await (await fetch(relay.url('/debug/stats'))).json();
    expect(Object.keys(stats.sources)).toEqual(expect.arrayContaining(['directory', 's1', 's2', 's3']));
    await engine.stop();
    await notifier.stop();
  }, 300_000);
});
