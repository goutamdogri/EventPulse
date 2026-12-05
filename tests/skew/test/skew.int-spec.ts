// Stage 6 (step 8, S6-F8): the skew rules on real traffic, evaluated by the real Prometheus.
//
// Two processes are scraped by the eventpulse-test job (env="test", prometheus-config.yml): an ingest-api on :18690
// and this test's own registry on :18691 (its shard router). The rule expressions are read from
// infra/compose/prometheus/rules/stage-6.yml, recording rules inlined, ranges shortened to WINDOW (src/prom.ts).
//
//   Kafka partitions: a flood tenant (half the traffic) next to 40 normal tenants on an 8-partition topic
//     - unsalted: KafkaPartitionSkewHigh's expression returns the flood's partition (skew > 2)
//     - salted (K = 32, hot list): skew < 2, the alert's expression is empty; HotTenantDetected names the tenant
//   Postgres shards: a heavy tenant (25 % of the routings) plus 12 light ones (6.25 % each), placed so s2 is hot
//     - ShardLoadSkewHigh's expression names s2 (skew 62.5 / 33.3 = 1.875)
//     - after the heavy tenant moves to s1 (a directory placement change, as a migration's flip makes it): skew
//       43.75 / 33.3 = 1.31, the expression is empty
import { randomUUID } from 'node:crypto';
import { mkdirSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import type { Server } from 'node:http';
import { dirname, resolve } from 'node:path';
import { Registry } from '@prometheus-io/client';
import { ConfigChangedSerde } from '@eventpulse/outbox';
import { RegistryClient } from '@eventpulse/schema';
import { HotTenants, ShardRouter, openDirectory } from '@eventpulse/shard-router';
import type { DirectoryStore } from '@eventpulse/shard-router';
import { spawnApi, waitApiReady } from '../../correctness/src/api-process.js';
import type { ApiProcess } from '../../correctness/src/api-process.js';
import { createTopicNamed, deleteTopic, sleep } from '../../../services/sink-clickhouse/test/process-helpers.js';
import { evalRule, loadRules, query, waitScraped } from '../src/prom.js';

const user = process.env.POSTGRES_USER;
const pass = process.env.POSTGRES_PASSWORD;
if (!user || !pass) throw new Error('POSTGRES_USER / POSTGRES_PASSWORD (infra/compose/.env)');
const cred = `${encodeURIComponent(user)}:${encodeURIComponent(pass)}`;
const DIRECTORY = `postgres://${cred}@localhost:6432/directory_test`;
const CORE = `postgres://${cred}@localhost:6432/eventpulse_test`;
const INGEST_PORT = 18690;
const TEST_PORT = 18691;
const WINDOW = '20s';
const PHASE_MS = 25_000; // longer than WINDOW: the evaluated window holds only this phase's traffic
const REPORT = resolve(import.meta.dirname, '../../../docs/generated/skew.json');
const round = (x: number | undefined, d = 3) => (x === undefined ? null : Math.round(x * 10 ** d) / 10 ** d);

const rules = loadRules();
const report: Record<string, unknown> = {
  caveat: 'Single machine: every Kafka broker, Postgres and Redis instance runs on one host (PRD section 2). Numbers show behaviour, not production capacity.',
  generated_at: new Date().toISOString(),
  window: WINDOW,
  note: 'Rule expressions from infra/compose/prometheus/rules/stage-6.yml, recording rules inlined, ranges shortened to the window; an alert "fires" when its expression returns the series (its `for` is not waited out).',
};

let serde: ConfigChangedSerde;
let store: DirectoryStore;

beforeAll(async () => {
  serde = new ConfigChangedSerde(new RegistryClient({ url: process.env.SCHEMA_REGISTRY_URL ?? 'http://localhost:8081', timeoutMs: 3_000 }));
  await serde.init();
  store = openDirectory({ url: DIRECTORY, name: 'it-skew', max: 3, encode: (e) => serde.encode(e), queryTimeoutMs: 3_000 });
});

afterAll(async () => {
  await store?.o.pool.end().catch(() => undefined);
  mkdirSync(dirname(REPORT), { recursive: true });
  writeFileSync(REPORT, `${JSON.stringify(report, null, 2)}\n`);
});

/** Run `worker` on `concurrency` loops until `ms` have passed. */
async function drive(ms: number, concurrency: number, worker: (i: number) => Promise<void>): Promise<number> {
  const until = Date.now() + ms;
  let n = 0;
  await Promise.all(
    Array.from({ length: concurrency }, async () => {
      while (Date.now() < until) await worker(n++);
    }),
  );
  return n;
}

describe('Kafka partition skew: a flood tenant, unsalted then salted', () => {
  const FLOOD = 'skew-flood';
  const normals = Array.from({ length: 40 }, (_, i) => `skew-normal-${i}`);
  const keyOf = (t: string) => `skew-key-${t}`;
  let topic: string;
  let api: ApiProcess;
  let hot: HotTenants;
  const statuses: Record<number, number> = {};

  const post = async (tenant: string) => {
    const r = await fetch(api.url('/v1/events'), {
      method: 'POST',
      headers: { authorization: `Bearer ${keyOf(tenant)}`, 'content-type': 'application/json' },
      body: JSON.stringify({ event_id: randomUUID(), type: 'skew.test', occurred_at: new Date().toISOString(), schema_version: 1, payload: { pad: 'x'.repeat(200) } }),
    });
    statuses[r.status] = (statuses[r.status] ?? 0) + 1;
  };
  // half the events from the flood tenant, the other half round-robin over the normal tenants
  const traffic = (i: number) => post(i % 2 === 0 ? FLOOD : normals[(i >> 1) % normals.length]);

  beforeAll(async () => {
    hot = new HotTenants(store);
    await hot.unset(FLOOD, 'it-skew').catch(() => undefined); // a leftover of an interrupted run
    topic = `skew-${randomUUID()}`;
    await createTopicNamed(topic, 8);
    const keys = [FLOOD, ...normals].map((t) => `${keyOf(t)}:${t}`).join(',');
    api = spawnApi(
      { KAFKA_TOPIC: topic, API_KEYS: keys, IDEM_KEY_PREFIX: `skew${randomUUID().slice(0, 6)}`, DIRECTORY_URL: DIRECTORY, HOT_LIST_POLL_MS: '200', SERIALIZATION: 'json', USAGE_COUNTERS: 'false', KAFKA_STATS_INTERVAL_MS: '1000' },
      { port: INGEST_PORT },
    );
    await waitApiReady(api);
    await waitScraped(INGEST_PORT);
  });

  afterAll(async () => {
    await api?.stop();
    await hot?.unset(FLOOD, 'it-skew').catch(() => undefined);
    if (topic) await deleteTopic(topic);
  });

  it('unsalted: the flood partition is over 2x the average; KafkaPartitionSkewHigh names it', async () => {
    const sent = await drive(PHASE_MS, 24, traffic);
    await sleep(3_000); // the last client statistics (1 s) and scrape (1 s)
    expect(statuses[202]).toBeGreaterThan(sent * 0.99);

    const rates = await evalRule(rules, 'ep:kafka_partition_bytes:rate5m', WINDOW, { topic });
    expect(rates).toHaveLength(8); // every partition, the idle ones at 0
    const total = rates.reduce((a, s) => a + s.value, 0);
    const top = rates.reduce((a, s) => (s.value > a.value ? s : a));
    expect(top.value / total).toBeGreaterThan(0.45); // the flood's half lands on one partition

    const [skew] = await evalRule(rules, 'ep:kafka_partition_bytes:skew', WINDOW, { topic });
    expect(skew.value).toBeGreaterThan(2);
    const alert = await evalRule(rules, 'KafkaPartitionSkewHigh', WINDOW, { topic });
    expect(alert.map((s) => s.labels.partition)).toEqual([top.labels.partition]);
    const [msgSkew] = await evalRule(rules, 'ep:kafka_partition_messages:skew', WINDOW, { topic });
    report.kafka_unsalted = {
      events: sent,
      bytes_per_s_by_partition: Object.fromEntries(rates.map((s) => [s.labels.partition, round(s.value, 0)])),
      bytes_skew: round(skew.value),
      messages_skew_broker_offsets: round(msgSkew?.value),
      alert_partition: alert[0]?.labels.partition ?? null,
    };
  });

  it('salted (K = 32): skew under 2, no KafkaPartitionSkewHigh; HotTenantDetected names the tenant', async () => {
    await hot.set(FLOOD, 32, 'manual', 'it-skew', { note: 'tests/skew' });
    for (let t0 = Date.now(); ; await sleep(100)) {
      const l = (await (await fetch(api.url('/debug/hot-list'))).json()) as { tenants: Record<string, number> };
      if (l.tenants[FLOOD] === 32) break;
      if (Date.now() - t0 > 10_000) throw new Error('ingest-api did not pick up the hot list');
    }
    const sent = await drive(PHASE_MS, 24, traffic);
    await sleep(3_000);

    const rates = await evalRule(rules, 'ep:kafka_partition_bytes:rate5m', WINDOW, { topic });
    const [skew] = await evalRule(rules, 'ep:kafka_partition_bytes:skew', WINDOW, { topic });
    expect(skew.value).toBeLessThan(2);
    expect(await evalRule(rules, 'KafkaPartitionSkewHigh', WINDOW, { topic })).toEqual([]);
    const hotAlert = await evalRule(rules, 'HotTenantDetected', WINDOW, { tenant: FLOOD });
    expect(hotAlert).toHaveLength(1);
    expect(hotAlert[0]).toMatchObject({ labels: { source: 'manual' }, value: 32 });
    report.kafka_salted_k32 = {
      events: sent,
      bytes_per_s_by_partition: Object.fromEntries(rates.map((s) => [s.labels.partition, round(s.value, 0)])),
      bytes_skew: round(skew.value),
      partitions_used: rates.filter((s) => s.value > 0).length,
    };
  });
});

describe('shard load skew: a heavy tenant, then moved', () => {
  const HEAVY = `skew-heavy-${randomUUID().slice(0, 8)}`;
  const light = Array.from({ length: 12 }, (_, i) => `skew-light-${i}-${randomUUID().slice(0, 6)}`);
  // s2: the heavy tenant + 6 light (25 + 37.5 = 62.5 %); s1: 3 light (18.75 %); s3: 3 light (18.75 %)
  const placement = new Map<string, string>([[HEAVY, 's2'], ...light.map((t, i): [string, string] => [t, i < 6 ? 's2' : i < 9 ? 's1' : 's3'])]);
  const registry = new Registry();
  let router: ShardRouter;
  let server: Server;

  // 4 of every 16 routings are the heavy tenant's (25 %), the 12 others one each (6.25 %)
  const pick = (i: number) => (i % 16 < 4 ? HEAVY : light[(i % 16) - 4]);
  const traffic = async (i: number) => {
    await router.withTenantTx(pick(i), (c) => c.query('SELECT 1'));
    await sleep(5); // keeps PgBouncer's test pools comfortable: ~ 1000 routings/s over 8 loops
  };

  beforeAll(async () => {
    for (const [t, s] of placement) await store.placeTenant(t, s, 'it-skew');
    router = new ShardRouter({ directory: store, service: 'it-skew', credentialsFrom: CORE, pollMs: 1_000, registry, poolMax: 4 });
    await router.start();
    server = createServer(async (_req, res) => {
      res.setHeader('content-type', registry.contentType);
      res.end(await registry.metrics());
    });
    await new Promise<void>((r) => server.listen(TEST_PORT, r));
    await waitScraped(TEST_PORT);
  });

  afterAll(async () => {
    await router?.stop();
    await new Promise((r) => server?.close(r));
    await store.change('it-skew', 'test_cleanup', { tenants: placement.size }, (tx) => tx.query('DELETE FROM tenant_placement WHERE tenant_id = ANY($1)', [[...placement.keys()]])).catch(() => undefined);
  });

  it('s2 hot: ShardLoadSkewHigh names it; ShardKeyBalancedLoadImbalanced follows the tenant-count skew', async () => {
    const n = await drive(PHASE_MS, 8, traffic);
    await sleep(2_000);
    const loads = await evalRule(rules, 'ep:shard_load:rate5m', WINDOW);
    const [skew] = await evalRule(rules, 'ep:shard_load:skew', WINDOW);
    expect(skew.value).toBeGreaterThan(1.7); // 1.875 expected
    expect(skew.value).toBeLessThan(2.05);
    const alert = await evalRule(rules, 'ShardLoadSkewHigh', WINDOW);
    expect(alert.map((s) => s.labels.shard)).toEqual(['s2']);

    // directory_test also holds the placements of every other suite: the tenant-count skew is what it is; the S11
    // alert must agree with it (fires when tenants are even, < 1.2)
    const [tenants] = await evalRule(rules, 'ep:shard_tenants:skew', WINDOW);
    const balanced = await evalRule(rules, 'ShardKeyBalancedLoadImbalanced', WINDOW);
    expect(balanced.map((s) => s.labels.shard)).toEqual(tenants.value < 1.2 ? ['s2'] : []);
    report.shards_before_move = {
      routings: n,
      routings_per_s_by_shard: Object.fromEntries(loads.map((s) => [s.labels.shard, round(s.value, 1)])),
      load_skew: round(skew.value),
      tenants_skew: round(tenants.value),
      shard_load_skew_high: alert.map((s) => s.labels.shard),
      shard_key_balanced_load_imbalanced: balanced.map((s) => s.labels.shard),
    };
    expect(loads.map((s) => s.labels.shard).sort()).toEqual(['s1', 's2', 's3']);
  });

  it('the heavy tenant moved to s1: skew ~1.31, no ShardLoadSkewHigh', async () => {
    // what a migration's flip does to the directory (this tenant has no rows to copy)
    const moved = await store.change('it-skew', 'test_move_tenant', { tenant_id: HEAVY, shard_id: 's1' }, (tx, epoch) =>
      tx.query("UPDATE tenant_placement SET shard_id = 's1', epoch = $2, updated_at = now() WHERE tenant_id = $1", [HEAVY, epoch]),
    );
    expect(moved.epoch).not.toBeNull();
    await router.refresh('manual');
    expect(router.shardFor(HEAVY).shardId).toBe('s1');

    const n = await drive(PHASE_MS, 8, traffic);
    await sleep(2_000);
    const loads = await evalRule(rules, 'ep:shard_load:rate5m', WINDOW);
    const [skew] = await evalRule(rules, 'ep:shard_load:skew', WINDOW);
    expect(skew.value).toBeLessThan(1.5); // 1.31 expected
    expect(await evalRule(rules, 'ShardLoadSkewHigh', WINDOW)).toEqual([]);
    const hottest = loads.reduce((a, s) => (s.value > a.value ? s : a));
    expect(hottest.labels.shard).toBe('s1');
    report.shards_after_move = {
      routings: n,
      routings_per_s_by_shard: Object.fromEntries(loads.map((s) => [s.labels.shard, round(s.value, 1)])),
      load_skew: round(skew.value),
      shard_load_skew_high: [],
    };

    // the router's other step 8 series: one map epoch in env="test", transaction durations per shard
    expect(await evalRule(rules, 'ep:router_epoch_skew', WINDOW)).toEqual([expect.objectContaining({ value: 0 })]);
    const tx = await query('sum by (shard) (rate(ep_shard_tx_duration_seconds_count{env="test"}[20s]))');
    expect(tx.map((s) => s.labels.shard).sort()).toEqual(['s1', 's2', 's3']);
  });
});
