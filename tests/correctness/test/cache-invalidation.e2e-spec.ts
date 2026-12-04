// S5-F5 (step 2b): tenant config and API keys through L1 + redis-cache + Postgres, invalidated by config.changed.
//
//   admin-api --tx--> outbox --relay--> lane topic --> ingest-api ConfigInvalidator --> cfg:{tenant} / key:{hash}
//
// 1. a limits change is served by ingest-api within CFG_INVALIDATION_TARGET_MS (default 2 s) of the admin's 200
// 2. a revoked API key is refused (401) within the same target
// 3. lost invalidation (CFG_INVALIDATION=off): the old config is served until the TTL, the new one by
//    ceil(CFG_TTL_MS x (1 + CFG_TTL_JITTER)): the staleness bound when a message is lost
// 4. hit ratio of a warm tenant, and penetration (one unknown key asked many times = one origin load)
// Measurements go to docs/generated/outbox-measurements.json (cache_invalidation_*).
import { randomUUID } from 'node:crypto';
import { ADMIN_KEY, OutboxLane, recordMeasurement, waitHttpReady } from '../src/outbox.js';
import type { NodeProcess } from '../src/outbox.js';
import { createTopicNamed, deleteTopic, sleep } from '../../../services/sink-clickhouse/test/process-helpers.js';

const TARGET_MS = Number(process.env.CFG_INVALIDATION_TARGET_MS ?? 2_000);

const LIMITS = (rate: number) => ({
  rate_per_s: rate,
  burst: Math.ceil(rate) * 2,
  max_payload_bytes: 65_536,
  max_inflight: 64,
  action_rate_per_min: 60,
  action_concurrency: 4,
  max_rules: 100,
});

async function adminCall(admin: NodeProcess, method: string, path: string, body?: unknown): Promise<{ status: number; body: any }> {
  const r = await fetch(admin.url(path), {
    method,
    headers: { authorization: `Bearer ${ADMIN_KEY}`, 'content-type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(15_000),
  });
  return { status: r.status, body: await r.json().catch(() => null) };
}

/** A schema-invalid event: 400 with a valid key (nothing is produced), 401 without one. Guards run before validation. */
async function probeKey(ingest: NodeProcess, key: string): Promise<number> {
  const r = await fetch(ingest.url('/v1/events'), {
    method: 'POST',
    headers: { authorization: `Bearer ${key}`, 'content-type': 'application/json', 'idempotency-key': randomUUID() },
    body: '{}',
  });
  await r.body?.cancel();
  return r.status;
}

async function servedRate(ingest: NodeProcess, tenant: string): Promise<number | null> {
  const r = await fetch(ingest.url(`/debug/tenant-config/${tenant}`));
  if (!r.ok) return null;
  return (await r.json()).limits.rate_per_s;
}

/** ms until `ok()` holds, polling every 20 ms; Infinity after `maxMs`. */
async function timeUntil(ok: () => Promise<boolean>, maxMs: number): Promise<number> {
  const t0 = Date.now();
  while (Date.now() - t0 < maxMs) {
    if (await ok()) return Date.now() - t0;
    await sleep(20);
  }
  return Infinity;
}

async function waitInvalidatorReady(ingest: NodeProcess, timeoutMs = 30_000) {
  const until = Date.now() + timeoutMs;
  while (Date.now() < until) {
    const s = await ingest.json('/debug/cache');
    if (s.invalidator?.ready && s.invalidator?.caughtUp) return;
    await sleep(200);
  }
  throw new Error(`invalidator not ready\n${ingest.log.join('')}`);
}

const pct = (xs: number[], p: number) => [...xs].sort((a, b) => a - b)[Math.min(xs.length - 1, Math.ceil((p / 100) * xs.length) - 1)];

describe('cache invalidation (S5-F5)', () => {
  let lane: OutboxLane;
  let eventsTopic: string;
  let admin: NodeProcess;

  beforeAll(async () => {
    lane = await OutboxLane.create(3);
    eventsTopic = await createTopicNamed(`events-cache-${randomUUID()}`, 1);
    admin = lane.admin();
    lane.relay();
    await waitHttpReady(admin);
  });

  afterAll(async () => {
    await lane?.cleanup();
    if (eventsTopic) await deleteTopic(eventsTopic);
  });

  it(`[G20.invalidation-lag] a limits change reaches ingest-api within ${TARGET_MS} ms`, async () => {
    const ingest = lane.ingest({ KAFKA_TOPIC: eventsTopic, CFG_INVAL_PROBE_MS: '200' });
    await waitHttpReady(ingest);
    await waitInvalidatorReady(ingest);

    const lags: number[] = [];
    for (let i = 1; i <= 8; i++) {
      const rate = 10 + i;
      expect(await servedRate(ingest, lane.tenant)).not.toBe(rate); // cached: the previous value
      const put = await adminCall(admin, 'PUT', `/v1/admin/tenants/${lane.tenant}/limits`, LIMITS(rate));
      expect(put.status).toBe(200);
      lags.push(await timeUntil(async () => (await servedRate(ingest, lane.tenant)) === rate, TARGET_MS * 5));
    }
    const s = await ingest.json('/debug/cache');
    recordMeasurement('cache_invalidation_limits', { changes: lags.length, lag_ms: lags, p50_ms: pct(lags, 50), max_ms: Math.max(...lags), target_ms: TARGET_MS, invalidator: s.invalidator.counts });
    expect(Math.max(...lags)).toBeLessThan(TARGET_MS);
    expect(s.invalidator.counts.limits_applied).toBeGreaterThanOrEqual(8);
  });

  it(`[G20.revoke] a revoked API key is refused within ${TARGET_MS} ms`, async () => {
    const ingest = lane.ingest({ KAFKA_TOPIC: eventsTopic, CFG_INVAL_PROBE_MS: '200' });
    await waitHttpReady(ingest);
    await waitInvalidatorReady(ingest);

    const lags: number[] = [];
    for (let i = 0; i < 3; i++) {
      const created = await adminCall(admin, 'POST', `/v1/admin/tenants/${lane.tenant}/api-keys`, { label: `cache-e2e-${i}` });
      expect(created.status).toBe(201);
      const key: string = created.body.api_key;
      expect(await probeKey(ingest, key)).toBe(400); // authenticated (and now cached), body refused
      expect(await probeKey(ingest, key)).toBe(400);
      const revoke = await adminCall(admin, 'DELETE', `/v1/admin/tenants/${lane.tenant}/api-keys/${created.body.key_hash}`);
      expect(revoke.status).toBe(200);
      lags.push(await timeUntil(async () => (await probeKey(ingest, key)) === 401, TARGET_MS * 5));
    }
    recordMeasurement('cache_invalidation_api_key_revoke', { revokes: lags.length, lag_ms: lags, max_ms: Math.max(...lags), target_ms: TARGET_MS });
    expect(Math.max(...lags)).toBeLessThan(TARGET_MS);
  });

  it('[G20.lost-invalidation] a lost invalidation is bounded by the TTL: ceil(CFG_TTL_MS x (1 + jitter))', async () => {
    const ttlMs = 3_000;
    const jitter = 0.2;
    const bound = Math.ceil(ttlMs * (1 + jitter));
    // No consumer and no L2 (another node's invalidation would delete L2 and shorten this node's L1 TTL).
    const ingest = lane.ingest({ KAFKA_TOPIC: eventsTopic, CFG_INVALIDATION: 'off', CACHE_L2: 'off', CFG_TTL_MS: String(ttlMs), CFG_TTL_JITTER: String(jitter), CACHE_MODE: 'singleflight' });
    await waitHttpReady(ingest);
    expect((await ingest.json('/debug/cache')).lostInvalidationBoundMs).toBe(bound);

    const before = await servedRate(ingest, lane.tenant); // cached now, TTL running
    const cachedAt = Date.now();
    const rate = 77;
    expect(before).not.toBe(rate);
    expect((await adminCall(admin, 'PUT', `/v1/admin/tenants/${lane.tenant}/limits`, LIMITS(rate))).status).toBe(200);

    let staleUntil = 0;
    const seen = await timeUntil(async () => {
      const r = await servedRate(ingest, lane.tenant);
      if (r !== rate) staleUntil = Date.now() - cachedAt;
      return r === rate;
    }, bound + 2_000);
    const freshAfterCache = Date.now() - cachedAt;
    recordMeasurement('cache_invalidation_lost', { ttl_ms: ttlMs, jitter, bound_ms: bound, stale_served_until_ms: staleUntil, fresh_after_ms: freshAfterCache, poll_ms: seen });
    expect(staleUntil).toBeGreaterThanOrEqual(ttlMs * (1 - jitter) - 200); // the old value really was served for ~the TTL
    expect(freshAfterCache).toBeLessThanOrEqual(bound + 300); // and never past the bound (+ poll / request slack)
  });

  it('hit ratio of a warm tenant, and penetration by unknown keys', async () => {
    const ingest = lane.ingest({ KAFKA_TOPIC: eventsTopic });
    await waitHttpReady(ingest);
    await servedRate(ingest, lane.tenant); // warm
    const c0 = (await ingest.json('/debug/cache')).caches.find((c: any) => c.name === 'cfg').counters;
    const n = 500;
    for (let i = 0; i < n; i++) await servedRate(ingest, lane.tenant);
    const c1 = (await ingest.json('/debug/cache')).caches.find((c: any) => c.name === 'cfg').counters;
    const d = (k: string) => (c1[k] ?? 0) - (c0[k] ?? 0);
    const hitRatio = d('l1_hit') / n;

    // Penetration: one unknown key asked 200 times, then 200 different unknown keys.
    const k0 = (await ingest.json('/debug/cache')).caches.find((c: any) => c.name === 'key').counters;
    const bad = `epk_${randomUUID()}`;
    for (let i = 0; i < 200; i++) expect(await probeKey(ingest, bad)).toBe(401);
    const k1 = (await ingest.json('/debug/cache')).caches.find((c: any) => c.name === 'key').counters;
    for (let i = 0; i < 200; i++) await probeKey(ingest, `epk_${randomUUID()}`);
    const k2 = (await ingest.json('/debug/cache')).caches.find((c: any) => c.name === 'key').counters;
    const loads = (a: any, b: any) => (b.origin_not_found ?? 0) - (a.origin_not_found ?? 0);

    recordMeasurement('cache_invalidation_hit_ratio', { requests: n, l1_hit_ratio: hitRatio, origin_loads: d('origin_found') + d('origin_not_found'), same_unknown_key_200x_origin_loads: loads(k0, k1), distinct_unknown_keys_200_origin_loads: loads(k1, k2) });
    expect(hitRatio).toBeGreaterThanOrEqual(0.99);
    expect(loads(k0, k1)).toBe(1); // negative caching
    expect(loads(k1, k2)).toBe(200); // every new random key costs one indexed lookup: rate limiting (step 4) bounds that
  });
});
