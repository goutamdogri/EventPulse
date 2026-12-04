// S5-F1 (step 4): the per-tenant token bucket at ingest, with limits stored in Postgres (written by the admin API)
// and read through the tenant config cache.
//
//   admin-api PUT /limits --> tenant_limits + outbox --> config.changed --> ingest-api cfg cache --> limits middleware
//
// 1. rate 10/s, burst 20: a burst of 30 requests gives exactly 20 x 202 and 10 x 429 (Retry-After); after 1 s ~10 more
// 2. max_payload_bytes: 413 by Content-Length, before the body is read; within the limit 202
// 3. a limits change made through the admin API is enforced within CFG_INVALIDATION_TARGET_MS
// 4. S5-F3: the 429 contract (Retry-After + RateLimit-* headers, body with the limits); waiting Retry-After then
//    retrying succeeds; the admin usage endpoint shows the day's allowed / denied / payload counts
import { randomUUID } from 'node:crypto';
import { ADMIN_KEY, OutboxLane, recordMeasurement, waitHttpReady } from '../src/outbox.js';
import type { NodeProcess } from '../src/outbox.js';
import { createTopicNamed, deleteTopic, sleep } from '../../../services/sink-clickhouse/test/process-helpers.js';

const TARGET_MS = Number(process.env.CFG_INVALIDATION_TARGET_MS ?? 2_000);

const LIMITS = (rate: number, burst: number, maxPayload = 4_096) => ({
  rate_per_s: rate,
  burst,
  max_payload_bytes: maxPayload,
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

const ev = (pad = '') => ({ event_id: randomUUID(), type: 'ratelimit.e2e', occurred_at: new Date().toISOString(), schema_version: 1, payload: { pad } });

async function post(ingest: NodeProcess, key: string, body: object = ev()): Promise<{ status: number; retryAfter: string | null; headers: Headers; body: any }> {
  const r = await fetch(ingest.url('/v1/events'), {
    method: 'POST',
    headers: { authorization: `Bearer ${key}`, 'content-type': 'application/json' },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(15_000),
  });
  return { status: r.status, retryAfter: r.headers.get('retry-after'), headers: r.headers, body: await r.json().catch(() => null) };
}

const count = (rs: { status: number }[], s: number) => rs.filter((r) => r.status === s).length;

async function waitInvalidatorReady(ingest: NodeProcess, timeoutMs = 30_000) {
  const until = Date.now() + timeoutMs;
  while (Date.now() < until) {
    const s = await ingest.json('/debug/cache');
    if (s.invalidator?.ready && s.invalidator?.caughtUp) return;
    await sleep(200);
  }
  throw new Error(`invalidator not ready\n${ingest.log.join('')}`);
}

describe('per-tenant token bucket at ingest (S5-F1)', () => {
  let lane: OutboxLane;
  let eventsTopic: string;
  let admin: NodeProcess;
  let ingest: NodeProcess;
  let key: string;

  beforeAll(async () => {
    lane = await OutboxLane.create(3);
    eventsTopic = await createTopicNamed(`events-rl-${randomUUID()}`, 3);
    admin = lane.admin();
    lane.relay();
    await waitHttpReady(admin);
    expect((await adminCall(admin, 'PUT', `/v1/admin/tenants/${lane.tenant}/limits`, LIMITS(10, 20))).status).toBe(200);
    const created = await adminCall(admin, 'POST', `/v1/admin/tenants/${lane.tenant}/api-keys`, { label: 'rl-e2e' });
    expect(created.status).toBe(201);
    key = created.body.api_key;
    ingest = lane.ingest({ KAFKA_TOPIC: eventsTopic, RATE_LIMIT_ENABLED: 'true', CFG_INVAL_PROBE_MS: '200' });
    await waitHttpReady(ingest);
    await waitInvalidatorReady(ingest);
  }, 120_000);

  afterAll(async () => {
    await lane?.cleanup();
    if (eventsTopic) await deleteTopic(eventsTopic);
  });

  it('[G19.burst] rate 10, burst 20: a burst of 30 gives exactly 20 accepted, then ~10 more after 1 s', async () => {
    const t0 = Date.now();
    const first = await Promise.all(Array.from({ length: 30 }, () => post(ingest, key)));
    const burstMs = Date.now() - t0;
    // A refill is one token per 100 ms: a burst that took longer than that may legitimately see one more.
    const refilled = Math.floor(burstMs / 100);
    expect(count(first, 202)).toBeGreaterThanOrEqual(20);
    expect(count(first, 202)).toBeLessThanOrEqual(20 + refilled);
    expect(count(first, 202) + count(first, 429)).toBe(30);
    const denied = first.find((r) => r.status === 429)!;
    expect(denied.retryAfter).toBe('1');
    expect(denied.body).toMatchObject({ error: 'rate_limited' });
    expect(denied.body.retry_after_ms).toBeGreaterThan(0);
    expect(denied.body.retry_after_ms).toBeLessThanOrEqual(100);

    await sleep(1_000);
    const t1 = Date.now();
    const second = await Promise.all(Array.from({ length: 30 }, () => post(ingest, key)));
    const elapsed = Date.now() - t0;
    const secondAccepted = count(second, 202);
    expect(secondAccepted).toBeGreaterThanOrEqual(9);
    expect(secondAccepted).toBeLessThanOrEqual(12);
    // Over the whole run: never more than burst + rate x T.
    expect(count(first, 202) + secondAccepted).toBeLessThanOrEqual(20 + Math.ceil((10 * elapsed) / 1000));
    recordMeasurement('rate_limit_ingest_burst', { burst_ms: burstMs, first_accepted: count(first, 202), after_1s_ms: Date.now() - t1, second_accepted: secondAccepted, rate: 10, burst: 20 });

    const metrics = await (await fetch(ingest.url('/metrics'))).text();
    expect(metrics).toMatch(/ep_ingest_limit_check_duration_seconds_count\{outcome="rate_limited"\} [1-9]/);
  });

  it('max_payload_bytes from Postgres: 413 by Content-Length, smaller bodies pass', async () => {
    await sleep(2_100); // a full bucket again
    const big = await post(ingest, key, ev('x'.repeat(5_000)));
    expect(big.status).toBe(413);
    expect(big.body).toMatchObject({ error: 'payload_too_large', max_payload_bytes: 4_096 });
    expect((await post(ingest, key, ev('x'.repeat(3_000)))).status).toBe(202);
    const metrics = await (await fetch(ingest.url('/metrics'))).text();
    expect(metrics).toContain(`ep_ingest_payload_rejected_total{tenant="${lane.tenant}",by="header"} 1`);
  });

  it(`[G20.limits-change] a limits change through the admin API is enforced within ${TARGET_MS} ms`, async () => {
    // Drain the bucket (rate 10), then raise the limit: 5 accepted in a row is impossible at 10/s with an empty
    // bucket, so the first 5-in-a-row after the PUT is the new limit at work.
    let drained = false;
    for (let i = 0; i < 20 && !drained; i++) {
      const rs = await Promise.all(Array.from({ length: 40 }, () => post(ingest, key)));
      drained = count(rs, 429) > 0 && count(rs, 202) <= 3;
    }
    expect(drained).toBe(true);
    const put = await adminCall(admin, 'PUT', `/v1/admin/tenants/${lane.tenant}/limits`, LIMITS(1_000, 1_000));
    expect(put.status).toBe(200);
    const t0 = Date.now();
    let lag = Infinity;
    while (Date.now() - t0 < TARGET_MS * 5) {
      const rs = await Promise.all(Array.from({ length: 5 }, () => post(ingest, key)));
      if (count(rs, 202) === 5) {
        lag = Date.now() - t0;
        break;
      }
      await sleep(20);
    }
    // And lowering it back: burst 2, so a burst of 10 gets at most 2 (+1 for a refill during the burst).
    expect((await adminCall(admin, 'PUT', `/v1/admin/tenants/${lane.tenant}/limits`, LIMITS(1, 2))).status).toBe(200);
    const t1 = Date.now();
    let lagDown = Infinity;
    while (Date.now() - t1 < TARGET_MS * 5) {
      const rs = await Promise.all(Array.from({ length: 10 }, () => post(ingest, key)));
      if (count(rs, 202) <= 3) {
        lagDown = Date.now() - t1;
        break;
      }
      await sleep(20);
    }
    recordMeasurement('rate_limit_limits_change', { raise_lag_ms: lag, lower_lag_ms: lagDown, target_ms: TARGET_MS });
    expect(lag).toBeLessThan(TARGET_MS);
    expect(lagDown).toBeLessThan(TARGET_MS);
  });

  it('S5-F3: 429 with every header; waiting Retry-After then retrying succeeds; usage endpoint counts the day', async () => {
    expect((await adminCall(admin, 'PUT', `/v1/admin/tenants/${lane.tenant}/limits`, LIMITS(2, 4))).status).toBe(200);
    // Until a 429 shows the new limit (the previous test left rate 1, burst 2).
    const until = Date.now() + TARGET_MS * 5;
    let denied: Awaited<ReturnType<typeof post>> | undefined;
    while (!denied && Date.now() < until) {
      const rs = await Promise.all(Array.from({ length: 10 }, () => post(ingest, key)));
      denied = rs.find((r) => r.status === 429 && r.headers.get('ratelimit-limit') === '4');
      if (!denied) await sleep(50);
    }
    expect(denied).toBeDefined();
    const h = denied!.headers;
    expect(Number(h.get('retry-after'))).toBeGreaterThanOrEqual(1);
    expect(h.get('ratelimit-limit')).toBe('4');
    expect(h.get('ratelimit-remaining')).toBe('0');
    expect(Number(h.get('ratelimit-reset'))).toBeGreaterThanOrEqual(1);
    expect(h.get('ratelimit-policy')).toBe('4;w=2');
    expect(denied!.body).toMatchObject({ statusCode: 429, error: 'rate_limited', limit: { rate_per_s: 2, burst: 4 } });
    expect(denied!.body.retry_after_ms).toBeGreaterThan(0);
    expect(denied!.body.retry_after_ms).toBeLessThanOrEqual(500); // one token at 2/s

    // A client that honors Retry-After (whole seconds, rounded up) gets through.
    await sleep(Number(h.get('retry-after')) * 1_000);
    const retried = await post(ingest, key);
    expect(retried.status).toBe(202);
    expect(retried.headers.get('ratelimit-remaining')).not.toBeNull();

    // Usage: everything this file did today (UTC), flushed every 100 ms.
    await sleep(500);
    const today = new Date().toISOString().slice(0, 10);
    const u = await adminCall(admin, 'GET', `/v1/admin/tenants/${lane.tenant}/usage?from=${today}&to=${today}`);
    expect(u.status).toBe(200);
    expect(u.body.days).toHaveLength(1);
    expect(u.body.totals.denied).toBeGreaterThanOrEqual(10);
    expect(u.body.totals.allowed).toBeGreaterThanOrEqual(30);
    expect(u.body.totals.payload).toBe(1);
    const metrics = await (await fetch(ingest.url('/metrics'))).text();
    const m = (name: string) => Number(metrics.match(new RegExp(`^${name} (\\d+)`, 'm'))?.[1] ?? NaN);
    expect(m(`ep_ratelimit_denied_total{tenant="${lane.tenant}",reason="rate"}`)).toBe(u.body.totals.denied);
    expect(m(`ep_ratelimit_requests_total{tenant="${lane.tenant}",decision="allowed"}`)).toBe(u.body.totals.allowed);
    recordMeasurement('rate_limit_usage', { totals: u.body.totals });

    expect((await adminCall(admin, 'GET', `/v1/admin/tenants/${lane.tenant}/usage?from=2026-01-01&to=2026-12-31`)).status).toBe(400);
    expect((await adminCall(admin, 'GET', `/v1/admin/tenants/nobody_${randomUUID().slice(0, 6)}/usage`)).status).toBe(404);
  });
});
