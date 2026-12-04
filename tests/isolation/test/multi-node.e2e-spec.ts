// S5-F1 (step 4): one tenant's bucket is shared by every ingest node, because its state lives only in Redis.
//
// 3 ingest-api nodes (AUTH_SOURCE=postgres, limits from the admin API), one tenant at rate 100/s, burst 100. A client
// offers 500/s for MULTI_NODE_SECONDS (default 20) round-robin across the nodes (open loop: the send schedule does not
// wait for responses).
//
// - direct mode (one token_bucket.lua call per request): the aggregate admitted rate after the burst is 100/s +-5 %.
// - lease mode (LEASE_SIZE 10): admitted <= burst + rate x T + nodes x LEASE_SIZE (ADR 0015), and not far below it.
//
// Measurements go to docs/generated/outbox-measurements.json (rate_limit_multi_node_*).
import { randomUUID } from 'node:crypto';
import { ADMIN_KEY, OutboxLane, metricValue, recordMeasurement, waitHttpReady } from '../../correctness/src/outbox.js';
import type { NodeProcess } from '../../correctness/src/outbox.js';
import { createTopicNamed, deleteTopic, sleep } from '../../../services/sink-clickhouse/test/process-helpers.js';

const NODES = 3;
const RATE = 100;
const BURST = 100;
const OFFERED = 500;
const SECONDS = Number(process.env.MULTI_NODE_SECONDS ?? 20);
const LEASE_SIZE = 10;

async function adminCall(admin: NodeProcess, method: string, path: string, body?: unknown): Promise<{ status: number; body: any }> {
  const r = await fetch(admin.url(path), {
    method,
    headers: { authorization: `Bearer ${ADMIN_KEY}`, 'content-type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(15_000),
  });
  return { status: r.status, body: await r.json().catch(() => null) };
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

interface RunResult {
  sent: number;
  accepted: number;
  denied: number;
  other: Record<string, number>;
  perNode: number[];
  /** From the first send to the last send, seconds: the interval the bucket saw (time comes from Redis). */
  seconds: number;
  scheduleLagMs: number;
}

/** Open loop: OFFERED requests/s, round-robin over the nodes, for SECONDS. */
async function offer(nodes: NodeProcess[], key: string): Promise<RunResult> {
  const r: RunResult = { sent: 0, accepted: 0, denied: 0, other: {}, perNode: nodes.map(() => 0), seconds: 0, scheduleLagMs: 0 };
  const inflight: Promise<void>[] = [];
  const t0 = performance.now();
  let lastSend = t0;
  const total = OFFERED * SECONDS;
  while (r.sent < total) {
    const due = Math.min(total, Math.floor(((performance.now() - t0) / 1000) * OFFERED) + 1);
    while (r.sent < due) {
      const n = r.sent++ % nodes.length;
      lastSend = performance.now();
      inflight.push(
        fetch(nodes[n].url('/v1/events'), {
          method: 'POST',
          headers: { authorization: `Bearer ${key}`, 'content-type': 'application/json' },
          body: JSON.stringify({ event_id: randomUUID(), type: 'multinode.e2e', occurred_at: new Date().toISOString(), schema_version: 1, payload: { n } }),
          signal: AbortSignal.timeout(15_000),
        }).then(
          async (res) => {
            await res.body?.cancel();
            if (res.status === 202) {
              r.accepted++;
              r.perNode[n]++;
            } else if (res.status === 429) r.denied++;
            else r.other[res.status] = (r.other[res.status] ?? 0) + 1;
          },
          () => {
            r.other.network_error = (r.other.network_error ?? 0) + 1;
          },
        ),
      );
    }
    const next = t0 + (r.sent / OFFERED) * 1000;
    r.scheduleLagMs = Math.max(r.scheduleLagMs, performance.now() - next);
    await sleep(Math.max(1, next - performance.now()));
  }
  await Promise.all(inflight);
  r.seconds = (lastSend - t0) / 1000;
  return r;
}

describe(`multi-node rate limiting: ${NODES} ingest nodes, one tenant at ${RATE}/s burst ${BURST}, ${OFFERED}/s offered (S5-F1)`, () => {
  let lane: OutboxLane;
  let eventsTopic: string;
  let admin: NodeProcess;
  let key: string;

  beforeAll(async () => {
    lane = await OutboxLane.create(3);
    eventsTopic = await createTopicNamed(`events-mn-${randomUUID()}`, 6);
    admin = lane.admin();
    lane.relay();
    await waitHttpReady(admin);
    const limits = { rate_per_s: RATE, burst: BURST, max_payload_bytes: 4_096, max_inflight: 256, action_rate_per_min: 60, action_concurrency: 4, max_rules: 100 };
    expect((await adminCall(admin, 'PUT', `/v1/admin/tenants/${lane.tenant}/limits`, limits)).status).toBe(200);
    const created = await adminCall(admin, 'POST', `/v1/admin/tenants/${lane.tenant}/api-keys`, { label: 'multi-node' });
    expect(created.status).toBe(201);
    key = created.body.api_key;
  }, 120_000);

  afterAll(async () => {
    await lane?.cleanup();
    if (eventsTopic) await deleteTopic(eventsTopic);
  });

  async function startNodes(env: Record<string, string>): Promise<NodeProcess[]> {
    const nodes = Array.from({ length: NODES }, () => lane.ingest({ KAFKA_TOPIC: eventsTopic, RATE_LIMIT_ENABLED: 'true', ...env }));
    for (const n of nodes) {
      await waitHttpReady(n);
      await waitInvalidatorReady(n);
    }
    // Warm the config caches (one request each), then let the bucket refill completely before the run.
    for (const n of nodes) await fetch(n.url('/v1/events'), { method: 'POST', headers: { authorization: `Bearer ${key}`, 'content-type': 'application/json' }, body: '{}' });
    await sleep(Math.ceil((BURST / RATE) * 1000) + 500);
    return nodes;
  }

  it(`[G19.multi-node-direct] direct: the aggregate admitted rate is ${RATE}/s +-5 % (after the burst)`, async () => {
    const nodes = await startNodes({ LIMITER_MODE: 'direct' });
    const r = await offer(nodes, key);
    const sustained = (r.accepted - BURST) / r.seconds;
    recordMeasurement('rate_limit_multi_node_direct', { nodes: NODES, rate: RATE, burst: BURST, offered_per_s: OFFERED, ...r, sustained_per_s: Number(sustained.toFixed(2)) });
    for (const n of nodes) await n.stop();
    expect(r.other).toEqual({});
    expect(r.scheduleLagMs).toBeLessThan(500);
    expect(sustained).toBeGreaterThanOrEqual(RATE * 0.95);
    expect(sustained).toBeLessThanOrEqual(RATE * 1.05);
    // Every node admitted its share: the bucket is shared, not split.
    for (const a of r.perNode) expect(a).toBeGreaterThan((r.accepted / NODES) * 0.8);
  });

  it(`[G19.multi-node-lease] lease (LEASE_SIZE ${LEASE_SIZE}): admitted within burst + rate x T + nodes x LEASE_SIZE`, async () => {
    const nodes = await startNodes({ LIMITER_MODE: 'lease', LEASE_SIZE: String(LEASE_SIZE) });
    const r = await offer(nodes, key);
    const ideal = BURST + RATE * r.seconds;
    const bound = ideal + NODES * LEASE_SIZE;
    const leaseCalls = (await Promise.all(nodes.map((n) => metricValue(n, 'ep_ratelimit_lease_requests_total')))).reduce((a, b) => a + b, 0);
    recordMeasurement('rate_limit_multi_node_lease', { nodes: NODES, rate: RATE, burst: BURST, lease_size: LEASE_SIZE, offered_per_s: OFFERED, ...r, ideal: Math.round(ideal), bound: Math.round(bound), lease_calls: leaseCalls, admitted_per_lease_call: Number((r.accepted / leaseCalls).toFixed(2)) });
    for (const n of nodes) await n.stop();
    expect(r.other).toEqual({});
    expect(r.scheduleLagMs).toBeLessThan(500);
    // + rate x 50 ms: requests in flight after the last send are decided up to their latency later.
    expect(r.accepted).toBeLessThanOrEqual(bound + RATE * 0.05);
    // Under-admission: tokens a node held when its lease expired are lost; at saturation that is small.
    expect(r.accepted).toBeGreaterThanOrEqual(ideal * 0.95);
    expect(leaseCalls).toBeLessThan(r.accepted); // fewer Redis calls than admitted requests
  });
});
