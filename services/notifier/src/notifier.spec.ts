// The notifier's logic against a real HTTP receiver (tools/webhook-sim, in process), with Postgres replaced by an
// in-memory store: classification, timeouts, response cap, retries, Retry-After, dedup, dlq, 410 -> disable.

import { CacheAside } from '@eventpulse/cache';
import { FaultInjector } from '@eventpulse/fault-injector';
import { startSim } from '@eventpulse/webhook-sim';
import type { Sim } from '@eventpulse/webhook-sim';
import type { ActionRecord } from './body.js';
import { eventType, webhookBody } from './body.js';
import { classify, parseRetryAfter } from './classify.js';
import { loadConfig } from './config.js';
import { Deliverer } from './deliver.js';
import { NotifierMetrics } from './metrics.js';
import { Notifier } from './notifier.js';
import type { EndpointRow, NotifierStore } from './store.js';



class MemStore {
  log = new Map<string, { status: string; attempts: number; code: number | null; error: string | null }>();
  endpoints = new Map<string, EndpointRow>();
  disabled: string[] = [];
  async beginAttempt(a: ActionRecord) {
    const r = this.log.get(a.idempotency_key);
    if (r?.status === 'delivered') return null;
    const n = { status: 'delivering', attempts: (r?.attempts ?? 0) + 1, code: r?.code ?? null, error: r?.error ?? null };
    this.log.set(a.idempotency_key, n);
    return n.attempts;
  }
  async markDelivered(a: ActionRecord, code: number) {
    Object.assign(this.log.get(a.idempotency_key)!, { status: 'delivered', code });
  }
  async markFailed(a: ActionRecord, code: number | null, error: string) {
    Object.assign(this.log.get(a.idempotency_key)!, { status: 'failed', code, error });
  }
  async markDlq(a: ActionRecord, reason: string) {
    this.log.set(a.idempotency_key, { status: 'dlq', attempts: this.log.get(a.idempotency_key)?.attempts ?? 0, code: null, error: reason });
  }
  async loadEndpoint(id: string) {
    return this.endpoints.get(id) ?? null;
  }
  async disableEndpoint(id: string) {
    const e = this.endpoints.get(id);
    if (!e || !e.enabled) return false;
    e.enabled = false;
    e.version++;
    this.disabled.push(id);
    return true;
  }
}

let sim: Sim;
let store: MemStore;
let n: Notifier;
let sleeps: number[];

const action = (key: string, endpoint = 'e_A', over: Partial<ActionRecord> = {}): ActionRecord => ({
  action_id: `a_${key}`, idempotency_key: key, kind: 'alert', tenant_id: 't1', rule_id: 'r_1', rule_version: 1, alert_id: 'r_1:0', transition: 'FIRING', seq: 2, severity: 'critical',
  endpoint_id: endpoint, window: { start: 0, end: 60_000 }, value: 150, threshold: 100, reason: null, suppressed: 0, created_at: Date.now() - 1_000, ...over,
});

function setup(env: Record<string, string> = {}) {
  store = new MemStore();
  sleeps = [];
  const cfg = loadConfig({ DATABASE_URL: 'postgres://x', WEBHOOK_MAX_RESPONSE_BYTES: '1024', NOTIFIER_INPROCESS_RETRIES: '3', ENDPOINT_GONE_DISABLE: '2', ...env });
  const endpoints = new CacheAside<EndpointRow>({ name: 'ep', l1: { maxEntries: 100, ttlMs: 60_000 }, ttlMs: 60_000, jitter: 0, negativeTtlMs: 1_000, staleMaxAgeMs: 0, refreshAhead: false, singleFlight: true, crossNodeLease: false, originConcurrency: 4, originQueueTimeoutMs: 1_000, originTimeoutMs: 1_000, staleRetryMs: 1_000, load: async (id) => {
    const r = await store.loadEndpoint(id);
    return r ? { value: { ...r }, version: r.version } : null;
  } });
  n = new Notifier(cfg, { store: store as unknown as NotifierStore, metrics: new NotifierMetrics(), faults: new FaultInjector({ enabled: false, crashes: [], errors: [] } as any), serde: null as any, configSerde: null, deliverer: new Deliverer(cfg.connectTimeoutMs, cfg.maxResponseBytes), endpoints, log: () => undefined, sleep: async (ms) => void sleeps.push(ms), random: () => 0.5 });
  return n;
}

const endpoint = (id: string, path: string, over: Partial<EndpointRow> = {}): EndpointRow => ({ endpoint_id: id, tenant_id: 't1', url: sim.url(path), enabled: true, deleted: false, timeout_ms: 1_000, max_concurrency: 2, version: 1, ...over });

beforeEach(async () => {
  sim = await startSim();
  setup();
});
afterEach(async () => {
  await n.stop();
  await sim.close();
});

describe('classify / body (S5-F8, 9b)', () => {
  it('2xx success; 408 / 429 / 5xx / errors transient; 3xx, 4xx permanent; 410 gone; Retry-After', () => {
    expect(classify({ status: 204, durationMs: 1 })).toEqual({ kind: 'success' });
    expect(classify({ status: 503, retryAfter: '7', durationMs: 1 })).toEqual({ kind: 'transient', reason: 'http_503', retryAfterMs: 7_000 });
    expect(classify({ status: 429, durationMs: 1 })).toMatchObject({ kind: 'transient', retryAfterMs: undefined });
    expect(classify({ status: 408, durationMs: 1 }).kind).toBe('transient');
    expect(classify({ error: 'timeout', durationMs: 1 })).toEqual({ kind: 'transient', reason: 'timeout' });
    expect(classify({ status: 302, durationMs: 1 })).toEqual({ kind: 'permanent', reason: 'redirect_not_followed' });
    expect(classify({ status: 400, durationMs: 1 })).toEqual({ kind: 'permanent', reason: 'http_400' });
    expect(classify({ status: 410, durationMs: 1 })).toEqual({ kind: 'permanent', reason: 'http_410', gone: true });
    expect(parseRetryAfter(new Date(10_000).toUTCString(), 4_000)).toBe(6_000);
    expect(parseRetryAfter('soon')).toBeUndefined();
  });

  it('webhook body: type alert.firing / alert.resolved / alert.storm, ISO times', () => {
    expect(eventType({ kind: 'alert', transition: 'RESOLVED' })).toBe('alert.resolved');
    expect(eventType({ kind: 'storm', transition: 'STORM' })).toBe('alert.storm');
    const b = JSON.parse(webhookBody(action('k')));
    expect(b).toMatchObject({ type: 'alert.firing', idempotency_key: 'k', window: { start: '1970-01-01T00:00:00.000Z', end: '1970-01-01T00:01:00.000Z' }, value: 150 });
    expect(b.suppressed).toBeUndefined();
  });
});

describe('Notifier.handle (S5-F8, 9b)', () => {
  it('success: POST with Idempotency-Key, delivery id, attempt; action_log delivered; a second copy is a duplicate', async () => {
    store.endpoints.set('e_A', endpoint('e_A', '/a'));
    expect(await n.handle(action('k1'))).toBe('delivered');
    expect(await n.handle(action('k1'))).toBe('duplicate');
    const d = sim.received('/a');
    expect(d).toHaveLength(1);
    expect(d[0]).toMatchObject({ idempotencyKey: 'k1', deliveryId: 'a_k1', attempt: 1, body: { type: 'alert.firing' } });
    expect(d[0].headers['user-agent']).toBe('EventPulse-Webhooks/1');
    expect(store.log.get('k1')).toMatchObject({ status: 'delivered', attempts: 1, code: 200 });
  });

  it('transient then success (fail-n:2): retried in process with backoff, attempts counted', async () => {
    store.endpoints.set('e_A', endpoint('e_A', '/a'));
    sim.setMode('fail-n:2', '/a');
    expect(await n.handle(action('k2'))).toBe('delivered');
    expect(sim.received('/a').map((d) => [d.attempt, d.answered])).toEqual([[1, 500], [2, 500], [3, 200]]);
    expect(sleeps).toEqual([200, 400]); // 200 x 2^(n-1) x (0.5 + 0.5)
    expect(store.log.get('k2')).toMatchObject({ status: 'delivered', attempts: 3 });
  });

  it('permanent 400: failed at once, no retry', async () => {
    store.endpoints.set('e_A', endpoint('e_A', '/a'));
    sim.setMode('status:400', '/a');
    expect(await n.handle(action('k3'))).toBe('failed');
    expect(sim.received('/a')).toHaveLength(1);
    expect(store.log.get('k3')).toMatchObject({ status: 'failed', code: 400, error: 'http_400' });
  });

  it('transient exhausted: 1 + NOTIFIER_INPROCESS_RETRIES attempts, then failed', async () => {
    store.endpoints.set('e_A', endpoint('e_A', '/a'));
    sim.setMode('status:503', '/a');
    expect(await n.handle(action('k4'))).toBe('failed');
    expect(sim.received('/a')).toHaveLength(4);
    expect(store.log.get('k4')!.error).toMatch(/^transient_exhausted:http_503/);
  });

  it('429 + Retry-After: waits what the receiver asked (capped), then succeeds', async () => {
    store.endpoints.set('e_A', endpoint('e_A', '/a'));
    sim.setMode('retry-after:3', '/a');
    expect(await n.handle(action('k5'))).toBe('delivered');
    expect(sleeps).toEqual([3_000]);
  });

  it('hang: aborted at the endpoint timeout_ms (transient)', async () => {
    store.endpoints.set('e_A', endpoint('e_A', '/a', { timeout_ms: 300 }));
    setup({ DATABASE_URL: 'x', NOTIFIER_INPROCESS_RETRIES: '0' });
    store.endpoints.set('e_A', endpoint('e_A', '/a', { timeout_ms: 300 }));
    sim.setMode('hang', '/a');
    const t0 = Date.now();
    expect(await n.handle(action('k6'))).toBe('failed');
    const took = Date.now() - t0;
    expect(took).toBeGreaterThanOrEqual(280);
    expect(took).toBeLessThan(1_500);
    expect(store.log.get('k6')!.error).toMatch(/transient_exhausted:timeout/);
  });

  it('big response: read up to WEBHOOK_MAX_RESPONSE_BYTES then aborted; the 2xx still counts', async () => {
    store.endpoints.set('e_A', endpoint('e_A', '/a'));
    sim.setMode('big:5000000', '/a');
    const t0 = Date.now();
    expect(await n.handle(action('k7'))).toBe('delivered');
    expect(Date.now() - t0).toBeLessThan(2_000);
  });

  it('redirect: not followed (permanent); reset: connection error (transient)', async () => {
    store.endpoints.set('e_A', endpoint('e_A', '/a'));
    sim.setMode('redirect:http://localhost:9/elsewhere', '/a');
    expect(await n.handle(action('k8'))).toBe('failed');
    expect(store.log.get('k8')!.error).toBe('redirect_not_followed');
    sim.setMode('reset', '/a');
    expect(await n.handle(action('k9'))).toBe('failed');
    expect(store.log.get('k9')!.error).toMatch(/transient_exhausted:connection/);
  });

  it('endpoint disabled / unknown: dlq without any HTTP', async () => {
    store.endpoints.set('e_D', endpoint('e_D', '/d', { enabled: false }));
    expect(await n.handle(action('k10', 'e_D'))).toBe('dlq');
    expect(await n.handle(action('k11', 'e_NOPE'))).toBe('dlq');
    expect(store.log.get('k10')!.error).toBe('endpoint_disabled');
    expect(store.log.get('k11')!.error).toBe('endpoint_unknown');
    expect(sim.stats().deliveries).toBe(0);
  });

  it('410 x ENDPOINT_GONE_DISABLE in a row: the endpoint is disabled; the next action goes to dlq', async () => {
    store.endpoints.set('e_G', endpoint('e_G', '/g'));
    sim.setMode('status:410', '/g');
    expect(await n.handle(action('g1', 'e_G'))).toBe('failed');
    expect(store.disabled).toEqual([]);
    expect(await n.handle(action('g2', 'e_G'))).toBe('failed');
    expect(store.disabled).toEqual(['e_G']);
    expect(await n.handle(action('g3', 'e_G'))).toBe('dlq');
    expect(sim.received('/g')).toHaveLength(2);
  });
});
