// The notifier's logic against a real HTTP receiver (tools/webhook-sim, in process), with Postgres, the retry tiers
// and the DLQ replaced by in-memory fakes: classification, routing (tiers, DLQ, Retry-After, max age), breakers,
// bulkheads, dedup, 410 -> disable. The clock is injected (breaker cooldowns, not_before, expiry).
import { CacheAside } from '@eventpulse/cache';
import { FaultInjector } from '@eventpulse/fault-injector';
import { RETRY_HEADERS } from '@eventpulse/retry';
import type { DeadLetter } from '@eventpulse/sink-common';
import { startSim } from '@eventpulse/webhook-sim';
import type { Sim } from '@eventpulse/webhook-sim';
import type { ActionRecord } from './body.js';
import { eventType, webhookBody } from './body.js';
import { classify, parseRetryAfter } from './classify.js';
import { loadConfig } from './config.js';
import { Deliverer } from './deliver.js';
import { NotifierMetrics } from './metrics.js';
import { Notifier } from './notifier.js';
import type { Raw } from './notifier.js';
import { NOTIFIER_HEADERS, readTierState } from './router.js';
import type { EndpointRow, NotifierStore } from './store.js';
import { randomBytes } from 'node:crypto';
import type { AuditEntry } from '@eventpulse/ssrf-guard';

class MemStore {
  log = new Map<string, { status: string; attempts: number; code: number | null; error: string | null }>();
  endpoints = new Map<string, EndpointRow>();
  tenantConcurrency = new Map<string, number>();
  disabled: string[] = [];
  breakers: { endpointId: string; state: string }[] = [];
  audits: AuditEntry[] = [];
  promoted: string[] = [];
  async audit(e: AuditEntry) {
    this.audits.push(e);
  }
  async promoteSecret(id: string) {
    this.promoted.push(id);
    return true;
  }
  async isDelivered(a: Pick<ActionRecord, 'idempotency_key'>) {
    return this.log.get(a.idempotency_key)?.status === 'delivered';
  }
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
  async markRetrying(a: ActionRecord, code: number | null, error: string) {
    Object.assign(this.log.get(a.idempotency_key)!, { status: 'retrying', code, error });
  }
  async markDlq(a: ActionRecord, reason: string, code: number | null = null) {
    this.log.set(a.idempotency_key, { status: 'dlq', attempts: this.log.get(a.idempotency_key)?.attempts ?? 0, code, error: reason });
  }
  async actionConcurrency(t: string, def: number) {
    return this.tenantConcurrency.get(t) ?? def;
  }
  async saveBreaker(b: { endpointId: string; state: string }) {
    this.breakers.push({ endpointId: b.endpointId, state: b.state });
  }
  async dlqSizes() {
    return { size: 0, oldestAgeS: 0 };
  }
  async loadEndpoint(id: string) {
    return this.endpoints.get(id) ?? null;
  }
  hints: [string, string][] = [];
  hint(endpointId: string, tenantId: string) {
    this.hints.push([endpointId, tenantId]); // S6-F5: the endpoint's shard is its tenant's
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
let clock: { t: number };
let tiers: { topic: string; headers: Record<string, string | Buffer>; value: Buffer | null }[];
let letters: DeadLetter[];
let offset = 0;

const T0 = Date.UTC(2026, 11, 4, 12, 0);
const action = (key: string, endpoint = 'e_A', over: Partial<ActionRecord> = {}): ActionRecord => ({
  action_id: `a_${key}`, idempotency_key: key, kind: 'alert', tenant_id: 't1', rule_id: 'r_1', rule_version: 1, alert_id: 'r_1:0', transition: 'FIRING', seq: 2, severity: 'critical',
  endpoint_id: endpoint, window: { start: 0, end: 60_000 }, value: 150, threshold: 100, reason: null, suppressed: 0, created_at: clock.t - 1_000, ...over,
});
const raw = (a: ActionRecord, headers: Record<string, unknown> = {}, topic = 'actions.pending'): Raw => ({ topic, partition: 0, offset: String(offset++), key: Buffer.from(a.endpoint_id), value: Buffer.from(JSON.stringify(a)), headers });

function setup(env: Record<string, string> = {}) {
  store = new MemStore();
  tiers = [];
  letters = [];
  // S5-F9: the sim runs on 127.0.0.1 over http: the dev allow list lets loopback through (and nothing else)
  const cfg = loadConfig({ DATABASE_URL: 'postgres://x', WEBHOOK_SECRET_KEY: randomBytes(32).toString('base64'), WEBHOOK_ALLOW_HTTP: 'true', WEBHOOK_ALLOWED_PORTS: 'any', WEBHOOK_ALLOW_CIDRS: '127.0.0.0/8', WEBHOOK_MAX_RESPONSE_BYTES: '1024', ENDPOINT_GONE_DISABLE: '2', ACTION_RETRY_DELAYS_MS: '1000,2000,4000', BREAKER_FAILURES: '2', BREAKER_OPEN_MS: '5000', BREAKER_ERROR_RATE: '0', ...env });
  const endpoints = new CacheAside<EndpointRow>({ name: 'ep', l1: { maxEntries: 100, ttlMs: 60_000 }, ttlMs: 60_000, jitter: 0, negativeTtlMs: 1_000, staleMaxAgeMs: 0, refreshAhead: false, singleFlight: true, crossNodeLease: false, originConcurrency: 4, originQueueTimeoutMs: 1_000, originTimeoutMs: 1_000, staleRetryMs: 1_000, load: async (id) => {
    const r = await store.loadEndpoint(id);
    return r ? { value: { ...r }, version: r.version } : null;
  } });
  n = new Notifier(cfg, {
    store: store as unknown as NotifierStore,
    metrics: new NotifierMetrics(),
    faults: new FaultInjector({ enabled: false, crashes: [], errors: [] } as any),
    serde: { prefetch: async () => undefined, decode: (b) => JSON.parse(b.toString('utf8')) },
    configSerde: null,
    deliverer: new Deliverer(cfg.connectTimeoutMs, cfg.maxResponseBytes, { policy: cfg.ssrf, resolver: cfg.resolver }),
    endpoints,
    tiers: { send: async (topic, m) => void tiers.push({ topic, headers: m.headers, value: m.value }) },
    dlq: { sink: { publish: async (ls) => (letters.push(...ls), ls.map((letter) => ({ letter, origin: letter.origin!, failedTopic: letter.failedTopic!, dlqTopic: 'actions.dlq', dlqPartition: 0, dlqOffset: '0', failedAt: new Date() }))) }, recorder: { record: async () => ({ inserted: 1, duplicates: 0 }) } },
    log: () => undefined,
    now: () => clock.t,
    random: () => 1, // full jitter at its max: not_before = now + the tier's delay
  });
  n.running = true;
  return n;
}

const endpoint = (id: string, path: string, over: Partial<EndpointRow> = {}): EndpointRow => ({ endpoint_id: id, tenant_id: 't1', url: sim.url(path), enabled: true, deleted: false, timeout_ms: 1_000, max_concurrency: 4, version: 1, secret: 'whsec_unit_current', secretNext: null, overlapUntilMs: null, ...over });
const h = (x: Record<string, string | Buffer>, k: string) => String(x[k]);

beforeEach(async () => {
  clock = { t: T0 };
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
    expect(classify({ status: 408, durationMs: 1 }).kind).toBe('transient');
    expect(classify({ error: 'timeout', durationMs: 1 })).toEqual({ kind: 'transient', reason: 'timeout' });
    expect(classify({ status: 302, durationMs: 1 })).toEqual({ kind: 'permanent', reason: 'redirect_not_followed' });
    expect(classify({ status: 410, durationMs: 1 })).toEqual({ kind: 'permanent', reason: 'http_410', gone: true });
    expect(parseRetryAfter(new Date(10_000).toUTCString(), 4_000)).toBe(6_000);
  });

  it('webhook body: type alert.firing / alert.resolved / alert.storm, ISO times', () => {
    expect(eventType({ kind: 'storm', transition: 'STORM' })).toBe('alert.storm');
    expect(JSON.parse(webhookBody(action('k')))).toMatchObject({ type: 'alert.firing', idempotency_key: 'k', window: { start: '1970-01-01T00:00:00.000Z' } });
  });
});

describe('delivery and routing (S5-F8, 9b + 9c)', () => {
  it('success: delivered with Idempotency-Key / delivery id / attempt; a second copy is a duplicate', async () => {
    store.endpoints.set('e_A', endpoint('e_A', '/a'));
    expect(await n.process(raw(action('k1')), 0)).toBe('delivered');
    expect(await n.process(raw(action('k1')), 0)).toBe('duplicate');
    const d = sim.received('/a');
    expect(d).toHaveLength(1);
    expect(d[0]).toMatchObject({ idempotencyKey: 'k1', deliveryId: 'a_k1', attempt: 1 });
    expect(store.log.get('k1')).toMatchObject({ status: 'delivered', code: 200 });
  });

  it('two copies of one key at once (concurrent processing): one delivery, the other deferred (in_flight), then a duplicate', async () => {
    store.endpoints.set('e_A', endpoint('e_A', '/a'));
    sim.setMode('slow:200', '/a');
    const a = action('kk');
    const rs = await Promise.all([n.process(raw(a), 0), n.process(raw(a), 0)]);
    expect(rs.sort()).toEqual(['deferred', 'delivered']);
    expect(h(tiers[0].headers, NOTIFIER_HEADERS.deferred)).toBe('in_flight');
    expect(await n.process(raw(a, tiers[0].headers, 'actions.retry.1'), 1)).toBe('duplicate');
    expect(sim.stats('/a')).toMatchObject({ deliveries: 1, effective: 1 });
  });

  it('transient: tier 1 with not_before = now + its delay; origin kept; on tier N exhausted -> DLQ TRANSIENT_DELIVERY', async () => {
    setup({ DATABASE_URL: 'x', BREAKER_FAILURES: '100' }); // routing only: keep the breaker out of it
    store.endpoints.set('e_A', endpoint('e_A', '/a'));
    sim.setMode('status:503', '/a');
    const a = action('k2');
    const first = raw(a);
    expect(await n.process(first, 0)).toBe('retry');
    expect(tiers[0].topic).toBe('actions.retry.1');
    const s1 = readTierState(tiers[0].headers);
    expect(s1).toMatchObject({ tierAttempts: 1, notBefore: T0 + 1_000, origin: { topic: 'actions.pending', offset: first.offset } });
    expect(h(tiers[0].headers, RETRY_HEADERS.lastErrorCode)).toBe('http_503');
    expect(store.log.get('k2')).toMatchObject({ status: 'retrying', attempts: 1 });
    // tier 1 -> tier 2 -> tier 3 -> DLQ
    expect(await n.process({ ...raw(a, tiers[0].headers, 'actions.retry.1') }, 1)).toBe('retry');
    expect(await n.process({ ...raw(a, tiers[1].headers, 'actions.retry.2') }, 2)).toBe('retry');
    expect(tiers.map((t) => t.topic)).toEqual(['actions.retry.1', 'actions.retry.2', 'actions.retry.3']);
    expect(await n.process({ ...raw(a, tiers[2].headers, 'actions.retry.3') }, 3)).toBe('dlq');
    expect(letters[0]).toMatchObject({ errorClass: 'TRANSIENT_DELIVERY', errorCode: 'http_503_exhausted', attempts: 3, failedTopic: 'actions.retry.3', origin: { topic: 'actions.pending', offset: first.offset }, tenantId: 't1' });
    expect(store.log.get('k2')).toMatchObject({ status: 'dlq', attempts: 4 });
  });

  it('transient then success: lands on tier 1, then delivered', async () => {
    store.endpoints.set('e_A', endpoint('e_A', '/a'));
    sim.setMode('fail-n:1', '/a');
    const a = action('k3');
    expect(await n.process(raw(a), 0)).toBe('retry');
    expect(await n.process(raw(a, tiers[0].headers, 'actions.retry.1'), 1)).toBe('delivered');
    expect(sim.received('/a').map((d) => [d.attempt, d.answered])).toEqual([[1, 500], [2, 200]]);
  });

  it('the delivery SLI: the first attempt of an action is observed once (its delay since the transition), a retry is not', async () => {
    store.endpoints.set('e_A', endpoint('e_A', '/a'));
    sim.setMode('fail-n:1', '/a');
    const a = action('k3b');
    expect(await n.process(raw(a), 0)).toBe('retry');
    expect(await n.process(raw(a, tiers[0].headers, 'actions.retry.1'), 1)).toBe('delivered');
    const m = await (n as any).d.metrics.registry.metrics();
    expect(m).toMatch(/ep_notifier_first_attempt_delay_seconds_count 1\n/);
    expect(m).toMatch(/ep_notifier_first_attempt_delay_seconds_bucket\{le="60"\} 1\n/);
  });

  it('429 + Retry-After later than the tier delay raises not_before', async () => {
    store.endpoints.set('e_A', endpoint('e_A', '/a'));
    sim.setMode('retry-after:30', '/a');
    expect(await n.process(raw(action('k4')), 0)).toBe('retry');
    expect(readTierState(tiers[0].headers).notBefore).toBe(T0 + 30_000);
  });

  it('permanent 400 -> DLQ PERMANENT_DELIVERY at once, no retry; a redirect to a blocked name -> DLQ ssrf_blocked', async () => {
    store.endpoints.set('e_A', endpoint('e_A', '/a'));
    sim.setMode('status:400', '/a');
    expect(await n.process(raw(action('k5')), 0)).toBe('dlq');
    expect(letters[0]).toMatchObject({ errorClass: 'PERMANENT_DELIVERY', errorCode: 'http_400', attempts: 0 });
    expect(store.log.get('k5')).toMatchObject({ status: 'dlq', code: 400, error: 'PERMANENT_DELIVERY:http_400' });
    sim.setMode('redirect:http://localhost:9/x', '/a');
    expect(await n.process(raw(action('k6')), 0)).toBe('dlq');
    expect(letters[1].errorCode).toBe('ssrf_blocked');
    expect(store.audits[0]).toMatchObject({ stage: 'redirect', reason: 'blocked_name', endpointId: 'e_A', tenantId: 't1' });
    expect(tiers).toEqual([]);
  });

  it('timeout at timeout_ms and a socket reset are transient (tier 1); a big response is capped and still delivered', async () => {
    store.endpoints.set('e_H', endpoint('e_H', '/h', { timeout_ms: 300 }));
    sim.setMode('hang', '/h');
    const t0 = Date.now();
    expect(await n.process(raw(action('k7', 'e_H')), 0)).toBe('retry');
    expect(Date.now() - t0).toBeLessThan(1_500);
    expect(store.log.get('k7')!.error).toMatch(/^timeout/);
    store.endpoints.set('e_R', endpoint('e_R', '/r'));
    sim.setMode('reset', '/r');
    expect(await n.process(raw(action('k8', 'e_R')), 0)).toBe('retry');
    store.endpoints.set('e_B', endpoint('e_B', '/b'));
    sim.setMode('big:5000000', '/b');
    expect(await n.process(raw(action('k9', 'e_B')), 0)).toBe('delivered');
  });

  it('expired (older than ACTION_MAX_AGE_MS) and endpoint disabled / unknown -> DLQ without any request', async () => {
    setup({ DATABASE_URL: 'x', ACTION_MAX_AGE_MS: '60000' });
    store.endpoints.set('e_A', endpoint('e_A', '/a'));
    store.endpoints.set('e_D', endpoint('e_D', '/d', { enabled: false }));
    expect(await n.process(raw(action('k10', 'e_A', { created_at: T0 - 61_000 })), 0)).toBe('dlq');
    expect(await n.process(raw(action('k11', 'e_D')), 0)).toBe('dlq');
    expect(await n.process(raw(action('k12', 'e_NOPE')), 0)).toBe('dlq');
    expect(letters.map((l) => l.errorCode)).toEqual(['expired', 'endpoint_disabled', 'endpoint_unknown']);
    expect(sim.stats().deliveries).toBe(0);
  });

  it('undecodable -> DLQ PERMANENT_PARSE', async () => {
    expect(await n.process({ topic: 'actions.pending', partition: 0, offset: '9', key: null, value: Buffer.from('not json'), headers: {} }, 0)).toBe('undecodable');
    expect(letters[0]).toMatchObject({ errorClass: 'PERMANENT_PARSE', errorCode: 'undecodable' });
  });

  it('410 x ENDPOINT_GONE_DISABLE in a row: the endpoint is disabled; the next action -> DLQ', async () => {
    store.endpoints.set('e_G', endpoint('e_G', '/g'));
    sim.setMode('status:410', '/g');
    await n.process(raw(action('g1', 'e_G')), 0);
    await n.process(raw(action('g2', 'e_G')), 0);
    expect(store.disabled).toEqual(['e_G']);
    expect(await n.process(raw(action('g3', 'e_G')), 0)).toBe('dlq');
    expect(letters.at(-1)!.errorCode).toBe('endpoint_disabled');
  });
});

describe('breaker per endpoint (S5-F8, 9c)', () => {
  it('opens after BREAKER_FAILURES transient failures; while open actions are deferred to tier 1 at halfOpenAt WITHOUT an attempt; one probe closes it', async () => {
    store.endpoints.set('e_X', endpoint('e_X', '/x'));
    sim.setMode('status:503', '/x');
    await n.process(raw(action('b1', 'e_X')), 0);
    await n.process(raw(action('b2', 'e_X')), 0); // 2nd failure: open at T0, half-open at T0 + 5 s
    expect(store.breakers.map((b) => b.state)).toEqual(['open']);
    const before = sim.stats('/x').deliveries;
    expect(await n.process(raw(action('b3', 'e_X')), 0)).toBe('deferred');
    expect(sim.stats('/x').deliveries).toBe(before); // no request
    expect(store.log.get('b3')).toBeUndefined(); // no attempt
    const d = tiers.at(-1)!;
    expect(d.topic).toBe('actions.retry.1');
    expect(readTierState(d.headers)).toMatchObject({ tierAttempts: 0, notBefore: T0 + 5_000, deferrals: 1 });
    expect(h(d.headers, NOTIFIER_HEADERS.deferred)).toBe('breaker');
    // half-open: the sim is healthy again, the one probe closes the breaker
    sim.setMode('ok', '/x');
    clock.t = T0 + 5_000;
    expect(await n.process(raw(action('b3', 'e_X'), d.headers, 'actions.retry.1'), 1)).toBe('delivered');
    expect(store.breakers.map((b) => b.state)).toEqual(['open', 'half-open', 'closed']);
    expect(await n.process(raw(action('b4', 'e_X')), 0)).toBe('delivered');
  });

  it('a failed probe re-opens it with the cooldown doubled', async () => {
    store.endpoints.set('e_X', endpoint('e_X', '/x'));
    sim.setMode('status:503', '/x');
    await n.process(raw(action('c1', 'e_X')), 0);
    await n.process(raw(action('c2', 'e_X')), 0);
    clock.t = T0 + 5_000;
    expect(await n.process(raw(action('c3', 'e_X')), 0)).toBe('retry'); // the probe, failed
    expect(n.stats().breakers.e_X).toMatchObject({ state: 'open', cooldown_ms: 10_000, half_open_at: T0 + 15_000 });
  });
});

describe('bulkheads (S5-F8, 9c)', () => {
  it('endpoint cap: over max_concurrency the action is deferred (endpoint_cap), never waits', async () => {
    store.endpoints.set('e_S', endpoint('e_S', '/s', { max_concurrency: 1 }));
    sim.setMode('slow:300', '/s');
    const [r1, r2] = await Promise.all([n.process(raw(action('s1', 'e_S')), 0), n.process(raw(action('s2', 'e_S')), 0)]);
    expect([r1, r2].sort()).toEqual(['deferred', 'delivered']);
    expect(h(tiers[0].headers, NOTIFIER_HEADERS.deferred)).toBe('endpoint_cap');
    expect(readTierState(tiers[0].headers).notBefore).toBe(T0 + 1_000);
    expect(sim.stats('/s').deliveries).toBe(1);
  });

  it('tenant cap: action_concurrency across the tenant\'s endpoints', async () => {
    store.tenantConcurrency.set('t1', 1);
    store.endpoints.set('e_1', endpoint('e_1', '/1'));
    store.endpoints.set('e_2', endpoint('e_2', '/2'));
    sim.setMode('slow:300', '/1');
    sim.setMode('slow:300', '/2');
    const rs = await Promise.all([n.process(raw(action('t1', 'e_1')), 0), n.process(raw(action('t2', 'e_2')), 0)]);
    expect(rs.sort()).toEqual(['deferred', 'delivered']);
    expect(h(tiers[0].headers, NOTIFIER_HEADERS.deferred)).toBe('tenant_cap');
  });
});

describe('signing and SSRF at delivery (S5-F9, step 10)', () => {
  it('every webhook is signed with the endpoint secret; the sim verifies the exact bytes it received', async () => {
    store.endpoints.set('e_A', endpoint('e_A', '/a'));
    sim.setSecrets(['whsec_unit_current'], '/a');
    expect(await n.process(raw(action('g1')), 0)).toBe('delivered');
    const d = sim.received('/a')[0];
    expect(d).toMatchObject({ signature: 'valid', signatureValid: true, signatureSecretIndex: 0 });
    expect(d.headers['x-eventpulse-signature']).toMatch(/^t=\d+,v1=[0-9a-f]{64}$/);
    expect(Math.abs(Number(d.headers['x-eventpulse-timestamp']) - Date.now() / 1000)).toBeLessThan(5); // wall clock
  });

  it('rotation: during the overlap two v1= signatures, either secret verifies; after it only the new one (and the row is promoted once)', async () => {
    store.endpoints.set('e_R', endpoint('e_R', '/r', { secretNext: 'whsec_unit_next', overlapUntilMs: T0 + 60_000 }));
    sim.setSecrets(['whsec_unit_current'], '/r');
    expect(await n.process(raw(action('r1', 'e_R')), 0)).toBe('delivered');
    sim.setSecrets(['whsec_unit_next'], '/r');
    expect(await n.process(raw(action('r2', 'e_R')), 0)).toBe('delivered');
    const [d1, d2] = sim.received('/r');
    expect(String(d1.headers['x-eventpulse-signature']).match(/v1=/g)).toHaveLength(2);
    expect([d1.signatureValid, d1.signatureSecretIndex, d2.signatureValid]).toEqual([true, 0, true]);
    expect(store.promoted).toEqual([]);
    clock.t = T0 + 60_000; // overlap over
    sim.setSecrets(['whsec_unit_current'], '/r');
    expect(await n.process(raw(action('r3', 'e_R', { created_at: clock.t - 1_000 })), 0)).toBe('delivered');
    expect(await n.process(raw(action('r4', 'e_R', { created_at: clock.t - 1_000 })), 0)).toBe('delivered');
    const d3 = sim.received('/r')[2];
    expect(String(d3.headers['x-eventpulse-signature']).match(/v1=/g)).toHaveLength(1);
    expect(d3).toMatchObject({ signatureValid: false, signatureError: 'mismatch' }); // the old secret no longer signs
    expect(store.promoted).toEqual(['e_R']);
  });

  it('an unreadable secret -> DLQ secret_unreadable, nothing sent', async () => {
    store.endpoints.set('e_U', endpoint('e_U', '/u', { secret: null }));
    expect(await n.process(raw(action('u1', 'e_U')), 0)).toBe('dlq');
    expect(letters[0]).toMatchObject({ errorCode: 'secret_unreadable' });
    expect(sim.received('/u')).toHaveLength(0);
  });

  it('redirects: followed (same signed POST) up to WEBHOOK_MAX_REDIRECTS, each hop re-validated; one more is too_many_redirects', async () => {
    store.endpoints.set('e_A', endpoint('e_A', '/a'));
    sim.setSecrets(['whsec_unit_current']);
    sim.setMode(`redirect:${sim.url('/b')}`, '/a');
    sim.setMode(`redirect:${sim.url('/c')}`, '/b');
    expect(await n.process(raw(action('d1')), 0)).toBe('delivered');
    expect(sim.received('/c')[0]).toMatchObject({ method: 'POST', idempotencyKey: 'd1', signatureValid: true });
    sim.setMode(`redirect:${sim.url('/d')}`, '/c');
    expect(await n.process(raw(action('d2')), 0)).toBe('dlq');
    expect(letters[0]).toMatchObject({ errorClass: 'PERMANENT_DELIVERY', errorCode: 'too_many_redirects' });
    expect(sim.received('/d')).toHaveLength(0);
  });

  it('a redirect to a private address is blocked at the redirect stage: audit, metric, DLQ ssrf_blocked; breaker untouched', async () => {
    store.endpoints.set('e_A', endpoint('e_A', '/a'));
    sim.setMode('redirect:http://10.0.0.5:8090/internal', '/a');
    expect(await n.process(raw(action('p1')), 0)).toBe('dlq');
    expect(letters[0]).toMatchObject({ errorClass: 'PERMANENT_DELIVERY', errorCode: 'ssrf_blocked' });
    expect(store.audits).toEqual([expect.objectContaining({ stage: 'redirect', reason: 'private', url: 'http://10.0.0.5:8090/internal', resolvedIps: ['10.0.0.5'] })]);
    const m = await (n as any).d.metrics.registry.metrics();
    expect(m).toMatch(/ep_webhook_ssrf_blocked_total\{stage="redirect",reason="private"\} 1/);
    expect(store.log.get('p1')).toMatchObject({ status: 'dlq', error: 'PERMANENT_DELIVERY:ssrf_blocked' });
  });

  it('DNS rebinding: the host now resolves to a private address -> blocked at CONNECT, nothing sent', async () => {
    setup({ WEBHOOK_FAKE_DNS: JSON.stringify({ 'rebind.example.com': ['10.9.8.7'] }) });
    store.endpoints.set('e_X', endpoint('e_X', '/x', { url: `http://rebind.example.com:${sim.port}/x` }));
    expect(await n.process(raw(action('x1', 'e_X')), 0)).toBe('dlq');
    expect(store.audits).toEqual([expect.objectContaining({ stage: 'connect', reason: 'private', resolvedIps: ['10.9.8.7'], endpointId: 'e_X' })]);
    expect(letters[0].errorCode).toBe('ssrf_blocked');
    expect(sim.received('/x')).toHaveLength(0);
  });

  it('a stored URL the current policy refuses (IP literal: no DNS lookup happens) is blocked before connecting', async () => {
    store.endpoints.set('e_M', endpoint('e_M', '/m', { url: 'http://169.254.169.254/latest/meta-data' }));
    expect(await n.process(raw(action('m1', 'e_M')), 0)).toBe('dlq');
    expect(store.audits[0]).toMatchObject({ stage: 'connect', reason: 'metadata', resolvedIps: ['169.254.169.254'] });
  });
});
