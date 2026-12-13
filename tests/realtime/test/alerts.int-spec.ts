// S9-F7 (plan step 7.5): alerts from the rule engine to the dashboard, on the running stack (make up).
//
//   rule (admin-api) -> scripted 1m windows on a private aggregates topic -> a rule engine of the suite's own (same
//   database, shards and Redis as the stack, only the suite's tenants) -> alert_transitions + the
//   alerts.changed outbox row (one transaction) -> outbox-relay -> alerts.changed -> the gateway's alerts channel;
//   GET /v1/alerts and /v1/alerts/history (query-api) agree with what the channel showed; a gateway started afresh
//   lists the firing alert in its snapshot (it reads the compacted topic from the beginning); tenant B sees none of
//   tenant A's alerts on either path; deleting the rule removes it from the channel (tombstone).
//
// The windows are a few minutes old and final; a clock record after each step carries the window's end as the
// watermark, so the rule engine closes exactly the windows written so far. The endpoint of the rules points at the local webhook simulator; it is registered through an admin-api
// of the test's own with the dev SSRF settings (the stack's admin-api accepts only public https hosts). The stack's
// notifier refuses http delivery itself, so no alert leaves the machine.

import { randomBytes } from 'node:crypto';
import { AggregateProducer, GW_URL, QUERY_API_URL, ServiceProcess, createEndpoint, createKey, createRule, createTenant, deleteRule, issueTicket, stackSetting, toWs, wsConnect } from '../src/index.js';
import type { AggregateInput, TestKey, WsClient } from '../src/index.js';
import { GatewayProcess, createTestTopic, deleteTestTopic } from '../src/gateway-process.js';

const M = 60_000;
const BASE = Math.floor(Date.now() / M) * M - 8 * M; // W1..W3 = BASE, +1m, +2m: closed already
const TYPE = `alert.test.${randomBytes(2).toString('hex')}`;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

interface Side {
  tenant: string;
  key: TestKey;
  rule: string;
}
let a: Side;
let b: Side;
let producer: AggregateProducer;
let engine: ServiceProcess;
const AGG_TOPIC = `rt-test-rules-${randomBytes(3).toString('hex')}`;
const deleted: string[] = [];

const rule = (endpoint: string) => ({
  name: `orders spike ${TYPE}`, metric: 'count', event_type: TYPE, window: '1m',
  condition: { op: '>', value: 10, clear_value: 10 }, for_windows: 2, clear_windows: 1, cooldown_s: 0,
  action: { type: 'webhook', endpoint_id: endpoint }, severity: 'critical',
});
const win = (tenant: string, i: number, cnt: number, type = TYPE, wm = BASE + i * M): AggregateInput => ({
  tenant_id: tenant, type, window: '1m', window_start: BASE + i * M, window_end: BASE + (i + 1) * M, cnt, value_cnt: cnt, sum_value: cnt,
  version: 2 * cnt + 1, is_final: true, kind: 'final', watermark_ms: wm,
});
/**
 * Window i of both tenants, then a record of another type whose watermark is the window's end: the rule engine closes
 * window i only after reading both tenants' records (one partition, in order) and no later (empty) window.
 */
const step = (i: number, cntA: number, cntB: number) => producer.publish([win(a.tenant, i, cntA), win(b.tenant, i, cntB), win(a.tenant, i, 1, `${TYPE}.clock`, BASE + (i + 1) * M)]);

async function ticket(k: TestKey): Promise<string> {
  for (;;) {
    const t = await issueTicket(k.key);
    if (t.status === 201) return t.ticket!;
    if (t.status !== 429) throw new Error(`ticket ${t.status}`);
    await sleep(1000);
  }
}
async function alertsClient(k: TestKey, base = GW_URL): Promise<{ c: WsClient; snapshot: any }> {
  const r = await wsConnect(`${toWs(base)}/v1/realtime/ws?ticket=${encodeURIComponent(await ticket(k))}`);
  if (!r.client) throw new Error(`refused ${r.rejectedStatus} ${JSON.stringify(r.rejectedBody)}`);
  await r.client.next((f) => f.type === 'hello');
  r.client.send({ type: 'subscribe', id: 'al', channel: 'alerts' });
  const snapshot = await r.client.next((f) => f.type === 'snapshot' && f.sub === 'al');
  return { c: r.client, snapshot };
}
const api = async (k: TestKey, path: string) => {
  const r = await fetch(`${QUERY_API_URL}${path}`, { headers: { authorization: `Bearer ${k.key}` } });
  return { status: r.status, body: await r.json() };
};
/** The next alerts update of `ruleId` in `state` (earlier updates of the rule are skipped: conflation may merge). */
const stateOf = (c: WsClient, ruleId: string, state: string, ms = 60_000) =>
  c.next((f) => f.type === 'update' && f.sub === 'al' && f.data?.some((x: any) => x.rule_id === ruleId && x.state === state), ms).then((f) => f.data.find((x: any) => x.rule_id === ruleId));

async function waitReady(p: ServiceProcess, ms = 60_000): Promise<void> {
  const deadline = Date.now() + ms;
  while (Date.now() < deadline) {
    if ((await fetch(`${p.url}/readyz`).catch(() => null))?.status === 200) return;
    await sleep(200);
  }
  throw new Error(`${p.service} not ready: ${p.log.slice(-5).join('\n')}`);
}

beforeAll(async () => {
  // ONE partition: both tenants' windows in publish order. With several, one partition's watermark closes the other
  // tenant's window before its record is read, and a partition silent for RULE_IDLE_PARTITION_MS is ignored.
  await createTestTopic(AGG_TOPIC, 1);
  producer = new AggregateProducer(AGG_TOPIC);
  await producer.start();
  const ta = await createTenant('rtal');
  const tb = await createTenant('rtal');
  // endpoints at the local webhook simulator, through an admin-api with the dev SSRF settings (stopped right after)
  const devAdmin = new ServiceProcess('admin-api', 8027, {
    WEBHOOK_ALLOW_HTTP: 'true', WEBHOOK_ALLOWED_PORTS: 'any', WEBHOOK_ALLOW_CIDRS: '127.0.0.0/8',
    WEBHOOK_SECRET_KEY: randomBytes(32).toString('base64'), // throwaway: no notifier ever decrypts these endpoints' secrets
  });
  await devAdmin.start();
  let ea: string;
  let eb: string;
  try {
    ea = await createEndpoint(ta, 'http://127.0.0.1:8090/realtime-alerts', devAdmin.url);
    eb = await createEndpoint(tb, 'http://127.0.0.1:8090/realtime-alerts', devAdmin.url);
  } finally {
    await devAdmin.stop();
  }
  a = { tenant: ta, key: await createKey(ta), rule: await createRule(ta, rule(ea)) };
  b = { tenant: tb, key: await createKey(tb), rule: await createRule(tb, rule(eb)) };
  // the suite's rule engine: loads the two tenants' rules at start, then follows config.changed (the rule delete)
  const group = `rt-alerts-${randomBytes(3).toString('hex')}`;
  engine = new ServiceProcess('rule-engine', 8067, {
    DATABASE_URL: stackSetting('admin-api', 'DATABASE_URL'),
    RULE_TOPIC: AGG_TOPIC, RULE_GROUP_ID: `${group}-agg`, RULE_CONFIG_GROUP_ID: `${group}-cfg`,
    RULE_TENANTS: `${ta},${tb}`, RULE_EVAL_GRACE_MS: '0', RULE_IDLE_PARTITION_MS: '3000', RULE_TICK_MS: '200', LOG_ENABLED: 'true',
  });
  await engine.start();
  await waitReady(engine);
});

afterAll(async () => {
  for (const s of [a, b]) if (s && !deleted.includes(s.rule)) await deleteRule(s.tenant, s.rule).catch(() => undefined);
  if (process.env.RT_DEBUG) console.log(engine?.log.slice(-60).join('\n'));
  await engine?.stop();
  await producer?.stop();
  await deleteTestTopic(AGG_TOPIC);
});

describe('alerts channel (S9-F7)', () => {
  let ca: WsClient;
  let cb: WsClient;

  it('a rule that never left OK is not in the snapshot; PENDING, then FIRING, reach the subscriber as they commit [G38.commit]', async () => {
    ({ c: ca } = await alertsClient(a.key).then((x) => {
      expect(x.snapshot).toMatchObject({ channel: 'alerts', seq: 1, recent_ms: 3_600_000 });
      expect(x.snapshot.data.filter((d: any) => d.rule_id === a.rule)).toEqual([]);
      return x;
    }));
    ({ c: cb } = await alertsClient(b.key));
    await step(0, 50, 50);
    const p = await stateOf(ca, a.rule, 'PENDING');
    expect(p).toMatchObject({ key: a.rule, rule_name: `orders spike ${TYPE}`, transition: 'PENDING', seq: 1, window_start: BASE, value: 50, threshold: 10, severity: 'critical', reason: null });
    expect(p.alert_id).toBe(`${a.rule}:${BASE}`);
    await step(1, 60, 60);
    const f = await stateOf(ca, a.rule, 'FIRING');
    expect(f).toMatchObject({ transition: 'FIRING', seq: 2, window_start: BASE + M, value: 60, alert_id: p.alert_id });
  });

  it('a gateway started afresh lists the firing alert in its first snapshot (the compacted topic, read from the beginning) [G38.restart]', async () => {
    const topic = `rt-test-agg-${randomBytes(3).toString('hex')}`;
    await createTestTopic(topic, 3);
    const gw = new GatewayProcess(8126, { GW_INSTANCE_ID: 'gw-alerts', AGGREGATES_TOPIC: topic, GW_REVOCATION: 'off', GW_CONNECT_RATE_PER_IP: '100', GW_CONNECT_BURST_PER_IP: '100' });
    try {
      await gw.start();
      await gw.waitReady();
      const stats = await (await fetch(`${gw.url}/debug/stats`)).json();
      expect(stats.readiness.checks.alerts_warmup).toBe(true);
      expect(stats.alerts).toMatchObject({ topic: 'alerts.changed', warmed_up: true });
      const { c, snapshot } = await alertsClient(a.key, gw.url);
      expect(snapshot.data.find((d: any) => d.rule_id === a.rule)).toMatchObject({ state: 'FIRING', seq: 2 });
      expect(snapshot.data.some((d: any) => d.rule_id === b.rule)).toBe(false);
      c.close();
    } finally {
      await gw.stop();
      await deleteTestTopic(topic);
    }
  });

  it('RESOLVED when the traffic falls below the clear value; GET /v1/alerts and /v1/alerts/history agree with the channel [G38.api]', async () => {
    await step(2, 1, 1);
    const r = await stateOf(ca, a.rule, 'RESOLVED');
    expect(r).toMatchObject({ transition: 'RESOLVED', seq: 3, window_start: BASE + 2 * M, value: 1 });
    // current state: the engine's Redis mirror (or Postgres)
    const cur = await api(a.key, '/v1/alerts');
    expect(cur.status).toBe(200);
    expect(cur.body.alerts.find((x: any) => x.rule_id === a.rule)).toMatchObject({ state: 'RESOLVED', alert_id: r.alert_id, transition_seq: 3, name: r.rule_name, severity: 'critical' });
    expect(cur.body.counts.RESOLVED).toBeGreaterThanOrEqual(1);
    expect(cur.body.meta.query_ms).toEqual(expect.any(Number));
    // history: the three transitions the channel showed, newest first
    const from = new Date(BASE - 60 * M).toISOString();
    const to = new Date(Date.now() + M).toISOString();
    const h = await api(a.key, `/v1/alerts/history?from=${from}&to=${to}&rule_id=${a.rule}`);
    expect(h.status).toBe(200);
    expect(h.body.transitions.map((t: any) => [t.transition, t.seq, t.alert_id])).toEqual([['RESOLVED', 3, r.alert_id], ['FIRING', 2, r.alert_id], ['PENDING', 1, r.alert_id]]);
    expect(h.body.next_cursor).toBeNull();
    // pages of one: the cursor walks the same rows
    const p1 = await api(a.key, `/v1/alerts/history?from=${from}&to=${to}&rule_id=${a.rule}&limit=1`);
    const p2 = await api(a.key, `/v1/alerts/history?from=${from}&to=${to}&rule_id=${a.rule}&limit=1&cursor=${encodeURIComponent(p1.body.next_cursor)}`);
    expect([p1.body.transitions[0].seq, p2.body.transitions[0].seq]).toEqual([3, 2]);
    // a cursor of another query is refused
    const other = await api(a.key, `/v1/alerts/history?from=${from}&to=${to}&limit=1&cursor=${encodeURIComponent(p1.body.next_cursor)}`);
    expect(other.status).toBe(400);
    // the rule labels
    const rules = await api(a.key, '/v1/rules');
    expect(rules.body.rules).toEqual([expect.objectContaining({ rule_id: a.rule, name: r.rule_name, enabled: true, metric: 'count', event_type: TYPE, window: '1m', op: '>', threshold: 10, severity: 'critical' })]);
  });

  it('tenant isolation: B never sees A\'s alerts, on the channel or the API [G34.alerts]', async () => {
    const seenByB = await stateOf(cb, b.rule, 'RESOLVED');
    expect(seenByB.rule_id).toBe(b.rule);
    // every alerts frame B ever got names only B's rule
    const bFrames = await alertsClient(b.key);
    expect(bFrames.snapshot.data.map((d: any) => d.rule_id)).toEqual([b.rule]);
    bFrames.c.close();
    const bAlerts = await api(b.key, '/v1/alerts');
    expect(bAlerts.body.alerts.map((x: any) => x.rule_id)).toEqual([b.rule]);
    const from = new Date(BASE - 60 * M).toISOString();
    const to = new Date(Date.now() + M).toISOString();
    const bHist = await api(b.key, `/v1/alerts/history?from=${from}&to=${to}`);
    expect(new Set(bHist.body.transitions.map((t: any) => t.rule_id))).toEqual(new Set([b.rule]));
    const aSeesB = await api(a.key, `/v1/alerts/history?from=${from}&to=${to}&rule_id=${b.rule}`);
    expect(aSeesB.body.transitions).toEqual([]);
  });

  it('deleting the rule removes it from the channel (tombstone) and from the API', async () => {
    expect(await deleteRule(a.tenant, a.rule)).toBe(200);
    deleted.push(a.rule);
    await ca.next((f) => f.type === 'update' && f.sub === 'al' && f.remove?.includes(a.rule), 60_000);
    const { c, snapshot } = await alertsClient(a.key);
    expect(snapshot.data.some((d: any) => d.rule_id === a.rule)).toBe(false);
    c.close();
    expect((await api(a.key, '/v1/alerts')).body.alerts).toEqual([]);
    ca.close();
    cb.close();
  });
});
